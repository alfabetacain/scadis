package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.SocketAddress
import dk.alfabetacain.scadis.Client.KillClientFilter
import dk.alfabetacain.scadis.ClusterClient.MovedMatch
import dk.alfabetacain.scadis.Util.expect
import dk.alfabetacain.scadis.Util.toBS
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import org.typelevel.log4cats.Logger

/**
 * Trivially correct reference implementation of RedisClient for cluster.
 *
 * No shared state, no connection caching, no slot map, no background
 * fibers. Each operation:
 *   1. Opens a fresh connection to mainAddress
 *   2. Sends the command
 *   3. On MOVED: closes, opens a new connection to the redirect target
 *   4. Repeats up to maxRedirects times
 *   5. Closes the connection and returns the result
 *
 * Obviously correct because there is no shared mutable state — every
 * operation is fully independent. Used as a baseline for comparison
 * testing: if ClusterSimple works but Cluster doesn't, the bug is in
 * Cluster's state management.
 *
 * Tradeoff: TCP handshake + CLUSTER SLOTS lookup per operation.
 * Not for production use.
 */
object ClusterSimple {

  private val MaxRedirects = 5

  def make[F[_]: Async: Network: Logger, I, O](
      mainAddress: SocketAddress[Host],
      encoder: Encoder[I],
      decoder: Decoder[O]
  ): Resource[F, RedisClient[F, I, O] with RawCommands[F]] = {
    Resource.pure {
      new RedisClient[F, I, O] with RawCommands[F] {

        private def encode(input: I): Value.RBulkString = encoder.encode(input)

        private def sendWithRedirects(
            arguments: NonEmptyList[Value.RBulkString],
            address: SocketAddress[Host],
            redirectsLeft: Int
        ): F[Value] = {
          Connection.make[F](Network[F].connect(address), autoReconnect = false).use { conn =>
            conn.send(arguments).flatMap {
              case MovedMatch(moved) if redirectsLeft > 0 =>
                val newAddress = moved.host
                  .flatMap(h => SocketAddress.fromString(s"$h:${moved.port}"))
                  .getOrElse(address)
                sendWithRedirects(arguments, newAddress, redirectsLeft - 1)
              case MovedMatch(_) =>
                Async[F].raiseError(
                  new IllegalStateException(s"Too many MOVED redirects (max $MaxRedirects)")
                )
              case result =>
                Async[F].pure(result)
            }
          }
        }

        override def raw(arguments: NonEmptyList[Value.RBulkString]): F[Value] = {
          sendWithRedirects(arguments, mainAddress, MaxRedirects)
        }

        override def get(key: I): F[Option[O]] = {
          expect(
            raw(NonEmptyList.of(toBS("GET"), encode(key))),
            {
              case Value.RNull               => Option.empty
              case result: Value.RBulkString => decoder.decode(result).toOption
            }
          )
        }

        override def set(key: I, value: I): F[Boolean] = {
          expect(
            raw(NonEmptyList.of(toBS("SET"), encode(key), encode(value))),
            {
              case simple: Value.RString => simple.value == "OK"
            }
          )
        }

        override def ping(): F[String] = {
          expect(
            raw(NonEmptyList.of(toBS("PING"))),
            {
              case simple: Value.RString => simple.value
            }
          )
        }

        override def clientId(): F[Long] = {
          expect(
            raw(NonEmptyList.of(toBS("CLIENT"), toBS("ID"))),
            {
              case number: Value.RLong => number.value
            }
          )
        }

        override def killClient(
            filters: NonEmptyList[KillClientFilter],
            killMe: Boolean
        ): F[Long] = {
          val encodedFilters = filters.map {
            case KillClientFilter.Id(value) => toBS(value.toString())
          }
          expect(
            raw(NonEmptyList.of(toBS("CLIENT"), toBS("KILL"), toBS("ID")) ++ encodedFilters.toList ++ List(
              toBS("SKIPME"),
              toBS(if (killMe) "yes" else "no")
            )),
            {
              case simple: Value.RString => if (simple.value == "OK") 1 else 0
              case number: Value.RLong   => number.value
            }
          )
        }
      }
    }
  }
}
