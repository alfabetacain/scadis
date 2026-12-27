package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.SocketAddress
import dk.alfabetacain.scadis.ClusterClient.MovedMatch
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import org.typelevel.log4cats.Logger

/**
 * Trivially correct reference router for cluster testing.
 *
 * No shared state, no connection caching, no slot map, no background
 * fibers. Each send:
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
 * Tradeoff: TCP handshake per operation. Not for production use.
 */
private[scadis] class ClusterSimpleRouter[F[_]: Async: Network: Logger](
    mainAddress: SocketAddress[Host]
) extends Router[F] {

  private val MaxRedirects = 5

  override def send(
      args: NonEmptyList[Value.RBulkString],
      key: Option[Value.RBulkString]
  ): F[Value] =
    sendWithRedirects(args, mainAddress, MaxRedirects)

  /** Reference implementation: scans only mainAddress (no fan-out). */
  override def scanSends: F[List[NonEmptyList[Value.RBulkString] => F[Value]]] =
    Async[F].pure(List(args => sendWithRedirects(args, mainAddress, MaxRedirects)))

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
            new TooManyRedirectsException(s"Too many MOVED redirects (max $MaxRedirects)")
          )
        case Value.RError(msg) if msg.contains("CROSSSLOT") =>
          Async[F].raiseError(
            new CrossSlotException(
              s"Multi-key command crossed hash slots. " +
              s"Use hash tags ({...}) to co-locate keys in the same slot. " +
              s"Redis error: $msg"
            )
          )
        case result =>
          Async[F].pure(result)
      }
    }
  }
}

/**
 * Trivially correct reference implementation of RedisClient for cluster.
 * Delegates all command implementations to [[RedisClientImpl]] with a
 * [[ClusterSimpleRouter]] — the reference logic lives entirely in the router.
 */
object ClusterSimple {

  def make[F[_]: Async: Network: Logger, I, O](
      mainAddress: SocketAddress[Host],
      encoder: Encoder[I],
      decoder: Decoder[O]
  ): Resource[F, RedisClient[F, I, O] with RawCommands[F]] = {
    Resource.pure {
      new RedisClientImpl[F, I, O](
        new ClusterSimpleRouter[F](mainAddress),
        encoder,
        decoder
      )
    }
  }
}
