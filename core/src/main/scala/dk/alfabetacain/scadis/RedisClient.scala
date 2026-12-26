package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Sync
import dk.alfabetacain.scadis.Client.KillClientFilter
import dk.alfabetacain.scadis.Util.expect
import dk.alfabetacain.scadis.Util.toBS
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import dk.alfabetacain.scadis.parser.Value

/**
 * User-facing Redis client. Typed commands over an encoder/decoder pair.
 *
 * The same trait is implemented by both single-node and cluster backends —
 * the routing strategy is an infrastructure concern, invisible to callers.
 */
trait RedisClient[F[_], I, O] {
  def get(key: I): F[Option[O]]
  def set(key: I, value: I): F[Boolean]
  def ping(): F[String]
  def clientId(): F[Long]
  def killClient(filters: NonEmptyList[KillClientFilter], killMe: Boolean): F[Long]
}

/**
 * Internal escape hatch for sending raw RESP commands. Not part of the
 * public API — exposed as `private[scadis]` for testing and internal use.
 */
private[scadis] trait RawCommands[F[_]] {
  def raw(arguments: NonEmptyList[Value.RBulkString]): F[Value]
}

/**
 * Abstraction over "where does this command go?"
 *
 * Single-node: always the one connection, key is ignored.
 * Cluster: routes by key slot when a key is present, falls back to
 *          the main address otherwise. Handles MOVED/ASK redirects.
 */
private[scadis] trait Router[F[_]] {
  def send(args: NonEmptyList[Value.RBulkString], key: Option[Value.RBulkString]): F[Value]
}

/** Routes everything to a single connection, ignoring the key. */
private[scadis] class SingleNodeRouter[F[_]](conn: Connection[F]) extends Router[F] {
  override def send(
      args: NonEmptyList[Value.RBulkString],
      key: Option[Value.RBulkString]
  ): F[Value] = conn.send(args)
}

/**
 * Shared implementation of all typed commands, parameterized by a Router.
 * The only difference between single-node and cluster backends is the
 * Router instance — everything else is defined here once.
 */
private[scadis] class RedisClientImpl[F[_]: Sync, I, O](
    router: Router[F],
    encoder: Encoder[I],
    decoder: Decoder[O]
) extends RedisClient[F, I, O]
    with RawCommands[F] {

  private def encode(input: I): Value.RBulkString = encoder.encode(input)

  override def raw(arguments: NonEmptyList[Value.RBulkString]): F[Value] =
    router.send(arguments, None)

  override def get(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("GET"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def set(key: I, value: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SET"), encodedKey, encode(value)), Some(encodedKey)),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def ping(): F[String] = {
    expect(
      router.send(NonEmptyList.of(toBS("PING")), None),
      {
        case simple: Value.RString => simple.value
      }
    )
  }

  override def clientId(): F[Long] = {
    expect(
      router.send(NonEmptyList.of(toBS("CLIENT"), toBS("ID")), None),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def killClient(filters: NonEmptyList[KillClientFilter], killMe: Boolean): F[Long] = {
    val encodedFilters = filters.map {
      case KillClientFilter.Id(value) => toBS(value.toString())
    }
    expect(
      router.send(
        NonEmptyList.of(toBS("CLIENT"), toBS("KILL"), toBS("ID")) ++ encodedFilters.toList ++ List(
          toBS("SKIPME"),
          toBS(if (killMe) "yes" else "no")
        ),
        None
      ),
      {
        case simple: Value.RString => if (simple.value == "OK") 1 else 0
        case number: Value.RLong   => number.value
      }
    )
  }
}
