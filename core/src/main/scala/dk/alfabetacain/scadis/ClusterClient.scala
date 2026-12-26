package dk.alfabetacain.scadis

import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.SocketAddress
import dk.alfabetacain.scadis.Client.KillClientFilter
import dk.alfabetacain.scadis.Util.expect
import dk.alfabetacain.scadis.Util.toBS
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import org.typelevel.log4cats.Logger

trait ClusterClient[F[_], I, O] {
  def get(key: I): F[Option[O]]
  def set(key: I, value: I): F[Boolean]
  def ping(): F[String]
  def clientId(): F[Long]
  def killClient(filters: NonEmptyList[KillClientFilter], killMe: Boolean): F[Long]
  def raw(arguments: NonEmptyList[Value.RBulkString]): F[Value]
}

private[scadis] class ClusterClientImpl[F[_]: Async, I, O](
    mainAddress: SocketAddress[Host],
    encoder: Encoder[I],
    decoder: Decoder[O],
    cluster: Cluster[F],
) extends ClusterClient[F, I, O] {

  private val MaxRedirects = 5

  override def raw(
      arguments: NonEmptyList[Value.RBulkString],
  ): F[Value] = rawToAddress(arguments)

  private def rawToAddress(
      arguments: NonEmptyList[Value.RBulkString],
      address: Option[SocketAddress[Host]] = None,
      redirectsLeft: Int = MaxRedirects
  ): F[Value] = {
    val usedAddress = address.getOrElse(mainAddress)
    for {
      someClient <- cluster.getConnectionFromAddress(usedAddress)
      sendResult <- someClient.send(arguments)
      withRedirects <- handleMoved(sendResult, usedAddress, arguments, redirectsLeft)
    } yield withRedirects
  }

  /**
   * Routes a command to the node responsible for the key's hash slot.
   * Falls back to MOVED redirects if the slot map is stale, and to
   * mainAddress-based routing if the cluster is still converging
   * (CLUSTERDOWN) or the slot map has no entry for this slot.
   *
   * If the connection is evicted mid-send (ConnectionClosedException),
   * retries via the updated slot map — same pattern as MOVED redirects.
   * This handles the case where refresh() evicts a connection while a
   * command is in-flight on it. The slot map has already been updated
   * by the time eviction happens, so the retry naturally routes to the
   * new master.
   */
  private def rawToSlot(
      arguments: NonEmptyList[Value.RBulkString],
      key: Value.RBulkString,
      redirectsLeft: Int = MaxRedirects
  ): F[Value] = {
    val slot = Cluster.keyToSlot(key.value)
    for {
      result <- cluster.getConnectionFromHash(slot).attempt
      value <- result match {
        case Left(_) =>
          // Slot map has no entry — fall back to mainAddress + MOVED
          rawToAddress(arguments)
        case Right(someClient) =>
          someClient.send(arguments).attempt.flatMap {
            case Left(_: Connection.ConnectionClosedException) if redirectsLeft > 0 =>
              // Connection was evicted mid-send (e.g. refresh() removed the
              // master). The slot map is already updated, so retrying will
              // route to the new master. Same pattern as MOVED redirects.
              rawToSlot(arguments, key, redirectsLeft - 1)
            case Left(e) =>
              Async[F].raiseError(e)
            case Right(sendResult) =>
              sendResult match {
                case ClusterClient.MovedMatch(moved) =>
                  val newAddressString = s"${moved.host.getOrElse(mainAddress.host.toString())}:${moved.port}"
                  Async[F].fromOption(
                    SocketAddress.fromString(newAddressString),
                    new IllegalStateException(s"Could not parse MOVED: $moved")
                  ).flatMap(newAddress => rawToAddress(arguments, Some(newAddress)))
                case ClusterClient.AskMatch(ask) if redirectsLeft > 0 =>
                  // Temporary redirect during slot migration. Send with
                  // ASKING flag to the target node. Slot map NOT updated.
                  handleAsk(ask, arguments, mainAddress.host, redirectsLeft)
                case ClusterClient.AskMatch(ask) =>
                  Async[F].raiseError(
                    new IllegalStateException(
                      s"Too many redirects (max $MaxRedirects). Last ASK: $ask"
                    )
                  )
                case Value.RError(msg) if msg.contains("CLUSTERDOWN") =>
                  // Cluster still converging — fall back to mainAddress + MOVED
                  rawToAddress(arguments)
                case _ => Async[F].pure(sendResult)
              }
          }
      }
    } yield value
  }

  /** Handle an ASK redirect: send the command to the target node with the
    * ASKING flag prepended. ASK is temporary (slot migration) — the slot map
    * is NOT updated. The connection's sendAsking prepends ASKING on the wire
    * and the reader skips the ASKING +OK response.
    *
    * The result is routed back through handleMoved so further redirects
    * (MOVED/ASK/CLUSTERDOWN) from the ASK target are followed, with the
    * redirect budget decremented. On ConnectionClosedException (the target's
    * connection was evicted mid-send), a fresh connection is obtained and
    * the send retried once.
    */
  private def handleAsk(
      ask: ClusterClient.Moved,
      arguments: NonEmptyList[Value.RBulkString],
      fallbackHost: Host,
      redirectsLeft: Int
  ): F[Value] = {
    val newAddressString = s"${ask.host.getOrElse(fallbackHost.toString)}:${ask.port}"
    Async[F].fromOption(
      SocketAddress.fromString(newAddressString),
      new IllegalStateException(s"Could not parse ASK: $ask")
    ).flatMap { newAddress =>
      def sendWithRetry(attemptsLeft: Int): F[Value] =
        cluster.getConnectionFromAddress(newAddress).flatMap { conn =>
          conn.sendAsking(arguments).attempt.flatMap {
            case Left(_: Connection.ConnectionClosedException) if attemptsLeft > 0 =>
              // Target's connection was evicted mid-send (e.g. refresh()
              // removed it — it's not a master yet). Get a fresh connection
              // (the cache entry was removed by eviction) and retry.
              sendWithRetry(attemptsLeft - 1)
            case Left(e) => Async[F].raiseError(e)
            case Right(result) =>
              // Route through handleMoved so further redirects from the
              // ASK target are followed with the remaining budget.
              handleMoved(result, newAddress, arguments, redirectsLeft - 1)
          }
        }
      sendWithRetry(attemptsLeft = 1)
    }
  }

  private def handleMoved(
      sendResult: Value,
      usedAddress: SocketAddress[Host],
      arguments: NonEmptyList[Value.RBulkString],
      redirectsLeft: Int
  ): F[Value] = {
    sendResult match {
      case ClusterClient.MovedMatch(moved) if redirectsLeft > 0 =>
        val newAddressString = s"${moved.host.getOrElse(usedAddress.host.toString())}:${moved.port}"
        Async[F].fromOption(
          SocketAddress.fromString(newAddressString),
          new IllegalStateException(
            s"Could not parse socket address from moved instruction. Instruction = $moved, attempted parsing '$newAddressString'"
          )
        ).flatMap(newAddress => rawToAddress(arguments, Some(newAddress), redirectsLeft - 1))
      case ClusterClient.MovedMatch(moved) =>
        Async[F].raiseError(
          new IllegalStateException(
            s"Too many MOVED redirects (max $MaxRedirects). Last redirect: $moved"
          )
        )
      case ClusterClient.AskMatch(ask) if redirectsLeft > 0 =>
        // Temporary redirect during slot migration. Send with ASKING flag.
        handleAsk(ask, arguments, usedAddress.host, redirectsLeft)
      case ClusterClient.AskMatch(ask) =>
        Async[F].raiseError(
          new IllegalStateException(
            s"Too many redirects (max $MaxRedirects). Last ASK: $ask"
          )
        )
      case Value.RError(msg) if msg.contains("CLUSTERDOWN") =>
        // Both the slot master and mainAddress returned CLUSTERDOWN.
        // Surface a clear error instead of letting it fall through to
        // the caller's response parser as "unparsable response".
        Async[F].raiseError(
          new IllegalStateException(s"Cluster is down: $msg")
        )
      case _ =>
        Async[F].pure(sendResult)
    }
  }

  private def encode(input: I): Value.RBulkString = encoder.encode(input)

  override def get(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      rawToSlot(NonEmptyList.of(toBS("GET"), encodedKey), encodedKey),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def set(key: I, value: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      rawToSlot(NonEmptyList.of(toBS("SET"), encodedKey, encode(value)), encodedKey),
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

  override def killClient(filters: NonEmptyList[KillClientFilter], killMe: Boolean): F[Long] = {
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

object ClusterClient {

  final case class Config(autoReconnect: Boolean)

  private[scadis] final case class Moved(hash: Int, host: Option[String], port: Int)

  private[scadis] object MovedMatch {

    import cats.parse.{Numbers, Parser}

    /**
     * Parses Redis MOVED errors: "MOVED <slot> <host>:<port>".
     * The host may contain colons (IPv6), so we grab the full address
     * and split on the last colon to separate host from port.
     */
    private val movedParser: Parser[Moved] = {
      val prefix = Parser.string("MOVED ") *> Numbers.bigInt.map(_.toInt) <* Parser.char(' ')
      (prefix ~ Parser.charsWhile(_ => true)).mapFilter { case (hash, addr) =>
        val colonIdx = addr.lastIndexOf(':')
        if (colonIdx < 0) None
        else {
          val host = addr.substring(0, colonIdx)
          addr.substring(colonIdx + 1).toIntOption.map { port =>
            Moved(hash, Option(host).filter(_.nonEmpty), port)
          }
        }
      }
    }

    def unapply(input: Value): Option[Moved] = {
      input match {
        case err: Value.RError =>
          movedParser.parse(err.value).toOption.map(_._2)
        case _ => None
      }
    }
  }

  private[scadis] object AskMatch {

    import cats.parse.{Numbers, Parser}

    /**
     * Parses Redis ASK errors: "ASK <slot> <host>:<port>".
     * Same format as MOVED — the host may contain colons (IPv6).
     */
    private val askParser: Parser[Moved] = {
      val prefix = Parser.string("ASK ") *> Numbers.bigInt.map(_.toInt) <* Parser.char(' ')
      (prefix ~ Parser.charsWhile(_ => true)).mapFilter { case (hash, addr) =>
        val colonIdx = addr.lastIndexOf(':')
        if (colonIdx < 0) None
        else {
          val host = addr.substring(0, colonIdx)
          addr.substring(colonIdx + 1).toIntOption.map { port =>
            Moved(hash, Option(host).filter(_.nonEmpty), port)
          }
        }
      }
    }

    def unapply(input: Value): Option[Moved] = {
      input match {
        case err: Value.RError =>
          askParser.parse(err.value).toOption.map(_._2)
        case _ => None
      }
    }
  }

  def make[F[_]: Async: Parallel: Logger: Network, I, O](
      address: SocketAddress[Host],
      config: Config,
      encoder: Encoder[I],
      decoder: Decoder[O]
  ): Resource[F, ClusterClient[F, I, O]] = {
    for {
      cluster <- Cluster.make[F](address, config.autoReconnect)
      clusterClient =
        new ClusterClientImpl[F, I, O](address, encoder, decoder, cluster)
    } yield clusterClient
  }
}
