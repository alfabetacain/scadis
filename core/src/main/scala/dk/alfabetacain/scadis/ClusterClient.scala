package dk.alfabetacain.scadis

import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
import com.comcast.ip4s.SocketAddress
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import org.typelevel.log4cats.Logger

/**
 * Cluster-aware router. Routes key-based commands to the slot master,
 * follows MOVED/ASK redirects, handles CLUSTERDOWN.
 */
private[scadis] class ClusterRouter[F[_]: Async](
    cluster: Cluster[F],
    mainAddress: SocketAddress[Host]
) extends Router[F] {

  private val MaxRedirects = 5

  override def send(
      args: NonEmptyList[Value.RBulkString],
      key: Option[Value.RBulkString]
  ): F[Value] = key match {
    case Some(k) => rawToSlot(args, k)
    case None    => rawToAddress(args)
  }

  override def scanSends: F[List[NonEmptyList[Value.RBulkString] => F[Value]]] =
    cluster.getMasterConnections().map(_.map(_.send))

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
            case Left(_: ConnectionClosedException) if redirectsLeft > 0 =>
              // Connection was evicted mid-send. Slot map is already updated,
              // so retrying routes to the new master.
              rawToSlot(arguments, key, redirectsLeft - 1)
            case Left(e) =>
              Async[F].raiseError(e)
            case Right(sendResult) =>
              sendResult match {
                case ClusterClient.MovedMatch(moved) =>
                  val host = moved.host.getOrElse(mainAddress.host)
                  val newAddress = SocketAddress(host, moved.port)
                  rawToAddress(arguments, Some(newAddress))
                case ClusterClient.AskMatch(ask) if redirectsLeft > 0 =>
                  handleAsk(ask, arguments, mainAddress.host, redirectsLeft)
                case ClusterClient.AskMatch(ask) =>
                  Async[F].raiseError(
                    new TooManyRedirectsException(
                      s"Too many redirects (max $MaxRedirects). Last ASK: $ask"
                    )
                  )
                case Value.RError(msg) if msg.contains("CLUSTERDOWN") =>
                  rawToAddress(arguments)
                case Value.RError(msg) if msg.contains("CROSSSLOT") =>
                  Async[F].raiseError(
                    new CrossSlotException(
                      s"Multi-key command crossed hash slots. " +
                      s"Use hash tags ({...}) to co-locate keys in the same slot. " +
                      s"Redis error: $msg"
                    )
                  )
                case _ => Async[F].pure(sendResult)
              }
          }
      }
    } yield value
  }

  /** Handle an ASK redirect: send with the ASKING flag to the target node.
   * ASK is temporary (slot migration) — the slot map is NOT updated. */
  private def handleAsk(
      ask: ClusterClient.Moved,
      arguments: NonEmptyList[Value.RBulkString],
      fallbackHost: Host,
      redirectsLeft: Int
  ): F[Value] = {
    val host = ask.host.getOrElse(fallbackHost)
    val newAddress = SocketAddress(host, ask.port)
    def sendWithRetry(attemptsLeft: Int): F[Value] =
      cluster.getConnectionFromAddress(newAddress).flatMap { conn =>
        conn.sendAsking(arguments).attempt.flatMap {
          case Left(_: ConnectionClosedException) if attemptsLeft > 0 =>
            sendWithRetry(attemptsLeft - 1)
          case Left(e) => Async[F].raiseError(e)
          case Right(result) =>
            handleMoved(result, newAddress, arguments, redirectsLeft - 1)
        }
      }
    sendWithRetry(attemptsLeft = 1)
  }

  private def handleMoved(
      sendResult: Value,
      usedAddress: SocketAddress[Host],
      arguments: NonEmptyList[Value.RBulkString],
      redirectsLeft: Int
  ): F[Value] = {
    sendResult match {
      case ClusterClient.MovedMatch(moved) if redirectsLeft > 0 =>
        val host = moved.host.getOrElse(usedAddress.host)
        val newAddress = SocketAddress(host, moved.port)
        rawToAddress(arguments, Some(newAddress), redirectsLeft - 1)
      case ClusterClient.MovedMatch(moved) =>
        Async[F].raiseError(
          new TooManyRedirectsException(
            s"Too many MOVED redirects (max $MaxRedirects). Last redirect: $moved"
          )
        )
      case ClusterClient.AskMatch(ask) if redirectsLeft > 0 =>
        handleAsk(ask, arguments, usedAddress.host, redirectsLeft)
      case ClusterClient.AskMatch(ask) =>
        Async[F].raiseError(
          new TooManyRedirectsException(
            s"Too many redirects (max $MaxRedirects). Last ASK: $ask"
          )
        )
      case Value.RError(msg) if msg.contains("CLUSTERDOWN") =>
        Async[F].raiseError(
          new ClusterDownException(s"Cluster is down: $msg")
        )
      case Value.RError(msg) if msg.contains("CROSSSLOT") =>
        Async[F].raiseError(
          new CrossSlotException(
            s"Multi-key command crossed hash slots. " +
            s"Use hash tags ({...}) to co-locate keys in the same slot. " +
            s"Redis error: $msg"
          )
        )
      case _ =>
        Async[F].pure(sendResult)
    }
  }
}

object ClusterClient {

  final case class Config(autoReconnect: Boolean)

  private[scadis] final case class Moved(hash: Int, host: Option[Host], port: Port)

  private[scadis] object MovedMatch {

    import cats.parse.{Numbers, Parser}

    /** Strips brackets from bracketed IPv6 addresses (e.g. "[::1]" → "::1"). */
    private def stripBrackets(s: String): String = {
      if (s.startsWith("[") && s.endsWith("]")) s.substring(1, s.length - 1)
      else s
    }

    /** Parses Redis MOVED errors: "MOVED <slot> <host>:<port>". */
    private val movedParser: Parser[Moved] = {
      val prefix = Parser.string("MOVED ") *> Numbers.bigInt.map(_.toInt) <* Parser.char(' ')
      (prefix ~ Parser.charsWhile(_ => true)).mapFilter { case (hash, addr) =>
        val colonIdx = addr.lastIndexOf(':')
        if (colonIdx < 0) None
        else {
          val hostStr = stripBrackets(addr.substring(0, colonIdx))
          val portStr = addr.substring(colonIdx + 1)
          for {
            host <- if (hostStr.nonEmpty) Host.fromString(hostStr).map(Some(_)) else Some(None)
            port <- Port.fromString(portStr)
          } yield Moved(hash, host, port)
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

    /** Strips brackets from bracketed IPv6 addresses (e.g. "[::1]" → "::1"). */
    private def stripBrackets(s: String): String = {
      if (s.startsWith("[") && s.endsWith("]")) s.substring(1, s.length - 1)
      else s
    }

    /** Parses Redis ASK errors: "ASK <slot> <host>:<port>". */
    private val askParser: Parser[Moved] = {
      val prefix = Parser.string("ASK ") *> Numbers.bigInt.map(_.toInt) <* Parser.char(' ')
      (prefix ~ Parser.charsWhile(_ => true)).mapFilter { case (hash, addr) =>
        val colonIdx = addr.lastIndexOf(':')
        if (colonIdx < 0) None
        else {
          val hostStr = stripBrackets(addr.substring(0, colonIdx))
          val portStr = addr.substring(colonIdx + 1)
          for {
            host <- if (hostStr.nonEmpty) Host.fromString(hostStr).map(Some(_)) else Some(None)
            port <- Port.fromString(portStr)
          } yield Moved(hash, host, port)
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

  /** Cluster client. Routes commands by hash slot, follows redirects. */
  def make[F[_]: Async: Parallel: Logger: Network, I, O](
      address: SocketAddress[Host],
      config: Config,
      encoder: Encoder[I],
      decoder: Decoder[O]
  ): Resource[F, RedisClient[F, I, O]] = {
    for {
      cluster <- Cluster.make[F](address, config.autoReconnect)
      router = new ClusterRouter[F](cluster, address)
      client = new RedisClientImpl[F, I, O](router, encoder, decoder)
    } yield client
  }
}
