package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.NonEmptyHotswap
import cats.effect.syntax.all.*
import cats.syntax.all.*
import dk.alfabetacain.scadis.parser.Value
import fs2.Chunk
import fs2.Stream
import fs2.concurrent.Channel
import fs2.interop.scodec.StreamDecoder
import fs2.io.net.Socket
import org.typelevel.log4cats.Logger

/** A message received on a Pub/Sub subscription. */
sealed trait PubSubMessage
object PubSubMessage {
  /** A message on a directly subscribed channel. */
  final case class Message(channel: String, payload: Array[Byte]) extends PubSubMessage

  /** A message matching a pattern subscription. */
  final case class PMessage(pattern: String, channel: String, payload: Array[Byte]) extends PubSubMessage
}

/**
 * A dedicated Pub/Sub subscriber connection.
 *
 * In RESP2, once a connection receives SUBSCRIBE it enters subscriber mode
 * and can only handle pub/sub commands (SUBSCRIBE, UNSUBSCRIBE, PING, QUIT,
 * RESET). Regular commands (GET, SET, etc.) are rejected by the server.
 *
 * This means a subscriber connection is fundamentally different from a
 * regular command connection — it's a push-based channel where the server
 * sends messages unsolicited. Hence the separate type.
 *
 * Features:
 *   - Bounded message buffer (10 messages) with backpressure
 *   - Automatic reconnection with subscription recovery
 *   - Channel-based message delivery — stream fails on resource release
 *
 * Usage:
 * {{{
 *   Subscriber.make(connect).use { sub =>
 *     sub.subscribe(NonEmptyList.of("news", "alerts")) *>
 *     sub.messages.evalMap(msg => process(msg)).compile.drain
 *   }
 *   // Resource released: socket closed, reader stopped, channel closed.
 *   // Any pending/future stream consumption fails (does not hang).
 * }}}
 */
trait Subscriber[F[_]] {
  /** Subscribe to one or more channels. Completes when Redis confirms. */
  def subscribe(channels: NonEmptyList[String]): F[Unit]

  /** Subscribe to glob-style patterns (e.g. "news.*"). Completes when Redis confirms. */
  def psubscribe(patterns: NonEmptyList[String]): F[Unit]

  /** Unsubscribe from channels. Completes when Redis confirms. */
  def unsubscribe(channels: NonEmptyList[String]): F[Unit]

  /** Unsubscribe from patterns. Completes when Redis confirms. */
  def punsubscribe(patterns: NonEmptyList[String]): F[Unit]

  /**
   * Stream of incoming messages. Buffered up to 10 messages — when the
   * buffer is full, the reader blocks (backpressure propagates to the
   * TCP layer).
   *
   * The stream fails when the Subscriber resource is released (the
   * underlying Channel is closed). Consume this stream within the
   * Resource's `use` block.
   */
  def messages: Stream[F, PubSubMessage]
}

object Subscriber {

  /** Maximum number of buffered messages before backpressure kicks in. */
  private val BufferSize = 10

  def make[F[_]: Async: Logger](
      connect: Resource[F, Socket[F]],
      autoReconnect: Boolean = true
  ): Resource[F, Subscriber[F]] = {
    for {
      queue  <- Resource.eval(Channel.bounded[F, PubSubMessage](BufferSize))
      // Tracks pending subscribe/unsubscribe confirmations.
      pending <- Resource.eval(
        Ref.of[F, Map[String, Deferred[F, Either[Throwable, Unit]]]](Map.empty)
      )
      closed <- Resource.eval(Ref.of[F, Boolean](false))
      // Track active subscriptions for reconnect recovery.
      subscriptions <- Resource.eval(Ref.of[F, Subscriptions](Subscriptions.empty))
      // NonEmptyHotswap manages the socket lifecycle and reconnection.
      hotswap <- NonEmptyHotswap[F, Socket[F]](connect)
      subscriber = new SubscriberImpl[F](hotswap, queue, pending, closed, subscriptions)
      // Background reader with reconnect loop.
      _ <- readerLoop(hotswap, connect, queue, pending, closed, subscriptions, autoReconnect)
        .onError { case e =>
          closed.set(true) *> pending.get.flatMap {
            _.values.toList.traverse_(_.complete(Left(e)).void)
          }
        }
        .background
      _ <- Resource.onFinalize(
        closed.set(true) *>
        queue.close *>
        pending.get.flatMap {
          _.values.toList.traverse_(
            _.complete(Left(new ConnectionClosedException())).void
          )
        }
      )
    } yield subscriber
  }

  /** Tracks active channel and pattern subscriptions for reconnect recovery. */
  private final case class Subscriptions(channels: Set[String], patterns: Set[String])
  private object Subscriptions {
    val empty: Subscriptions = Subscriptions(Set.empty, Set.empty)
  }

  /**
   * Background reader loop with reconnection support.
   *
   * Runs on the current socket from the hotswap. When the connection drops:
   *   1. If autoReconnect is false, the loop terminates.
   *   2. If autoReconnect is true, swap in a new socket, re-subscribe to all
   *      previously active channels/patterns, and continue reading.
   */
  private def readerLoop[F[_]: Async: Logger](
      hotswap: NonEmptyHotswap[F, Socket[F]],
      connect: Resource[F, Socket[F]],
      queue: Channel[F, PubSubMessage],
      pending: Ref[F, Map[String, Deferred[F, Either[Throwable, Unit]]]],
      closed: Ref[F, Boolean],
      subscriptions: Ref[F, Subscriptions],
      autoReconnect: Boolean
  ): F[Unit] = {
    val log = Logger[F]
    
    def readOnSocket(socket: Socket[F]): F[Unit] = {
      socket.reads
        .through(StreamDecoder.many(Value.combined).toPipeByte)
        .evalMap { value =>
          parseFrame(value) match {
            case Frame.SubscribeConfirmation(channel) =>
              confirmPending(pending, channel, Right(()))
            case Frame.UnsubscribeConfirmation(channel) =>
              confirmPending(pending, channel, Right(()))
            case Frame.Message(channel, payload) =>
              queue.send(PubSubMessage.Message(channel, payload)).void
            case Frame.PMessage(pattern, channel, payload) =>
              queue.send(PubSubMessage.PMessage(pattern, channel, payload)).void
            case Frame.Unknown(_) =>
              Async[F].unit
          }
        }
        .compile
        .drain
    }
    
    def resubscribe(socket: Socket[F]): F[Unit] = {
      subscriptions.get.flatMap { subs =>
        val allChannels = subs.channels.toList
        val allPatterns = subs.patterns.toList
        
        val resubChannels =
          if (allChannels.nonEmpty)
            writeCommand(socket, "SUBSCRIBE", allChannels)
          else Async[F].unit
        
        val resubPatterns =
          if (allPatterns.nonEmpty)
            writeCommand(socket, "PSUBSCRIBE", allPatterns)
          else Async[F].unit
        
        resubChannels *> resubPatterns
      }
    }
    
    def loop: F[Unit] = {
      hotswap.get.use { socket =>
        readOnSocket(socket).attempt.flatMap {
          case Right(_) =>
            // Clean EOF — check if we should reconnect.
            closed.get.flatMap { isClosed =>
              if (isClosed || !autoReconnect) Async[F].unit
              else reconnectAndContinue
            }
          case Left(e) =>
            closed.get.flatMap { isClosed =>
              if (isClosed || !autoReconnect) Async[F].raiseError(e)
              else {
                log.info(s"Subscriber connection lost: ${e.getMessage}. Reconnecting...") *>
                reconnectAndContinue
              }
            }
        }
      }
    }
    
    def reconnectAndContinue: F[Unit] = {
      for {
        _ <- log.info("Reconnecting subscriber...")
        _ <- hotswap.swap(connect)
        newSocket <- hotswap.get.use(Async[F].pure)
        _ <- resubscribe(newSocket)
        _ <- log.info("Subscriber reconnected and resubscribed")
        _ <- loop
      } yield ()
    }
    
    loop
  }

  /** Write a command directly to the socket (used for resubscribe on reconnect). */
  private def writeCommand[F[_]](
      socket: Socket[F],
      cmd: String,
      names: List[String]
  ): F[Unit] = {
    val args = NonEmptyList(
      Value.RBulkString(cmd.getBytes("US-ASCII")),
      names.map(n => Value.RBulkString(n.getBytes("US-ASCII")))
    )
    val arr = Value.RArray(args.toList)
    val bytes = Value.combined.encode(arr).toOption.getOrElse(
      throw new EncodingException(s"Failed to encode command: $args")
    ).toByteArray
    socket.write(Chunk.array(bytes))
  }

  private def confirmPending[F[_]: Async](
      pending: Ref[F, Map[String, Deferred[F, Either[Throwable, Unit]]]],
      channel: String,
      result: Either[Throwable, Unit]
  ): F[Unit] = {
    pending.modify { m =>
      (m - channel, m.get(channel))
    }.flatMap {
      case Some(d) => d.complete(result).void
      case None    => Async[F].unit
    }
  }

  /** Parsed Pub/Sub protocol frame. */
  private sealed trait Frame
  private object Frame {
    case class SubscribeConfirmation(channel: String) extends Frame
    case class UnsubscribeConfirmation(channel: String) extends Frame
    case class Message(channel: String, payload: Array[Byte]) extends Frame
    case class PMessage(pattern: String, channel: String, payload: Array[Byte]) extends Frame
    case class Unknown(value: Value) extends Frame
  }

  /** Parse a RESP Value into a Pub/Sub frame. */
  private def parseFrame(value: Value): Frame = {
    value match {
      case Value.RArray(List(
        Value.RBulkString(kind),
        Value.RBulkString(channel),
        Value.RLong(_)
      )) if new String(kind, "US-ASCII") == "subscribe" =>
        Frame.SubscribeConfirmation(new String(channel, "US-ASCII"))

      case Value.RArray(List(
        Value.RBulkString(kind),
        Value.RBulkString(channel),
        Value.RLong(_)
      )) if new String(kind, "US-ASCII") == "psubscribe" =>
        Frame.SubscribeConfirmation(new String(channel, "US-ASCII"))

      case Value.RArray(List(
        Value.RBulkString(kind),
        Value.RBulkString(channel),
        Value.RLong(_)
      )) if new String(kind, "US-ASCII") == "unsubscribe" =>
        Frame.UnsubscribeConfirmation(new String(channel, "US-ASCII"))

      case Value.RArray(List(
        Value.RBulkString(kind),
        Value.RBulkString(channel),
        Value.RLong(_)
      )) if new String(kind, "US-ASCII") == "punsubscribe" =>
        Frame.UnsubscribeConfirmation(new String(channel, "US-ASCII"))

      case Value.RArray(List(
        Value.RBulkString(kind),
        Value.RBulkString(channel),
        Value.RBulkString(payload)
      )) if new String(kind, "US-ASCII") == "message" =>
        Frame.Message(new String(channel, "US-ASCII"), payload)

      case Value.RArray(List(
        Value.RBulkString(kind),
        Value.RBulkString(pattern),
        Value.RBulkString(channel),
        Value.RBulkString(payload)
      )) if new String(kind, "US-ASCII") == "pmessage" =>
        Frame.PMessage(
          new String(pattern, "US-ASCII"),
          new String(channel, "US-ASCII"),
          payload
        )

      case other =>
        Frame.Unknown(other)
    }
  }

  private class SubscriberImpl[F[_]: Async](
      hotswap: NonEmptyHotswap[F, Socket[F]],
      queue: Channel[F, PubSubMessage],
      pending: Ref[F, Map[String, Deferred[F, Either[Throwable, Unit]]]],
      closed: Ref[F, Boolean],
      subscriptions: Ref[F, Subscriptions]
  ) extends Subscriber[F] {

    override def subscribe(channels: NonEmptyList[String]): F[Unit] =
      sendCommand("SUBSCRIBE", channels)

    override def psubscribe(patterns: NonEmptyList[String]): F[Unit] =
      sendCommand("PSUBSCRIBE", patterns)

    override def unsubscribe(channels: NonEmptyList[String]): F[Unit] =
      sendCommand("UNSUBSCRIBE", channels)

    override def punsubscribe(patterns: NonEmptyList[String]): F[Unit] =
      sendCommand("PUNSUBSCRIBE", patterns)

    override def messages: Stream[F, PubSubMessage] =
      queue.stream

    /**
     * Send a pub/sub command and wait for confirmations.
     *
     * Registers a Deferred per channel/pattern before sending, then waits
     * for all confirmations. The reader loop completes them.
     * Also tracks subscriptions for reconnect recovery.
     */
    private def sendCommand(
        cmd: String,
        names: NonEmptyList[String]
    ): F[Unit] = {
      for {
        isClosed <- closed.get
        _ <- if (isClosed) Async[F].raiseError(new ConnectionClosedException())
             else Async[F].unit
        // Register a Deferred for each channel/pattern before sending.
        deferreds <- names.traverse { name =>
          Deferred[F, Either[Throwable, Unit]].flatMap { d =>
            pending.update(_ + (name -> d)).as((name, d))
          }
        }
        // Send the command on the current socket.
        _ <- hotswap.get.use { socket =>
          val args = NonEmptyList(
            Value.RBulkString(cmd.getBytes("US-ASCII")),
            names.map(n => Value.RBulkString(n.getBytes("US-ASCII"))).toList
          )
          val arr = Value.RArray(args.toList)
          val bytes = Value.combined.encode(arr).toOption.getOrElse(
            throw new EncodingException(s"Failed to encode command: $args")
          ).toByteArray
          socket.write(Chunk.array(bytes))
        }
        // Wait for all confirmations.
        _ <- deferreds.traverse_ { case (_, d) =>
          d.get.flatMap(Async[F].fromEither)
        }
        // Track subscription for reconnect recovery.
        _ <- cmd match {
          case "SUBSCRIBE" =>
            subscriptions.update(s => s.copy(channels = s.channels ++ names.toList))
          case "PSUBSCRIBE" =>
            subscriptions.update(s => s.copy(patterns = s.patterns ++ names.toList))
          case "UNSUBSCRIBE" =>
            subscriptions.update(s => s.copy(channels = s.channels -- names.toList))
          case "PUNSUBSCRIBE" =>
            subscriptions.update(s => s.copy(patterns = s.patterns -- names.toList))
          case _ => Async[F].unit
        }
      } yield ()
    }
  }
}

