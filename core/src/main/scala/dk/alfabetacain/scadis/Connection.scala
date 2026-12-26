package dk.alfabetacain.scadis

import cats.MonadThrow
import cats.data.Chain
import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.NonEmptyHotswap
import cats.effect.std.Semaphore
import cats.effect.syntax.all.*
import cats.syntax.all.*
import dk.alfabetacain.scadis.parser.Value
import fs2.Chunk
import fs2.interop.scodec.StreamDecoder
import fs2.io.net.Socket
import org.typelevel.log4cats.Logger

trait Connection[F[_]] {
  def send(input: NonEmptyList[Value.RBulkString]): F[Value]

  /** Send a command with the ASKING flag prepended on the wire.
    * Used for ASK redirects during slot migration: the target node doesn't
    * yet consider itself the slot owner, so ASKING (a one-shot per-connection
    * flag) must precede the command on the same socket.
    *
    * ASKING is a regular Redis command that returns +OK, so an asking item
    * produces two responses on the wire. The reader skips the first one.
    */
  def sendAsking(input: NonEmptyList[Value.RBulkString]): F[Value]
}

/**
 * Connection implementation using a single Ref as the source of truth.
 *
 * All pending items live in one Ref from send() until their response arrives.
 * There are no handoffs between structures, so cancellation cannot strand
 * items in-flight between buffers.
 *
 * State model:
 *   - `unsent`: items appended by send(), not yet written to the current socket
 *   - `sent`:   items written to the current socket, awaiting responses
 *
 * On reconnect, `sent` is prepended back onto `unsent` so everything is re-sent.
 * This gives at-least-once delivery: a cancellation between socket.write and the
 * state update causes a duplicate on reconnect, never a loss.
 */
object Connection {

  final class ConnectionClosedException() extends RuntimeException

  /** Pre-encoded ASKING command, prepended on the wire for asking items. */
  private val AskingCmd: Value.RArray =
    Value.RArray(List(Value.RBulkString("ASKING".getBytes("US-ASCII"))))

  final case class QueueItem[F[_]](
      cmd: Value.RArray,
      onComplete: Deferred[F, Either[Throwable, Value]],
      /** True if ASKING must be prepended before this command on the wire.
        * Immutable — set at creation, never mutated. On reconnect the item
        * is re-sent with ASKING prepended again (fresh socket needs it). */
      asking: Boolean = false
  )

  private case class State[F[_]](
      sent: Chain[QueueItem[F]],
      unsent: Chain[QueueItem[F]],
      closed: Boolean,
      /** True when the head of `sent` has asking=true and we have already
        * consumed its ASKING +OK response. Reset whenever the head is popped
        * or on reconnect. */
      askingResponseSeen: Boolean = false
  )

  def make[F[_]: Async: Logger](
      connect: Resource[F, Socket[F]],
      autoReconnect: Boolean = false,
      maxPending: Int = 10
  ): Resource[F, Connection[F]] = {
    for {
      state <- Resource.eval(
        Ref.of[F, State[F]](State(Chain.empty, Chain.empty, closed = false))
      )
      // Signaling: swapped on every state mutation. Writer waits on the current
      // Deferred; send() completes the old one and swaps in a fresh one.
      signal <- Resource.eval(
        Deferred[F, Unit].flatMap(d => Ref.of[F, Deferred[F, Unit]](d))
      )
      backpressure <- Resource.eval(Semaphore[F](maxPending.toLong))
      // NonEmptyHotswap acquires the initial socket during Resource acquisition.
      // If the TCP connect fails (refused, unreachable, etc.), acquisition
      // fails and the error propagates to the caller. This fixes the dead
      // error handler in Cluster.getConnectionFromAddress: previously the
      // connect ran inside a .background fiber and failures were invisible.
      // On reconnect, swap atomically releases the old socket and acquires
      // a new one. get returns a Resource that holds a semaphore read-lock,
      // preventing swap from releasing the socket while it is in use.
      hotswap <- NonEmptyHotswap[F, Socket[F]](connect)
      _ <- runStreams(state, signal, hotswap, connect, autoReconnect)
        .guarantee(shutdown(state))
        .background
      conn = new Connection[F] {
        private def sendInternal(input: NonEmptyList[Value.RBulkString], asking: Boolean): F[Value] = {
          for {
            onComplete <- Deferred[F, Either[Throwable, Value]]
            item = QueueItem(Value.RArray(input.toList), onComplete, asking)
            // Semaphore.permit.use auto-releases the permit on ALL exit paths:
            // cancellation, success, or error. This fixes the permit leak where
            // cancelling a send parked on onComplete.get never released the permit.
            result <- backpressure.permit.use { _ =>
              for {
                // Append + signal must be atomic w.r.t. cancellation.
                // If signalChange were outside this region, a cancel delivered
                // at region exit would skip it, stranding the item in `unsent`
                // with the writer never woken (missed wakeup bug).
                accepted <- Async[F].uncancelable { _ =>
                  for {
                    accepted <- state.modify { s =>
                      if (s.closed) (s, false)
                      else (s.copy(unsent = s.unsent :+ item), true)
                    }
                    _ <- if (accepted) signalChange(signal) else Async[F].unit
                  } yield accepted
                }
                value <- if (accepted) {
                  onComplete.get.flatMap(MonadThrow[F].fromEither)
                } else {
                  Async[F].raiseError(new ConnectionClosedException)
                }
              } yield value
            }
          } yield result
        }

        override def send(input: NonEmptyList[Value.RBulkString]): F[Value] =
          sendInternal(input, asking = false)

        override def sendAsking(input: NonEmptyList[Value.RBulkString]): F[Value] =
          sendInternal(input, asking = true)
      }
      _ <- Resource.onFinalize(shutdown(state))
    } yield conn
  }

  /** Swap in a fresh Deferred and complete the old one, waking any waiters. */
  private def signalChange[F[_]: Async](
      signal: Ref[F, Deferred[F, Unit]]
  ): F[Unit] = {
    for {
      fresh <- Deferred[F, Unit]
      old   <- signal.getAndSet(fresh)
      _     <- old.complete(())
    } yield ()
  }

  private def shutdown[F[_]: Async](state: Ref[F, State[F]]): F[Unit] = {
    for {
      remaining <- state.getAndSet(
        State(Chain.empty, Chain.empty, closed = true)
      )
      _ <- (remaining.sent ++ remaining.unsent).toList.traverse_ { item =>
        item.onComplete.complete(Left(new ConnectionClosedException)).void
      }
    } yield ()
  }

  private def writer[F[_]: Async](
      state: Ref[F, State[F]],
      signal: Ref[F, Deferred[F, Unit]],
      socket: Socket[F]
  ): F[Unit] = {
    def loop: F[Unit] = {
      for {
        currentSignal <- signal.get
        maybeItem <- state.modify { s =>
          s.unsent.uncons match {
            case Some((head, tail)) =>
              (s.copy(sent = s.sent :+ head, unsent = tail), Some(head))
            case None =>
              (s, None)
          }
        }
        _ <- maybeItem match {
          case Some(item) =>
            // State mutation is done (uncancelable, atomic). The socket write
            // is cancelable. If cancelled mid-write, the item sits in `sent`
            // and gets moved back to `unsent` on reconnect.
            // For asking items, ASKING + command go out in a single write so
            // no other fiber's command can interleave between them.
            val bytes =
              if (item.asking) encodeCmd(AskingCmd) ++ encode(item)
              else encode(item)
            Async[F].uncancelable { poll =>
              poll(socket.write(Chunk.array(bytes)))
            }.attempt.flatMap {
              case Right(_) => loop
              case Left(e)  => Async[F].raiseError(e)
            }
          case None =>
            // Nothing to write. Wait for a state change, then re-check.
            currentSignal.get *> loop
        }
      } yield ()
    }
    loop
  }

  private def encode[F[_]](item: QueueItem[F]): Array[Byte] = {
    encodeCmd(item.cmd)
  }

  private def encodeCmd(cmd: Value.RArray): Array[Byte] = {
    Value.combined.encode(cmd).toOption.getOrElse(
      throw new IllegalArgumentException(s"Failed to encode RESP value: $cmd")
    ).toByteArray
  }

  private def reader[F[_]: Async](
      state: Ref[F, State[F]],
      socket: Socket[F]
  ): F[Unit] = {
    socket.reads
      .through(StreamDecoder.many(parser.Value.combined).toPipeByte)
      .evalMap { response =>
        // Pop + complete must be atomic w.r.t. cancellation. Both operations
        // are fast (pure Ref modification + Deferred.complete), so the
        // uncancelable region is short.
        Async[F].uncancelable { _ =>
          for {
            maybeItem <- state.modify { s =>
              s.sent.uncons match {
                case Some((head, tail)) =>
                  if (head.asking && !s.askingResponseSeen) {
                    // First response for an asking item is ASKING's +OK.
                    // Skip it — the item stays at the head of `sent`.
                    // The next response will be the actual command result.
                    (s.copy(askingResponseSeen = true), None)
                  } else {
                    // Normal response (or the second response for an asking
                    // item). Complete the item and reset askingResponseSeen
                    // for the next head.
                    (s.copy(sent = tail, askingResponseSeen = false), Some(head))
                  }
                case None =>
                  // Response with no matching request. Should not happen with
                  // a well-behaved Redis server. Log and continue.
                  (s.copy(askingResponseSeen = false), None)
              }
            }
            _ <- maybeItem match {
              case Some(item) =>
                item.onComplete.complete(Right(response)).void
              case None =>
                Async[F].unit
            }
          } yield ()
        }
      }
      .compile
      .drain
  }

  /** Run writer+reader on a single socket until the connection drops. */
  private def runOnSocket[F[_]: Async](
      state: Ref[F, State[F]],
      signal: Ref[F, Deferred[F, Unit]],
      socket: Socket[F]
  ): F[Unit] = {
    val fibers = for {
      writerFiber <- writer(state, signal, socket).background
      readerFiber <- reader(state, socket).background
    } yield (readerFiber, writerFiber)
    fibers.use { case (readerFiber, writerFiber) =>
      // Note: .background returns a join effect F[Outcome[...]], not a Fiber.
      // The join returns Outcome.Errored as a value, never raises, so race
      // completes on any outcome — reconnect works for both errors and EOF.
      Async[F].race(writerFiber, readerFiber).void
    }
  }

  private def runStreams[F[_]: Async: Logger](
      state: Ref[F, State[F]],
      signal: Ref[F, Deferred[F, Unit]],
      hotswap: NonEmptyHotswap[F, Socket[F]],
      connect: Resource[F, Socket[F]],
      autoReconnect: Boolean
  ): F[Unit] = {
    val log = Logger[F]
    for {
      // get returns a Resource that holds a semaphore read-lock for the
      // duration of use, so swap cannot release the socket mid-use.
      _ <- hotswap.get.use { socket =>
        runOnSocket(state, signal, socket)
      }
      _ <- if (autoReconnect) {
        for {
          _ <- log.info("Reconnecting...")
          // Move everything that was sent but not acknowledged back to unsent.
          // These get re-written by the new writer fiber. Asking items get
          // ASKING prepended again — the fresh socket needs its own ASKING.
          // askingResponseSeen is reset since the new socket hasn't seen any
          // ASKING responses yet.
          reclaimed <- state.modify { s =>
            (s.copy(
              sent = Chain.empty,
              unsent = s.sent ++ s.unsent,
              askingResponseSeen = false
            ), s.sent.size)
          }
          _ <- log.info(s"Reclaimed $reclaimed in-flight items for re-send")
          _ <- signalChange(signal)
          // Swap atomically releases the old (broken) socket and acquires
          // a new one. If the new connect fails, the error propagates up and
          // terminates this fiber — pending sends are failed by shutdown.
          _ <- hotswap.swap(connect)
          _ <- runStreams(state, signal, hotswap, connect, autoReconnect)
        } yield ()
      } else {
        Async[F].unit
      }
    } yield ()
  }
}
