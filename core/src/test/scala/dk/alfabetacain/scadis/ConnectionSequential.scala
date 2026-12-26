package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Semaphore
import cats.syntax.all.*
import dk.alfabetacain.scadis.Connection.ConnectionClosedException
import dk.alfabetacain.scadis.parser.Value
import fs2.Chunk
import fs2.Pull
import fs2.Stream
import fs2.interop.scodec.StreamDecoder
import fs2.io.net.Socket

/**
 * Sequential reference implementation: one persistent connection, one send
 * at a time. No pipelining, no background writer/reader fibers.
 *
 * A Semaphore(1) mutex ensures only one send is in flight. Each send:
 *   1. Acquires the mutex
 *   2. Writes the command to the socket
 *   3. Reads exactly one response from the decoder stream
 *   4. Releases the mutex
 *
 * The decoder stream position is maintained across sends via a Ref, so
 * responses that arrive early stay buffered for the next read.
 *
 * Used for performance comparison: measures the baseline cost of
 * request-response without any pipelining machinery, on a reused connection.
 * Contrast with ConnectionSimple (fresh TCP connection per send) and
 * Connection (full pipelining with background fibers).
 */
object ConnectionSequential {

  private case class ConnState[F[_]](
      socket: Socket[F],
      release: F[Unit],
      decoder: Stream[F, Value]
  )

  def make[F[_]: Async](
      connect: Resource[F, Socket[F]],
      autoReconnect: Boolean = false
  ): Resource[F, Connection[F]] = {
    for {
      mutex <- Resource.eval(Semaphore[F](1))
      state <- Resource.eval(Ref.of[F, Option[ConnState[F]]](None))
      conn = new Connection[F] {
        override def send(input: NonEmptyList[Value.RBulkString]): F[Value] = {
          mutex.permit.use { _ =>
            sendLocked(input, state, connect, autoReconnect, isRetry = false, asking = false)
          }
        }

        override def sendAsking(input: NonEmptyList[Value.RBulkString]): F[Value] = {
          mutex.permit.use { _ =>
            sendLocked(input, state, connect, autoReconnect, isRetry = false, asking = true)
          }
        }
      }
      _ <- Resource.onFinalize(
        state.get.flatMap {
          case Some(cs) => cs.release.handleErrorWith(_ => Async[F].unit)
          case None     => Async[F].unit
        }
      )
    } yield conn
  }

  private def sendLocked[F[_]: Async](
      input: NonEmptyList[Value.RBulkString],
      state: Ref[F, Option[ConnState[F]]],
      connect: Resource[F, Socket[F]],
      autoReconnect: Boolean,
      isRetry: Boolean,
      asking: Boolean
  ): F[Value] = {
    for {
      cs <- getOrConnect(state, connect)
      result <- writeAndRead(state, cs, input, asking).attempt
      value <- result match {
        case Right(v) => Async[F].pure(v)
        case Left(e) =>
          for {
            _ <- cs.release.handleErrorWith(_ => Async[F].unit)
            _ <- state.set(None)
            r <- if (autoReconnect && !isRetry) {
              sendLocked(input, state, connect, autoReconnect, isRetry = true, asking)
            } else {
              Async[F].raiseError(e)
            }
          } yield r
      }
    } yield value
  }

  private def getOrConnect[F[_]: Async](
      state: Ref[F, Option[ConnState[F]]],
      connect: Resource[F, Socket[F]]
  ): F[ConnState[F]] = {
    state.get.flatMap {
      case Some(cs) => Async[F].pure(cs)
      case None =>
        connect.allocated.flatMap { case (socket, release) =>
          val decoder = socket.reads.through(
            StreamDecoder.many(parser.Value.combined).toPipeByte
          )
          val cs = ConnState(socket, release, decoder)
          state.set(Some(cs)).as(cs)
        }
    }
  }

  private def writeAndRead[F[_]: Async](
      state: Ref[F, Option[ConnState[F]]],
      cs: ConnState[F],
      input: NonEmptyList[Value.RBulkString],
      asking: Boolean
  ): F[Value] = {
    for {
      cmdBytes <- Async[F].fromOption(
        Value.combined.encode(Value.RArray(input.toList)).toOption,
        new IllegalArgumentException("Could not encode command")
      )
      bytes <- if (asking) {
        Async[F].fromOption(
          Value.combined.encode(Value.RArray(List(Value.RBulkString("ASKING".getBytes("US-ASCII"))))).toOption,
          new IllegalArgumentException("Could not encode ASKING")
        ).map(askingBytes => askingBytes.toByteArray ++ cmdBytes.toByteArray)
      } else {
        Async[F].pure(cmdBytes.toByteArray)
      }
      _ <- cs.socket.write(Chunk.array(bytes))
      // For asking: read and discard the ASKING +OK, then read the actual response.
      // For normal: read one response.
      // Pull decoded value(s) and save the remaining stream back to the
      // state so the next send continues from the correct position.
      result <- {
        val pulls = if (asking) {
          cs.decoder.pull.uncons1.flatMap {
            case Some((_, afterAsking)) =>
              afterAsking.pull.uncons1.flatMap {
                case Some((value, remaining)) => Pull.output1((value, remaining))
                case None => Pull.raiseError(new ConnectionClosedException())
              }
            case None => Pull.raiseError(new ConnectionClosedException())
          }
        } else {
          cs.decoder.pull.uncons1.flatMap {
            case Some((value, remaining)) => Pull.output1((value, remaining))
            case None => Pull.raiseError(new ConnectionClosedException())
          }
        }
        pulls.stream.compile.lastOrError
      }
      (value, remaining) = result
      _ <- state.set(Some(cs.copy(decoder = remaining)))
    } yield value
  }
}
