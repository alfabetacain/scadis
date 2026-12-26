package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Resource
import cats.syntax.all.*
import dk.alfabetacain.scadis.parser.Value
import fs2.Chunk
import fs2.interop.scodec.StreamDecoder
import fs2.io.net.Socket

/**
 * Trivially correct reference implementation of Connection.
 *
 * Opens a fresh TCP connection for every send(), writes the command,
 * reads exactly one response, and closes. No pipelining, no shared state,
 * no background fibers, no reconnect logic.
 *
 * Serves as a baseline for comparison testing: if this version works but
 * Connection doesn't, the bug is in its concurrency
 * machinery, not in the protocol handling.
 *
 * Tradeoff: TCP handshake overhead per command. Not for production use.
 */
object ConnectionSimple {

  def make[F[_]: Async](
      connect: Resource[F, Socket[F]],
      @annotation.nowarn("msg=unused") autoReconnect: Boolean = false
  ): Resource[F, Connection[F]] = {
    Resource.pure {
      new Connection[F] {
        override def send(input: NonEmptyList[Value.RBulkString]): F[Value] = {
          connect.use { socket =>
            for {
              bytes <- Async[F].fromOption(
                Value.combined.encode(Value.RArray(input.toList)).toOption,
                new IllegalArgumentException("Could not encode command")
              )
              _ <- socket.write(Chunk.array(bytes.toByteArray))
              response <- socket.reads
                .through(StreamDecoder.many(parser.Value.combined).toPipeByte)
                .head
                .compile
                .lastOrError
            } yield response
          }
        }

        override def sendAsking(input: NonEmptyList[Value.RBulkString]): F[Value] = {
          connect.use { socket =>
            for {
              askingBytes <- Async[F].fromOption(
                Value.combined.encode(Value.RArray(List(Value.RBulkString("ASKING".getBytes("US-ASCII"))))).toOption,
                new IllegalArgumentException("Could not encode ASKING")
              )
              cmdBytes <- Async[F].fromOption(
                Value.combined.encode(Value.RArray(input.toList)).toOption,
                new IllegalArgumentException("Could not encode command")
              )
              // ASKING + command in one write — fresh socket, no interleaving possible
              _ <- socket.write(Chunk.array(askingBytes.toByteArray ++ cmdBytes.toByteArray))
              responses <- socket.reads
                .through(StreamDecoder.many(parser.Value.combined).toPipeByte)
                .take(2)  // ASKING's +OK, then the actual response
                .compile
                .toList
              response <- responses match {
                case _ :: actual :: Nil => Async[F].pure(actual)
                case other => Async[F].raiseError(
                  new IllegalStateException(s"Expected 2 responses for sendAsking, got ${other.size}")
                )
              }
            } yield response
          }
        }
      }
    }
  }
}
