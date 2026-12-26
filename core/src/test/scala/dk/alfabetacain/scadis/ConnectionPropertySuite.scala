package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Deferred
import cats.effect.kernel.Fiber
import cats.effect.kernel.Outcome
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Queue
import cats.effect.std.Semaphore
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.codec.Codec
import dk.alfabetacain.scadis.parser.Value
import fs2.Chunk
import fs2.Pipe
import fs2.Stream
import fs2.concurrent.Channel
import fs2.io.net.Network
import fs2.io.net.Socket
import fs2.io.net.SocketOption
import munit.CatsEffectSuite
import munit.ScalaCheckEffectSuite
import org.scalacheck.Gen
import org.scalacheck.Test
import org.scalacheck.effect.PropF
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scodec.bits.BitVector

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.duration.*

/**
 * A fully test-controlled [[Socket]] for deterministic race-condition tests.
 *
 * Coordination without sleeps:
 *   - Bytes written by the client are captured in `written`. `readWritten` blocks
 *     until a command appears, which doubles as a deterministic barrier:
 *     "this command is now in flight on the wire".
 *   - Responses are pushed by the test with `pushResponse`. Closing `incoming`
 *     simulates a server disconnect: buffered responses are delivered first, then
 *     EOF — exactly like a real TCP FIN (fs2 `Channel.stream` drains before ending).
 *   - `gated()` sockets block every write until the test releases a permit, so the
 *     test can step the implementation's writer fiber one command at a time.
 *
 * Only `reads`/`writes`/`write` are implemented for real: those are the only
 * members the three Connection implementations use. `read`/`readN` are
 * unsupported on purpose — fs2 `Channel.stream` must not have concurrent
 * consumers, and supporting both `reads` and `read` would violate that.
 */
final class FakeSocket(
    val written: Queue[IO, Chunk[Byte]],
    val incoming: Channel[IO, Chunk[Byte]],
    val writeError: Ref[IO, Option[Throwable]],
    val writePermits: Semaphore[IO]
) extends Socket[IO] {

  override def reads: Stream[IO, Byte] = incoming.stream.flatMap(c => Stream.chunk(c))

  override def write(bytes: Chunk[Byte]): IO[Unit] =
    writeError.get.flatMap {
      case Some(err) => IO.raiseError(err)
      case None      => writePermits.acquire *> written.offer(bytes)
    }

  override def writes: Pipe[IO, Byte, Nothing] = _.chunks.evalMap(write).drain

  override def read(maxBytes: Int): IO[Option[Chunk[Byte]]] =
    IO.raiseError(new UnsupportedOperationException("FakeSocket.read: use reads"))

  override def readN(numBytes: Int): IO[Chunk[Byte]] =
    IO.raiseError(new UnsupportedOperationException("FakeSocket.readN: use reads"))

  override def endOfInput: IO[Unit]  = IO.unit
  override def endOfOutput: IO[Unit] = IO.unit

  @deprecated("No replacement; sockets are open until they are finalized", "3.13.0")
  override def isOpen: IO[Boolean] = IO.pure(true)

  @deprecated("Use address instead", "3.13.0")
  override def localAddress: IO[SocketAddress[IpAddress]] = IO.pure(FakeSocket.dummyIpAddress)

  @deprecated("Use peerAddress instead", "3.13.0")
  override def remoteAddress: IO[SocketAddress[IpAddress]] = IO.pure(FakeSocket.dummyIpAddress)

  override def peerAddress: GenSocketAddress = FakeSocket.dummyGenAddress
  override def address: GenSocketAddress     = FakeSocket.dummyGenAddress

  override def supportedOptions: IO[Set[SocketOption.Key[?]]] = IO.pure(Set.empty)
  override def getOption[A](key: SocketOption.Key[A]): IO[Option[A]] = IO.pure(None)
  override def setOption[A](key: SocketOption.Key[A], value: A): IO[Unit] = IO.unit
}

object FakeSocket {

  private val dummyIpAddress: SocketAddress[IpAddress] = SocketAddress(ip"127.0.0.1", port"6379")
  private val dummyGenAddress: GenSocketAddress        = SocketAddress(host"localhost", port"6379")

  private def make(writePermits: Long): IO[FakeSocket] =
    for {
      written    <- Queue.unbounded[IO, Chunk[Byte]]
      incoming   <- Channel.unbounded[IO, Chunk[Byte]]
      writeError <- Ref.of[IO, Option[Throwable]](None)
      permits    <- Semaphore[IO](writePermits)
    } yield new FakeSocket(written, incoming, writeError, permits)

  /** A socket whose writes never block. */
  def make(): IO[FakeSocket] = make(Long.MaxValue)

  /** A socket whose writes block until the test calls [[allowWrite]]. */
  def gated(): IO[FakeSocket] = make(0L)

  /** Let exactly one blocked write through (gated sockets only). */
  def allowWrite(fake: FakeSocket): IO[Unit] = fake.writePermits.release

  /** Take the next command the client wrote and decode it.
    * Blocks until one appears — the deterministic "command is in flight" barrier. */
  def readWritten(fake: FakeSocket, hint: String = ""): IO[Value] =
    fake.written.take
      .timeoutTo(
        10.seconds,
        IO.raiseError(new AssertionError(s"timed out waiting for the client to write a command. $hint"))
      )
      .flatMap { chunk =>
        IO.fromTry(Value.combined.decode(BitVector(chunk.toArray)).toTry).flatMap { result =>
          if (result.remainder.isEmpty) IO.pure(result.value)
          else IO.raiseError(new AssertionError(s"trailing bytes after decoded command: ${result.remainder}"))
        }
      }

  /** Push a response value to the client, RESP-encoded. */
  def pushResponse(fake: FakeSocket, value: Value): IO[Unit] =
    IO.fromTry(Value.combined.encode(value).toTry).flatMap { bits =>
      fake.incoming.send(Chunk.array(bits.toByteArray)).flatMap {
        case Right(()) => IO.unit
        case Left(_)   => IO.raiseError(new AssertionError("incoming channel already closed"))
      }
    }

  /** Simulate a server disconnect: buffered responses are delivered, then EOF. */
  def disconnect(fake: FakeSocket): IO[Unit] =
    fake.incoming.close.map(_ => ())

  /** Make every subsequent write fail, like a dead socket. */
  def failWritesWith(fake: FakeSocket, err: Throwable): IO[Unit] =
    fake.writeError.set(Some(err))
}

/**
 * Property-based and stress tests for all Connection implementations.
 *
 * Test strategy:
 *   - Real-Redis ScalaCheck properties verify end-to-end correctness
 *     (roundtrips, response routing, cross-implementation agreement).
 *   - Stress tests verify liveness under concurrency (no lost Deferreds,
 *     no deadlocks) with per-send timeouts as hang detectors.
 *   - FakeSocket tests verify race-condition behavior deterministically:
 *     the test observes commands on the wire and pushes responses itself,
 *     so no timing-dependent sleeps are needed anywhere.
 *
 * Determinism notes:
 *   - Every generated key is namespaced with a per-instance UUID, so property
 *     instances never interfere with each other.
 *   - Generated keys within an instance are distinct by construction, so
 *     concurrent SETs have a deterministic final state.
 *   - Race tests assert invariants that hold for every possible schedule
 *     (e.g. "every sender terminates with its own value or
 *     ConnectionClosedException"), never a specific interleaving.
 */
class ConnectionPropertySuite extends CatsEffectSuite with ScalaCheckEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisContainer.make())

  override def munitFixtures = List(redisFixture)

  override def munitIOTimeout: Duration = 120.seconds

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  // Redis-backed properties do real network round-trips; 50 instances per
  // property gives good coverage while keeping the suite fast.
  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(50)

  private enum Impl {
    case Simple, Default
  }

  private def redisConnect(redis: RedisContainer): Resource[IO, Socket[IO]] = {
    val address = SocketAddress(
      host"localhost",
      Port.fromString(redis.getRedisPort().toString).get
    )
    Network[IO].connect(address)
  }

  private def makeConnection(
      connect: Resource[IO, Socket[IO]],
      impl: Impl,
      autoReconnect: Boolean = false,
      maxPending: Int = 10
  ): Resource[IO, Connection[IO]] = impl match {
    case Impl.Simple  => ConnectionSimple.make[IO](connect, autoReconnect)
    case Impl.Default => Connection.make[IO](connect, autoReconnect, maxPending)
  }

  private def makeClient(redis: RedisContainer, impl: Impl): Resource[IO, RedisClientImpl[IO, String, String]] =
    makeConnection(redisConnect(redis), impl).map { conn =>
      new RedisClientImpl[IO, String, String](new SingleNodeRouter(conn), Codec.utf8Codec, Codec.utf8Codec)
    }

  private def fixedSocket(fake: FakeSocket): Resource[IO, Socket[IO]] =
    Resource.eval(IO.pure(fake: Socket[IO]))

  // --- commands and codecs -------------------------------------------------

  private def bulk(s: String): Value.RBulkString =
    Value.RBulkString(s.getBytes(StandardCharsets.US_ASCII))

  private def echoCmd(payload: String): NonEmptyList[Value.RBulkString] =
    NonEmptyList.of(Util.toBS("ECHO"), Util.toBS(payload))

  private val pingCmd: NonEmptyList[Value.RBulkString] = NonEmptyList.of(Util.toBS("PING"))

  /** Extract the payload of an ECHO command observed on the wire. */
  private def expectEchoCmd(value: Value): IO[String] = value match {
    case Value.RArray(List(Value.RBulkString(cmd), Value.RBulkString(payload)))
        if new String(cmd, StandardCharsets.US_ASCII) == "ECHO" =>
      IO.pure(new String(payload, StandardCharsets.US_ASCII))
    case other =>
      IO.raiseError(new AssertionError(s"expected an ECHO command on the wire, got: $other"))
  }

  private type Sender = (String, Fiber[IO, Throwable, Either[Throwable, Value]])

  private def startSend(conn: Connection[IO], payload: String): IO[Sender] =
    conn.send(echoCmd(payload)).attempt.start.map(f => (payload, f))

  /** Await every sender; a sender that never completes fails the test with a
    * clear "stranded" message instead of hanging until the munit timeout. */
  private def awaitSenders(impl: Impl, senders: List[Sender], context: String): IO[List[(String, Either[Throwable, Value])]] =
    senders.traverse { case (label, fiber) =>
      fiber.joinWithNever
        .timeoutTo(
          10.seconds,
          IO.raiseError(new AssertionError(s"[$impl] $context: sender '$label' never completed (stranded Deferred or deadlock)"))
        )
        .map(r => (label, r))
    }

  // --- generators ------------------------------------------------------------

  private val genAlphaNum: Gen[String] = Gen.alphaNumStr

  /** Random values; keys are derived per instance (distinct by construction). */
  private val genValues: Gen[List[String]] =
    Gen.choose(1, 8).flatMap(n => Gen.listOfN(n, genAlphaNum))

  /** Distinct payloads by construction (index suffix), so a response routed to
    * the wrong sender is always detectable. */
  private val genPayloads: Gen[List[String]] =
    Gen.choose(2, 12).flatMap(n => Gen.listOfN(n, genAlphaNum))
      .map(_.zipWithIndex.map { case (s, i) => s"$s-$i" })

  private enum Op {
    case OpSet(key: String, value: String)
    case OpGet(key: String)
    case OpPing
    case OpEcho(payload: String)
    case OpDel(key: String)
  }

  private enum OpResult {
    case SetR(ok: Boolean)
    case GetR(value: Option[String])
    case PingR(value: String)
    case EchoR(value: String)
    case DelR(count: Long)
  }

  // Small key pool so generated sequences contain meaningful interactions
  // (a Get may hit a key written by an earlier Set in the same sequence).
  private val genKey: Gen[String] = Gen.oneOf("aa", "bb", "cc")

  private val genOp: Gen[Op] = Gen.frequency(
    3 -> genKey.flatMap(k => genAlphaNum.map(v => Op.OpSet(k, v))),
    3 -> genKey.map(Op.OpGet(_)),
    1 -> Gen.const(Op.OpPing),
    2 -> genAlphaNum.map(Op.OpEcho(_)),
    1 -> genKey.map(Op.OpDel(_))
  )

  private val genOps: Gen[List[Op]] =
    Gen.choose(1, 10).flatMap(n => Gen.listOfN(n, genOp))

  /** Interpret an operation sequence sequentially against one client.
    * `prefix` namespaces the keys so implementations can share one Redis. */
  private def interpret(client: RedisClientImpl[IO, String, String], prefix: String, op: Op): IO[OpResult] = op match {
    case Op.OpSet(k, v) => client.set(prefix + k, v).map(OpResult.SetR(_))
    case Op.OpGet(k)    => client.get(prefix + k).map(OpResult.GetR(_))
    case Op.OpPing      => client.ping().map(OpResult.PingR(_))
    case Op.OpEcho(p) =>
      client.raw(NonEmptyList.of(Util.toBS("ECHO"), Util.toBS(p))).flatMap {
        case Value.RBulkString(bytes) => IO.pure(OpResult.EchoR(new String(bytes, StandardCharsets.US_ASCII)))
        case other                    => IO.raiseError(new AssertionError(s"unexpected ECHO response: $other"))
      }
    case Op.OpDel(k) =>
      client.raw(NonEmptyList.of(Util.toBS("DEL"), Util.toBS(prefix + k))).flatMap {
        case Value.RLong(n) => IO.pure(OpResult.DelR(n))
        case other          => IO.raiseError(new AssertionError(s"unexpected DEL response: $other"))
      }
  }

  // === Properties: concurrent set/get roundtrip (all implementations) =========

  Impl.values.foreach { impl =>
    test(s"property: concurrent set/get roundtrip returns all values [$impl]") {
      val redis = redisFixture()
      PropF.forAllF(genValues) { values =>
        makeClient(redis, impl).use { client =>
          val runId = UUID.randomUUID().toString()
          // Distinct keys by construction => concurrent SETs have a
          // deterministic final state regardless of scheduling.
          val pairs = values.zipWithIndex.map { case (v, i) => (s"p1-$runId-$i", v) }
          for {
            sets <- pairs.parTraverse { case (k, v) => client.set(k, v) }
            gets <- pairs.parTraverse { case (k, _) => client.get(k) }
            _ <- IO {
              assert(sets.forall(identity), s"[$impl] some SETs failed: $sets")
              assertEquals(gets, pairs.map { case (_, v) => Some(v) }, s"[$impl] roundtrip mismatch")
            }
          } yield ()
        }
      }
    }
  }

  // === Properties: concurrent responses routed to the correct sender ==========

  Impl.values.foreach { impl =>
    test(s"property: concurrent echo responses are routed to the correct sender [$impl]") {
      val redis = redisFixture()
      PropF.forAllF(genPayloads) { payloads =>
        makeConnection(redisConnect(redis), impl).use { conn =>
          for {
            results <- payloads.parTraverse { p =>
              conn.send(echoCmd(p)).timeoutTo(
                15.seconds,
                IO.raiseError(new AssertionError(s"[$impl] ECHO '$p' never completed (lost Deferred)"))
              )
            }
            _ <- IO(assertEquals(
              results,
              payloads.map(p => bulk(p): Value),
              s"[$impl] responses were routed to the wrong senders"
            ))
          } yield ()
        }
      }
    }
  }

  // === Property: all implementations agree on the same operation sequence =====

  test("property: all implementations produce identical results for the same operation sequence") {
    val redis = redisFixture()
    PropF.forAllF(genOps) { ops =>
      val runId = UUID.randomUUID().toString()
      Impl.values.toList.traverse { impl =>
        makeClient(redis, impl).use { client =>
          ops.traverse(op => interpret(client, s"p3-$runId-$impl-", op))
        }
      }.map { results =>
        val expected = results.head
        results.zip(Impl.values.toList).foreach { case (r, impl) =>
          assertEquals(r, expected, s"$impl diverged from ${Impl.values.head} for ops: $ops")
        }
      }
    }
  }

  // === Stress: many concurrent fibers on one shared connection ================

  Impl.values.foreach { impl =>
    test(s"stress: 8 concurrent fibers x 20 ops each on a shared connection [$impl]") {
      val redis = redisFixture()
      makeClient(redis, impl).use { client =>
        val runId      = UUID.randomUUID().toString()
        val fiberCount = 8
        val opsPerFiber = 20
        // Each fiber only touches its own keys, so every assertion holds for
        // every possible scheduling.
        val fiberWork = (0 until fiberCount).toList.map { f =>
          (0 until opsPerFiber).toList.traverse_ { i =>
            val key   = s"s1-$runId-$f-$i"
            val value = s"v-$f-$i"
            for {
              ok   <- client.set(key, value)
              got  <- client.get(key)
              pong <- client.ping()
              _ <- IO {
                assert(ok, s"[$impl] SET failed for $key")
                assertEquals(got, Some(value), s"[$impl] GET mismatch for $key")
                assertEquals(pong, "PONG", s"[$impl] PING mismatch")
              }
            } yield ()
          }
        }
        fiberWork.parSequence.timeoutTo(
          25.seconds,
          IO.raiseError(new AssertionError(s"[$impl] stress workload deadlocked"))
        )
      }
    }
  }

  // === Stress: backpressure — far more concurrent sends than maxPending =======

  Impl.values.foreach { impl =>
    test(s"stress: 25 concurrent sends with maxPending=5 all complete [$impl]") {
      val redis = redisFixture()
      // Ref: semaphore of 5 permits. Original: bounded channel(10) + queue(10),
      // so 25 sends also exceed its total buffering. Simple: 25 fresh TCP
      // connections. All must complete with correctly routed responses.
      makeConnection(redisConnect(redis), impl, maxPending = 5).use { conn =>
        val payloads = (0 until 25).toList.map(i => s"bp-$i")
        for {
          results <- payloads.parTraverse { p =>
            conn.send(echoCmd(p)).timeoutTo(
              20.seconds,
              IO.raiseError(new AssertionError(s"[$impl] backpressured send '$p' never completed"))
            )
          }
          _ <- IO(assertEquals(
            results,
            payloads.map(p => bulk(p): Value),
            s"[$impl] mismatch under backpressure"
          ))
        } yield ()
      }
    }
  }

  // === Stress: connect/disconnect cycles with in-flight sends =================

  Impl.values.foreach { impl =>
    test(s"stress: connect/disconnect cycles with in-flight sends never hang [$impl]") {
      val redis = redisFixture()
      val cycles       = 10
      val sendsPerCycle = 5
      (0 until cycles).toList.traverse_ { cycle =>
        makeConnection(redisConnect(redis), impl).allocated.flatMap { case (conn, release) =>
          val payloads = (0 until sendsPerCycle).toList.map(i => s"s3-$cycle-$i")
          for {
            // Barrier: all senders fire simultaneously with the release.
            gate <- Deferred[IO, Unit]
            senders <- payloads.traverse { p =>
              for {
                result <- Deferred[IO, Either[Throwable, Value]]
                fiber <- (gate.get *> conn.send(echoCmd(p)).attempt
                  .flatMap(r => result.complete(r).void)).start
              } yield (p, fiber, result)
            }
            _ <- gate.complete(())
            _ <- release
            outcomes <- senders.traverse { case (p, _, result) =>
              result.get.timeoutTo(
                10.seconds,
                IO.raiseError(new AssertionError(s"[$impl] cycle $cycle: send '$p' stranded during disconnect"))
              )
            }
            _ <- senders.traverse_ { case (_, fiber, _) => fiber.join.void }
            _ <- IO {
              outcomes.zip(payloads).foreach {
                case (Right(value), p) =>
                  assertEquals(value, bulk(p), s"[$impl] cycle $cycle: wrong value for '$p'")
                case (Left(_), _) =>
                  () // connection closed mid-send: an acceptable outcome
              }
            }
          } yield ()
        }
      }
    }
  }

  // === Error propagation ======================================================

  Impl.values.foreach { impl =>
    test(s"error: unknown command surfaces as RError [$impl]") {
      val redis = redisFixture()
      makeConnection(redisConnect(redis), impl).use { conn =>
        for {
          result <- conn.send(NonEmptyList.of(Util.toBS("UNKNOWNCOMMAND"))).timeoutTo(
            10.seconds,
            IO.raiseError(new AssertionError(s"[$impl] unknown command never completed"))
          )
          _ <- IO(result match {
            case Value.RError(msg) =>
              assert(msg.toLowerCase.contains("unknown"), s"[$impl] unexpected error message: $msg")
            case other =>
              fail(s"[$impl] expected RError, got: $other")
          })
        } yield ()
      }
    }
  }

  Impl.values.foreach { impl =>
    test(s"error: send after connection release fails fast [$impl]") {
      val redis = redisFixture()
      makeConnection(redisConnect(redis), impl).allocated.flatMap { case (conn, release) =>
        for {
          _      <- release
          result <- conn.send(pingCmd).attempt.timeoutTo(
            10.seconds,
            IO.raiseError(new AssertionError(s"[$impl] send after release hung"))
          )
          _ <- IO(impl match {
            case Impl.Simple =>
              // ConnectionSimple's resource is a no-op: every send opens a
              // fresh TCP connection, so sending after "release" still works.
              assert(result.isRight, s"[$impl] expected success (fresh connection per send), got: $result")
            case _ =>
              result match {
                case Left(e) =>
                  assert(
                    e.isInstanceOf[Connection.ConnectionClosedException],
                    s"[$impl] expected ConnectionClosedException, got: $e"
                  )
                case Right(v) =>
                  fail(s"[$impl] expected ConnectionClosedException, got success: $v")
              }
          })
        } yield ()
      }
    }
  }

  Impl.values.foreach { impl =>
    test(s"error: connecting to a dead port fails, never hangs [$impl]") {
      // A port that was just closed: nothing listens on it, so connects are refused.
      val port = {
        val ss = new java.net.ServerSocket(0)
        val p  = ss.getLocalPort()
        ss.close()
        p
      }
      val address = SocketAddress(host"localhost", Port.fromInt(port).get)
      // Default impl: NonEmptyHotswap acquires the initial socket eagerly during
      // Resource acquisition, so the ConnectException surfaces here (this is
      // the fix for the dead error handler bug). Simple impl: lazy connect,
      // acquisition succeeds and the failure surfaces on send.
      makeConnection(Network[IO].connect(address), impl).allocated.attempt.timeoutTo(
        15.seconds,
        IO.raiseError(new AssertionError(s"[$impl] connect to dead port hung"))
      ).flatMap {
        case Left(e: java.net.ConnectException) =>
          // Expected for Default: eager connect fails during acquisition.
          IO(assert(true, s"[$impl] connect failed eagerly as expected"))
        case Left(e) =>
          IO(fail(s"[$impl] expected ConnectException during acquisition, got: $e"))
        case Right((conn, release)) =>
          // Simple impl: acquisition succeeded (lazy), send should fail.
          conn.send(pingCmd).attempt.timeoutTo(
            15.seconds,
            IO.raiseError(new AssertionError(s"[$impl] send on a dead connection hung"))
          ).guarantee(release).flatMap { result =>
            IO {
              assert(result.isLeft, s"[$impl] expected send failure, got: $result")
            }
          }
      }
    }
  }

  // === Race: server disconnect with in-flight sends (FakeSocket) ==============
  //
  // ConnectionSimple is excluded from the FakeSocket tests: it opens a fresh
  // socket per send, so concurrent sends would need one fake socket each and
  // there is no shared in-flight state to race on. It is covered by the
  // real-Redis tests above.

  List(Impl.Default).foreach { impl =>
    test(s"race: server disconnect with in-flight sends terminates every sender [$impl]") {
      val payloads = List("A", "B", "C", "D", "E")
      for {
        fake <- FakeSocket.make()
        _ <- makeConnection(fixedSocket(fake), impl).use { conn =>
          for {
            senders <- payloads.traverse(p => startSend(conn, p))
            // Deterministic barrier: wait until every command is on the wire.
            // All senders are now parked on their Deferreds, mid-flight.
            cmds    <- payloads.traverse(_ => FakeSocket.readWritten(fake))
            written <- cmds.traverse(expectEchoCmd)
            _ <- IO(assertEquals(written.sorted, payloads.sorted, s"[$impl] unexpected commands on the wire"))
            _ <- FakeSocket.disconnect(fake)
            outcomes <- awaitSenders(impl, senders, "disconnect with in-flight sends")
            _ <- IO(outcomes.foreach { case (p, r) =>
              r match {
                case Left(e) =>
                  assert(
                    e.isInstanceOf[Connection.ConnectionClosedException],
                    s"[$impl] sender '$p' got unexpected error after disconnect: $e"
                  )
                case Right(v) =>
                  fail(s"[$impl] sender '$p' unexpectedly succeeded with $v (no responses were sent)")
              }
            })
          } yield ()
        }
      } yield ()
    }
  }

  // === Race: reconnect re-sends in-flight commands in order (FakeSocket) ======

  List(Impl.Default).foreach { impl =>
    test(s"race: reconnect re-sends in-flight commands in order [$impl]") {
      val payloads = List("A", "B", "C")
      for {
        gen1 <- FakeSocket.make()
        gen2 <- FakeSocket.make()
        sockets <- Queue.unbounded[IO, FakeSocket]
        _ <- sockets.offer(gen1)
        _ <- sockets.offer(gen2)
        connect = Resource.eval(sockets.take.map(s => s: Socket[IO]))
        _ <- makeConnection(connect, impl, autoReconnect = true).use { conn =>
          for {
            senders <- payloads.traverse(p => startSend(conn, p))
            cmds1   <- payloads.traverse(_ => FakeSocket.readWritten(gen1))
            written1 <- cmds1.traverse(expectEchoCmd)
            _ <- IO(assertEquals(written1.sorted, payloads.sorted, s"[$impl] unexpected commands on gen1"))
            _ <- FakeSocket.disconnect(gen1)
            // The implementation must notice the EOF, reconnect (taking gen2
            // from the queue) and re-write the in-flight commands.
            cmds2 <- payloads.traverse(_ =>
              FakeSocket.readWritten(gen2, s"[$impl] in-flight commands were not re-sent after reconnect"))
            written2 <- cmds2.traverse(expectEchoCmd)
            _ <- IO(assertEquals(written2, written1, s"[$impl] re-sent commands differ or changed order"))
            // Answer in wire order; each sender must get its own payload back.
            _ <- written2.traverse(p => FakeSocket.pushResponse(gen2, bulk(p)))
            outcomes <- awaitSenders(impl, senders, "reconnect")
            _ <- IO(outcomes.foreach { case (p, r) =>
              assertEquals(r, Right(bulk(p)): Either[Throwable, Value], s"[$impl] sender '$p' got wrong response after reconnect")
            })
          } yield ()
        }
      } yield ()
    }
  }

  // === Race: cancellation must not corrupt routing of surviving senders =======

  List(Impl.Default).foreach { impl =>
    test(s"race: cancelling in-flight senders does not corrupt routing of survivors [$impl]") {
      val payloads = List("A", "B", "C", "D", "E")
      for {
        fake <- FakeSocket.make()
        _ <- makeConnection(fixedSocket(fake), impl).use { conn =>
          for {
            senders <- payloads.traverse(p => startSend(conn, p))
            cmds    <- payloads.traverse(_ => FakeSocket.readWritten(fake))
            written <- cmds.traverse(expectEchoCmd)
            _ <- IO(assertEquals(written.sorted, payloads.sorted, s"[$impl] unexpected commands on the wire"))
            // Cancel two senders while their requests are in flight.
            _ <- senders(2)._2.cancel
            _ <- senders(3)._2.cancel
            // Answer every command in wire order. The cancelled senders' items
            // are still in the pipeline; survivors must still get their own
            // responses (cancellation must not shift response routing).
            _ <- written.traverse(p => FakeSocket.pushResponse(fake, bulk(p)))
            survivors <- List(0, 1, 4).traverse { i =>
              senders(i)._2.joinWithNever.timeoutTo(
                10.seconds,
                IO.raiseError(new AssertionError(s"[$impl] survivor '${payloads(i)}' stranded"))
              )
            }
            cancelled <- List(2, 3).traverse(i => senders(i)._2.join)
            _ <- IO {
              survivors.zip(List(0, 1, 4)).foreach { case (r, i) =>
                assertEquals(
                  r,
                  Right(bulk(payloads(i))): Either[Throwable, Value],
                  s"[$impl] survivor '${payloads(i)}' got a wrong response (routing corrupted by cancellation)"
                )
              }
              cancelled.foreach {
                case Outcome.Canceled() => ()
                case other              => fail(s"[$impl] expected a cancelled outcome, got: $other")
              }
            }
          } yield ()
        }
      } yield ()
    }
  }

  // === Race: cancelled senders must not wedge the connection ==================
  //
  // A cancelled sender must not permanently consume connection resources.
  // After the cancelled commands are answered, a new send must still complete.
  // Fixed: send() now uses Semaphore.permit.use which auto-releases the permit
  // on all exit paths (cancellation, success, error).

  private def cancelledSendersDoNotWedge(impl: Impl): IO[Unit] = {
    val payloads = List("A", "B", "C")
    for {
      fake <- FakeSocket.make()
      _ <- makeConnection(fixedSocket(fake), impl, maxPending = 3).use { conn =>
        for {
          senders <- payloads.traverse(p => startSend(conn, p))
          cmds    <- payloads.traverse(_ => FakeSocket.readWritten(fake))
          written <- cmds.traverse(expectEchoCmd)
          _ <- IO(assertEquals(written.sorted, payloads.sorted, s"[$impl] unexpected commands on the wire"))
          // All permits/buffer slots are now held by senders parked on their
          // Deferreds. Cancel every one of them mid-flight.
          _ <- senders.traverse_ { case (_, fiber) => fiber.cancel }
          // The cancelled commands still get answered, draining the pipeline.
          _ <- written.traverse(p => FakeSocket.pushResponse(fake, bulk(p)))
          // A new send must still be accepted and complete. If cancellation
          // leaked backpressure permits (Ref) this blocks forever.
          probe <- startSend(conn, "probe")
          probeCmd <- FakeSocket.readWritten(
            fake,
            s"[$impl] connection wedged after cancelling 3 in-flight sends"
          )
          probePayload <- expectEchoCmd(probeCmd)
          _ <- IO(assertEquals(probePayload, "probe", s"[$impl] unexpected probe command"))
          _ <- FakeSocket.pushResponse(fake, bulk("probe"))
          probeResult <- probe._2.joinWithNever.timeoutTo(
            10.seconds,
            IO.raiseError(new AssertionError(s"[$impl] probe send stranded"))
          )
          _ <- IO(assertEquals(
            probeResult,
            Right(bulk("probe")): Either[Throwable, Value],
            s"[$impl] probe got wrong response"
          ))
        } yield ()
      }
    } yield ()
  }

  test("race: cancelled senders do not wedge the connection") {
    cancelledSendersDoNotWedge(Impl.Default)
  }

  // === Race: socket write failure fails all pending senders ===================

  List(Impl.Default).foreach { impl =>
    test(s"race: socket write failure fails all pending senders, never hangs [$impl]") {
      val payloads = List("A", "B", "C")
      for {
        fake <- FakeSocket.make()
        _ <- makeConnection(fixedSocket(fake), impl).use { conn =>
          for {
            senders <- payloads.traverse(p => startSend(conn, p))
            cmds    <- payloads.traverse(_ => FakeSocket.readWritten(fake))
            _       <- cmds.traverse(expectEchoCmd)
            _ <- FakeSocket.failWritesWith(fake, new java.net.SocketException("simulated write failure"))
            // One more send hits the broken write path and kills the writer.
            extra <- startSend(conn, "X")
            outcomes <- awaitSenders(impl, senders :+ extra, "write failure")
            _ <- IO(outcomes.foreach { case (p, r) =>
              r match {
                case Left(e) =>
                  assert(
                    e.isInstanceOf[Connection.ConnectionClosedException],
                    s"[$impl] sender '$p' got unexpected error after write failure: $e"
                  )
                case Right(v) =>
                  fail(s"[$impl] sender '$p' unexpectedly succeeded with $v")
              }
            })
          } yield ()
        }
      } yield ()
    }
  }

  // === Race: disconnect with a completely full pipeline =======================
  //
  // The gated socket lets the test step the writer exactly 10 times.
  // After 10 writes the pipeline is full and the writer holds one more item.
  // Disconnecting now must still terminate every sender — no item may be
  // stranded outside the implementation's structures. Connection moves items
  // between `unsent` and `sent` inside one atomic, uncancelable Ref.modify,
  // so cancellation can never strand an item between structures.

  private def disconnectWithFullPipeline(impl: Impl): IO[Unit] = {
    val sendCount = 21
    for {
      fake <- FakeSocket.gated()
      _ <- makeConnection(fixedSocket(fake), impl, maxPending = sendCount).use { conn =>
        for {
          senders <- (0 until sendCount).toList.traverse { i =>
            startSend(conn, s"full-$i")
          }
          // Step the writer exactly 10 times: 10 commands on the wire, the
          // pipeline full, and the writer holding one more item.
          _ <- (0 until 10).toList.traverse_ { _ =>
            FakeSocket.allowWrite(fake) *> FakeSocket.readWritten(fake).void
          }
          _ <- FakeSocket.allowWrite(fake) // no-op for a blocked writer
          _ <- FakeSocket.disconnect(fake)
          outcomes <- awaitSenders(impl, senders, "disconnect with a full pipeline")
          _ <- IO(outcomes.foreach { case (p, r) =>
            assert(r.isLeft, s"[$impl] sender '$p' unexpectedly succeeded: $r")
          })
        } yield ()
      }
    } yield ()
  }

  test("race: disconnect with a full pipeline never strands a sender") {
    disconnectWithFullPipeline(Impl.Default)
  }
}
