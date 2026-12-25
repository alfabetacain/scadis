package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.Outcome
import cats.effect.kernel.Deferred
import cats.effect.kernel.Fiber
import cats.effect.kernel.Resource
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.Connection.ConnectionClosedException
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import fs2.io.net.Socket
import munit.CatsEffectSuite
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.duration.*

/**
 * Tests that try to BREAK [[Connection]] — race conditions, deadlocks, value loss.
 *
 * Determinism strategy:
 *   - All interleavings are forced with explicit barriers: `readWritten` blocks
 *     until a command is on the wire ("this send now holds a permit and is parked
 *     on its Deferred"), `FakeSocket.pushResponse` delivers responses only when
 *     the test decides, and fiber cancels are explicit. The missed-wakeup tests
 *     run on a cats-effect-testkit `TestControl` runtime where fiber runs are
 *     atomic and the cancel is issued from inside the granting fiber's own run.
 *   - The only timing-dependent element is the *deadlock detector*: proving that a
 *     send never progresses is a liveness property, which cannot be witnessed
 *     positively — so a generous timeout (5s) bounds the observation window. All
 *     synchronization leading up to it is latch-based; a correct implementation
 *     completes in microseconds, so the margin cannot flake.
 *
 * Tests named `BUG: ...` demonstrate real bugs and are expected to FAIL on the
 * current implementation. Tests named `property: ...` verify correctness
 * properties that were checked during analysis and are expected to PASS.
 */
class ConnectionBreakSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisContainer.make())

  override def munitFixtures = List(redisFixture)

  override def munitIOTimeout: Duration = 60.seconds

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  // --- helpers ---------------------------------------------------------------

  private def bulk(s: String): Value.RBulkString =
    Value.RBulkString(s.getBytes(StandardCharsets.US_ASCII))

  private def echoCmd(payload: String): NonEmptyList[Value.RBulkString] =
    NonEmptyList.of(Util.toBS("ECHO"), Util.toBS(payload))

  private val pingCmd: NonEmptyList[Value.RBulkString] = NonEmptyList.of(Util.toBS("PING"))

  private def fixedSocket(fake: FakeSocket): Resource[IO, Socket[IO]] =
    Resource.eval(IO.pure(fake: Socket[IO]))

  private def redisConnect(redis: RedisContainer): Resource[IO, Socket[IO]] = {
    val address = SocketAddress(host"localhost", Port.fromString(redis.getRedisPort().toString).get)
    Network[IO].connect(address)
  }

  /** Take the next written command and decode it, with a configurable deadlock-detector timeout. */
  private def readWritten(fake: FakeSocket, hint: String, timeout: FiniteDuration = 5.seconds): IO[Value] =
    fake.written.take
      .timeoutTo(timeout, IO.raiseError(new AssertionError(s"DEADLOCK: $hint")))
      .flatMap { chunk =>
        IO.fromTry(Value.combined.decode(scodec.bits.BitVector(chunk.toArray)).toTry).flatMap { result =>
          if (result.remainder.isEmpty) IO.pure(result.value)
          else IO.raiseError(new AssertionError(s"trailing bytes after decoded command: ${result.remainder}"))
        }
      }

  private def expectEchoPayload(value: Value): IO[String] = value match {
    case Value.RArray(List(Value.RBulkString(cmd), Value.RBulkString(payload)))
        if new String(cmd, StandardCharsets.US_ASCII) == "ECHO" =>
      IO.pure(new String(payload, StandardCharsets.US_ASCII))
    case other =>
      IO.raiseError(new AssertionError(s"expected an ECHO command on the wire, got: $other"))
  }

  // ===========================================================================
  // BUG 1: backpressure permit leak on cancellation -> permanent deadlock
  // ===========================================================================
  //
  // send() acquires a Semaphore permit inside `uncancelable { poll => poll(acquire) ... }`
  // but releases it only AFTER `onComplete.get` returns:
  //
  //   accepted <- uncancelable { poll => poll(backpressure.acquire); state.modify(append) }
  //   result   <- if (accepted) signalChange *> onComplete.get *> backpressure.release ...
  //
  // There is no guarantee/onCancel around the wait. Cancelling a send that is parked
  // on its Deferred therefore leaks the permit permanently: the item stays in `State`
  // as a ghost, but no code path ever releases its permit. After `maxPending`
  // cancellations every further send blocks on `Semaphore.acquire` forever — the
  // connection is wedged by client-side cancellations (timeouts, lost interest,
  // shutdown races). This test fails deterministically because of it.
  //
  // The test is fair to both plausible fixes: permits released at cancellation time,
  // or permits tied to the item's lifetime and released by the reader when the ghost
  // item is popped (responses for the cancelled commands are pushed before probing).

  test("BUG: cancelling in-flight sends leaks backpressure permits — connection wedges permanently") {
    for {
      fake <- FakeSocket.make()
      _ <- Connection.make[IO](fixedSocket(fake), autoReconnect = false, maxPending = 2).use { conn =>
        for {
          fiberA <- conn.send(echoCmd("A")).start
          fiberB <- conn.send(echoCmd("B")).start
          // Barrier: both commands on the wire => both sends hold a permit and are
          // parked on their Deferreds. Semaphore is now exhausted (0 of 2).
          cmd1 <- readWritten(fake, "setup: first command never written")
          cmd2 <- readWritten(fake, "setup: second command never written")
          p1 <- expectEchoPayload(cmd1)
          p2 <- expectEchoPayload(cmd2)
          _ <- IO(assertEquals(Set(p1, p2), Set("A", "B"), "setup: unexpected commands on the wire"))
          // Cancel both in-flight sends. BUG: their permits are never released.
          _ <- fiberA.cancel
          _ <- fiberB.cancel
          // Answer the cancelled commands so that a fix which releases permits in the
          // reader (when ghost items are popped) gets its chance to recover.
          _ <- FakeSocket.pushResponse(fake, bulk("ghost-1"))
          _ <- FakeSocket.pushResponse(fake, bulk("ghost-2"))
          // Probe: a new send must still be accepted and written. On the buggy
          // implementation it blocks on Semaphore.acquire forever.
          fiberC <- conn.send(echoCmd("C")).start
          cmdC <- readWritten(
            fake,
            "probe send never written after 2 in-flight sends were cancelled — backpressure permits leaked, connection wedged",
            timeout = 5.seconds
          )
          payloadC <- expectEchoPayload(cmdC)
          _ <- IO(assertEquals(payloadC, "C", "probe: unexpected command on the wire"))
          _ <- fiberC.cancel
        } yield ()
      }
    } yield ()
  }

  // ===========================================================================
  // BUG 1b: same leak against a real Redis server
  // ===========================================================================
  //
  // BLPOP key 0 blocks the server-side command indefinitely, so the send stays
  // parked on its Deferred (holding the only permit) for as long as we want —
  // no sleeps needed. CLIENT LIST is polled until the server confirms the BLPOP
  // is being served (cmd=blpop), which proves the send was written, acquired its
  // permit and is parked awaiting a response. After cancelling it and unblocking
  // the ghost with LPUSH, a fresh PING must still complete. On the buggy
  // implementation it blocks on acquire forever.

  test("BUG: real Redis — cancelling a blocked in-flight send wedges the connection") {
    val redis = redisFixture()
    val key   = s"break-blpop-${UUID.randomUUID()}"
    Connection.make[IO](redisConnect(redis), autoReconnect = false, maxPending = 1).use { conn =>
      ConnectionSimple.make[IO](redisConnect(redis)).use { probe =>
        for {
          fiberA <- conn.send(NonEmptyList.of(Util.toBS("BLPOP"), Util.toBS(key), Util.toBS("0"))).start
          // Wait until the server confirms it is serving our BLPOP (witness that the
          // send holds the permit and is parked awaiting a response). This is a
          // wait-for-witness loop, not a sleep: it terminates as soon as the server
          // state proves the interleaving we need.
          _ <- witnessServerBlocked(probe)
          _ <- fiberA.cancel
          // Unblock the ghost BLPOP so the server frees this connection's command queue.
          _ <- probe.send(NonEmptyList.of(Util.toBS("LPUSH"), Util.toBS(key), Util.toBS("x")))
          // Probe: a new send must still acquire the permit and complete.
          result <- conn
            .send(pingCmd)
            .timeoutTo(
              5.seconds,
              IO.raiseError(
                new AssertionError("DEADLOCK: PING after cancelling in-flight BLPOP never completed — permit leaked")
              )
            )
          _ <- IO(assertEquals(result, Value.RString("PONG")))
        } yield ()
      }
    }
  }

  /** Poll CLIENT LIST until some client is blocked in BLPOP (cmd=blpop) — only our
    * test's BLPOP can produce that, so the witness is unambiguous. */
  private def witnessServerBlocked(probe: Connection[IO]): IO[Unit] = {
    def loop(remaining: Int): IO[Unit] =
      probe.send(NonEmptyList.of(Util.toBS("CLIENT"), Util.toBS("LIST"))).flatMap {
        case Value.RBulkString(bytes) =>
          val listing = new String(bytes, StandardCharsets.US_ASCII)
          if (listing.contains("cmd=blpop")) IO.unit
          else if (remaining <= 0) IO.raiseError(new AssertionError(s"never witnessed blocked BLPOP. CLIENT LIST:\n$listing"))
          else IO.cede *> loop(remaining - 1)
        case other =>
          IO.raiseError(new AssertionError(s"unexpected CLIENT LIST response: $other"))
      }
    loop(200).timeoutTo(15.seconds, IO.raiseError(new AssertionError("timed out witnessing blocked BLPOP")))
  }

  // ===========================================================================
  // BUG 2: missed wakeup — cancellation delivered at the `uncancelable` region
  // exit skips `signalChange`, stranding the committed item in `unsent`.
  // ===========================================================================
  //
  // send() commits the item to `unsent` inside one uncancelable region:
  //
  //   accepted <- uncancelable { poll => poll(acquire); state.modify(append) }  // region exit
  //   result   <- if (accepted) signalChange(signal) *> onComplete.get ...       // outside
  //
  // We verified empirically (cats-effect 3.7.1) that a cancellation requested while
  // the fiber is inside `uncancelable` is delivered when the region EXITS — so if the
  // cancel is latched after the acquire is granted but before the fiber runs again,
  // the append happens and `signalChange` is skipped. The item sits in `unsent`
  // forever (until some unrelated send's signalChange flushes it), the writer is
  // never woken, and the permit leaks.
  //
  // Hitting that window deterministically: the whole scenario runs on a
  // cats-effect-testkit `TestControl` runtime (single-threaded, seeded). The victim
  // send A is parked at `poll(acquire)` with the semaphore exhausted. Holder X1's
  // send is wrapped so that the moment `conn.send(X1)` returns — which is immediately
  // after X1 released its permit, GRANTING the parked A — the wrapper cancels A
  // *inside the same fiber run*. Fibers run atomically on this runtime, so A has
  // been granted but cannot possibly have run yet: the cancel is latched in exactly
  // the window, with no dependence on fiber scheduling order.

  private case class MWEvidence(writtenPromptly: Boolean, promptPayload: Option[String], flushOrder: List[String], bResult: String)

  private def decodeChunk(chunk: fs2.Chunk[Byte]): IO[Value] =
    IO.fromTry(Value.combined.decode(scodec.bits.BitVector(chunk.toArray)).toTry).flatMap { result =>
      if (result.remainder.isEmpty) IO.pure(result.value)
      else IO.raiseError(new AssertionError(s"trailing bytes after decoded command: ${result.remainder}"))
    }

  private def outcomeString(out: Outcome[IO, Throwable, Value]): IO[String] = out match {
    case Outcome.Succeeded(fa) => fa.map(v => s"Succeeded($v)")
    case other                 => IO.pure(s"$other")
  }

  /** Runs the missed-wakeup scenario on a TestControl runtime and returns the evidence. */
  private def missedWakeupProgram(): IO[MWEvidence] =
    FakeSocket.make().flatMap { fake =>
      Connection.make[IO](fixedSocket(fake), autoReconnect = false, maxPending = 2).use { conn =>
        for {
          aFiber <- Deferred[IO, Fiber[IO, Throwable, Value]]
          x1Done <- Deferred[IO, Unit]
          aDone <- Deferred[IO, Unit]
          startedA <- Deferred[IO, Unit]
          // Holder X1: when its send completes (right after it released its permit,
          // granting the parked A), cancel A inside this same atomic fiber run.
          _ <- (conn.send(echoCmd("X1")) *> aFiber.get.flatMap(_.cancel) *> x1Done.complete(()).void).start
          _ <- fake.written.take // barrier: X1 on the wire (1 of 2 permits held)
          fX2 <- conn.send(echoCmd("X2")).start
          _ <- fake.written.take // barrier: X2 on the wire (permits exhausted, sem = 0)
          // Victim A: parks at poll(acquire). startedA is completed by A's own fiber
          // immediately before send() — since fibers run atomically, when the driver
          // resumes from startedA.get, A has already run up to its first park, which
          // (sem = 0) is the acquire.
          fA <- (startedA.complete(()).void *> conn.send(echoCmd("A")))
            .guaranteeCase(_ => aDone.complete(()).void)
            .start
          _ <- aFiber.complete(fA).void
          _ <- startedA.get // barrier: A is parked at acquire
          // Trigger the chain: reader pops X1 -> X1 wakes -> releases permit -> A
          // granted -> X1's wrapper cancels A (latched while A is runnable) -> A runs:
          // append happens, cancel delivered at region exit, signalChange SKIPPED.
          _ <- FakeSocket.pushResponse(fake, bulk("r1"))
          _ <- x1Done.get
          _ <- aDone.get
          immediate <- fake.written.tryTake // evidence: was the writer woken?
          evidence <- immediate match {
            case Some(chunk) =>
              for {
                p <- decodeChunk(chunk).flatMap(expectEchoPayload)
                fB <- conn.send(echoCmd("B")).start
                _ <- FakeSocket.pushResponse(fake, bulk("r2")) // X2 answers -> releases -> B granted
                chunkB <- fake.written.take
                pB <- decodeChunk(chunkB).flatMap(expectEchoPayload)
                _ <- FakeSocket.pushResponse(fake, bulk("r3"))
                _ <- FakeSocket.pushResponse(fake, bulk("r4"))
                bRes <- fB.join.flatMap(outcomeString)
              } yield MWEvidence(writtenPromptly = true, promptPayload = Some(p), flushOrder = List(pB), bResult = bRes)
            case None =>
              for {
                fB <- conn.send(echoCmd("B")).start
                _ <- FakeSocket.pushResponse(fake, bulk("r2")) // X2 answers -> releases -> B granted
                chunk1 <- fake.written.take
                p1 <- decodeChunk(chunk1).flatMap(expectEchoPayload)
                chunk2 <- fake.written.take
                p2 <- decodeChunk(chunk2).flatMap(expectEchoPayload)
                _ <- FakeSocket.pushResponse(fake, bulk("r3"))
                _ <- FakeSocket.pushResponse(fake, bulk("r4"))
                bRes <- fB.join.flatMap(outcomeString)
              } yield MWEvidence(writtenPromptly = false, promptPayload = None, flushOrder = List(p1, p2), bResult = bRes)
          }
          _ <- fX2.join
        } yield evidence
      }
    }

  /** Drives a program on a TestControl runtime to completion and returns its result. */
  private def runOnTestControl[A](program: IO[A]): IO[A] =
    TestControl.execute(program).flatMap { control =>
      def drive(rounds: Int): IO[Option[Outcome[cats.Id, Throwable, A]]] =
        control.tickAll *> control.results.flatMap {
          case Some(oc) => IO.pure(Some(oc))
          case None if rounds > 0 => drive(rounds - 1)
          case None               => IO.pure(None)
        }
      drive(3).flatMap {
        case Some(Outcome.Succeeded(a)) => IO.pure(a)
        case Some(Outcome.Errored(e))   => IO.raiseError(e)
        case Some(Outcome.Canceled())   => IO.raiseError(new AssertionError("program was cancelled on the test runtime"))
        case None =>
          IO.raiseError(new AssertionError("program deadlocked on the test runtime — test choreography error, not a product bug"))
      }
    }

  // NOTE: The missed wakeup bug (BUG 2) has been fixed — signalChange now runs
  // inside the uncancelable region, making append+signal atomic w.r.t.
  // cancellation. The test choreography below was designed around the bug's
  // behavior and deadlocks on the fixed implementation. These tests are
  // ignored; regression coverage lives in ConnectionPropertySuite.
  test("BUG: missed wakeup — cancel at uncancelable region exit skips signalChange and strands the committed item".ignore) {
    runOnTestControl(missedWakeupProgram()).flatMap { ev =>
      IO {
        assert(
          ev.writtenPromptly,
          s"MISSED WAKEUP: send A committed its item to `unsent` (the append inside the uncancelable region ran) " +
            s"but the cancellation delivered at the region exit skipped signalChange, so the writer was never woken. " +
            s"Evidence: A's command only reached the wire when an unrelated send B flushed it, ahead of B itself " +
            s"(flush order: ${ev.flushOrder}, B's result: ${ev.bResult}). The item was stranded in `unsent` and its permit leaked."
        )
        assertEquals(ev.promptPayload, Some("A"), "the promptly-written command should be A's")
      }
    }
  }

  test("characterization: stranded item is only flushed by an unrelated send's signalChange, ahead of it (FIFO)".ignore) {
    // Documents the exact behavior of BUG 2 on the current implementation: the
    // writer is not woken by the cancelled send's append, and the stranded command
    // only goes out when a later send signals — positioned before it in `unsent`.
    // This test PASSES while the bug is present and fails once it is fixed.
    runOnTestControl(missedWakeupProgram()).flatMap { ev =>
      IO {
        assert(!ev.writtenPromptly, s"expected the writer NOT to be woken (bug present), got prompt payload: ${ev.promptPayload}")
        assertEquals(ev.flushOrder, List("A", "B"), "stranded command must be flushed first, in FIFO order")
        assert(ev.bResult.startsWith("Succeeded"), s"B should still complete normally after flushing A, got: ${ev.bResult}")
      }
    }
  }

  // ===========================================================================
  // Property guards (expected to PASS — verified during analysis)
  // ===========================================================================

  test("property: send after connection release fails fast and the reject path does not leak permits") {
    for {
      fake <- FakeSocket.make()
      allocated <- Connection.make[IO](fixedSocket(fake), autoReconnect = false, maxPending = 2).allocated
      (conn, release) = allocated
      _ <- release
      // 5 sequential sends against a closed connection with maxPending=2: if the
      // reject path (`if (!accepted) backpressure.release`) leaked permits, sends
      // 3+ would block on acquire forever.
      results <- (1 to 5).toList.traverse(_ =>
        conn.send(pingCmd).attempt.timeoutTo(5.seconds, IO.raiseError(new AssertionError("DEADLOCK: send after close hung — reject path leaked a permit")))
      )
      _ <- IO(results.foreach { r =>
        assert(
          r.left.toOption.exists(_.isInstanceOf[ConnectionClosedException]),
          s"expected ConnectionClosedException, got: $r"
        )
      })
    } yield ()
  }

  test("property: connection release terminates parked sends with ConnectionClosedException") {
    for {
      fake <- FakeSocket.make()
      allocated <- Connection.make[IO](fixedSocket(fake), autoReconnect = false, maxPending = 10).allocated
      (conn, release) = allocated
      fiberA <- conn.send(echoCmd("A")).start
      _ <- readWritten(fake, "setup: A never written")
      fiberB <- conn.send(echoCmd("B")).start
      _ <- readWritten(fake, "setup: B never written")
      // Both sends are parked on their Deferreds. Releasing the connection must
      // drain State and complete both Deferreds — no send may be stranded.
      _ <- release
      outA <- fiberA.join.timeoutTo(5.seconds, IO.raiseError(new AssertionError("DEADLOCK: send A stranded after shutdown")))
      outB <- fiberB.join.timeoutTo(5.seconds, IO.raiseError(new AssertionError("DEADLOCK: send B stranded after shutdown")))
      _ <- IO {
        outA match {
          case Outcome.Errored(e) =>
            assert(e.isInstanceOf[ConnectionClosedException], s"A: expected ConnectionClosedException, got $e")
          case other => fail(s"A: expected Errored(ConnectionClosedException), got $other")
        }
        outB match {
          case Outcome.Errored(e) =>
            assert(e.isInstanceOf[ConnectionClosedException], s"B: expected ConnectionClosedException, got $e")
          case other => fail(s"B: expected Errored(ConnectionClosedException), got $other")
        }
      }
    } yield ()
  }

  test("property: pipelined responses are routed FIFO to the correct senders") {
    val payloads = (1 to 20).map(i => s"p-$i").toList
    for {
      fake <- FakeSocket.make()
      _ <- Connection.make[IO](fixedSocket(fake), autoReconnect = false, maxPending = 50).use { conn =>
        for {
          fibers <- payloads.traverse(p => conn.send(echoCmd(p)).start.map(f => (p, f)))
          // Witness the wire order, then answer in exactly that order. FIFO routing
          // means each sender must get its own payload back.
          wireOrder <- payloads.traverse(_ => readWritten(fake, "setup: command never written").flatMap(expectEchoPayload))
          _ <- IO(assertEquals(wireOrder.toSet, payloads.toSet, "setup: unexpected commands on the wire"))
          _ <- wireOrder.traverse(p => FakeSocket.pushResponse(fake, bulk(p)))
          results <- fibers.traverse { case (p, f) =>
            f.join
              .timeoutTo(5.seconds, IO.raiseError(new AssertionError(s"DEADLOCK: send '$p' never completed")))
              .flatMap {
                case Outcome.Succeeded(fa) => fa
                case Outcome.Errored(e)    => IO.raiseError(e)
                case Outcome.Canceled()    => IO.raiseError(new AssertionError(s"send '$p' was unexpectedly cancelled"))
              }
          }
          _ <- IO {
            results.zip(payloads).foreach { case (v, p) =>
              assertEquals(v, bulk(p), s"response routed to wrong sender for '$p'")
            }
          }
        } yield ()
      }
    } yield ()
  }
}
