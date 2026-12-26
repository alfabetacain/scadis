package dk.alfabetacain.scadis

import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.Async
import cats.effect.IO
import cats.effect.kernel.Fiber
import cats.effect.kernel.Outcome
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.Cluster.Node
import dk.alfabetacain.scadis.Cluster.Slot
import dk.alfabetacain.scadis.Cluster.SlotMap
import dk.alfabetacain.scadis.Connection.ConnectionClosedException
import dk.alfabetacain.scadis.codec.Codec
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import fs2.io.net.Socket
import fs2.io.net.ScriptedNetwork
import munit.CatsEffectSuite
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.net.ConnectException
import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.duration.*

/**
 * A scripted [[Network]][IO] for deterministic Cluster tests.
 *
 * Each address has a script (a list of outcomes). Every TCP connect pops the
 * next outcome for that address:
 *   - Right(fakeSocket) — the connect succeeds and the connection is backed by
 *     an in-memory [[FakeSocket]] the test fully controls (same pattern as
 *     ConnectionPropertySuite: commands are observed on the wire, responses are
 *     pushed by the test, so no sleeps are ever needed).
 *   - Left(error)       — the connect fails, like a down node.
 *   - empty script      — the connect raises an AssertionError, which makes
 *     unexpected extra connection attempts loudly visible in tests.
 *
 * Connect attempts are counted per address so tests can assert exactly how
 * many TCP connections the implementation opened (e.g. "concurrent callers
 * must share one connection", "a failed connection must be retried").
 */
final class FakeClusterNetwork {
  val connectCounts: Ref[IO, Map[SocketAddress[Host], Int]] = Ref.unsafe[IO, Map[SocketAddress[Host], Int]](Map.empty)
  val scripts: Ref[IO, Map[SocketAddress[Host], List[Either[Throwable, FakeSocket]]]] =
    Ref.unsafe[IO, Map[SocketAddress[Host], List[Either[Throwable, FakeSocket]]]](Map.empty)

  val network: Network[IO] = ScriptedNetwork.make(connectResource)

  private def connectResource(address: GenSocketAddress): Resource[IO, Socket[IO]] =
    address match {
      case sa: SocketAddress[Host] =>
        Resource
          .eval(nextOutcome(sa))
          .flatMap {
            case Right(sock) => Resource.pure(sock: Socket[IO])
            case Left(err)   => Resource.eval(IO.raiseError(err))
          }
      case other =>
        Resource.eval(IO.raiseError(new IllegalArgumentException(s"unsupported address: $other")))
    }

  private def nextOutcome(sa: SocketAddress[Host]): IO[Either[Throwable, FakeSocket]] =
    for {
      _ <- connectCounts.update(m => m + (sa -> (m.getOrElse(sa, 0) + 1)))
      outcome <- scripts.modify { m =>
        m.get(sa) match {
          case Some(head :: tail) => (m + (sa -> tail), head)
          case _ =>
            (m, Left(new AssertionError(s"FakeClusterNetwork: unexpected connect to $sa — script exhausted")))
        }
      }
    } yield outcome

  def script(sa: SocketAddress[Host], outcomes: Either[Throwable, FakeSocket]*): IO[Unit] =
    scripts.update(m => m + (sa -> (m.getOrElse(sa, Nil) ++ outcomes.toList)))

  def connectCount(sa: SocketAddress[Host]): IO[Int] =
    connectCounts.get.map(_.getOrElse(sa, 0))
}

object FakeClusterNetwork {
  def make(): IO[FakeClusterNetwork] = IO.pure(new FakeClusterNetwork)
}

/**
 * A scripted stand-in for the cluster's main connection (the one refresh()
 * uses to send CLUSTER SLOTS). The test sets the response (or a failure) and
 * can inspect which commands were received.
 */
final class ScriptedMainConnection(
    val response: Ref[IO, Either[Throwable, Value]],
    val received: Ref[IO, List[NonEmptyList[Value.RBulkString]]]
) extends Connection[IO] {
  override def send(input: NonEmptyList[Value.RBulkString]): IO[Value] =
    received.update(_ :+ input) *> response.get.flatMap {
      case Right(v) => IO.pure(v)
      case Left(e)  => IO.raiseError(e)
    }
}

object ScriptedMainConnection {
  def make(): IO[ScriptedMainConnection] =
    for {
      response <- Ref.of[IO, Either[Throwable, Value]](
        Right(Value.RError("ERR no CLUSTER SLOTS response scripted"))
      )
      received <- Ref.of[IO, List[NonEmptyList[Value.RBulkString]]](List.empty)
    } yield new ScriptedMainConnection(response, received)
}

/** The real [[ClusterImpl]] under test plus the internal state the test needs to observe. */
final case class ClusterHarness(
    cluster: ClusterImpl[IO],
    connections: Ref[IO, Map[SocketAddress[Host], IO[Connection[IO]]]],
    connectionFibers: Ref[IO, Map[SocketAddress[Host], Fiber[IO, Throwable, Unit]]],
    slotMap: Ref[IO, SlotMap],
    network: FakeClusterNetwork,
    mainConn: ScriptedMainConnection
)

/**
 * Tests that try to BREAK [[ClusterImpl]] / [[ClusterClientImpl]] — dropped
 * commands, callers that hang forever, callers that get unexpected errors.
 *
 * Determinism strategy (no sleeps anywhere):
 *   - All network I/O goes through [[FakeClusterNetwork]] + [[FakeSocket]]:
 *     the test observes every command on the wire (`readWritten` blocks until
 *     it appears — a deterministic "command is in flight" barrier) and pushes
 *     every response itself (`pushResponse`).
 *   - refresh() is driven by a scripted main connection, so the test decides
 *     exactly which slot map each refresh installs and which connections are
 *     evicted.
 *   - Every wait that could hang forever is bounded by a generous timeout used
 *     purely as a deadlock detector; all synchronization leading up to it is
 *     latch/witness based, so a correct implementation finishes in
 *     microseconds and the margin cannot flake.
 *
 * Tests named `property: ...` verify correctness properties and are expected
 * to PASS. Tests named `BUG: ...` demonstrate real bugs found during analysis;
 * they FAIL on the current implementation and are marked `.ignore` with the
 * full analysis in the test body.
 */
class ClusterBreakSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis-cluster", RedisClusterContainer.make())

  override def munitFixtures = List(redisFixture)

  override def munitIOTimeout: Duration = 180.seconds

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  // --- helpers ---------------------------------------------------------------

  private def addr(port: Int): SocketAddress[Host] =
    SocketAddress.fromString(s"127.0.0.1:$port").get

  private def node(port: Int, id: String): Node =
    Node(Some(ip"127.0.0.1"), port, id)

  private def allSlotsTo(n: Node): SlotMap =
    SlotMap.fromSlots(List(Slot(0, Cluster.HashSlotCount - 1, n, List.empty)))

  /** Builds a CLUSTER SLOTS response value that parseSlot/parseNode can read. */
  private def clusterSlotsValue(entries: (Int, Int, Node)*): Value =
    Value.RArray(entries.toList.map { case (start, end, n) =>
      Value.RArray(List(
        Value.RLong(start.toLong),
        Value.RLong(end.toLong),
        Value.RArray(List(
          Value.RBulkString(n.host.map(_.toString).getOrElse("").getBytes(StandardCharsets.US_ASCII)),
          Value.RLong(n.port.toLong),
          Value.RBulkString(n.nodeId.getBytes(StandardCharsets.US_ASCII))
        ))
      ))
    })

  private def bulk(s: String): Value.RBulkString =
    Value.RBulkString(s.getBytes(StandardCharsets.US_ASCII))

  private val pingCmd: NonEmptyList[Value.RBulkString] = NonEmptyList.of(Util.toBS("PING"))

  private def getCmd(key: String): NonEmptyList[Value.RBulkString] =
    NonEmptyList.of(Util.toBS("GET"), Util.toBS(key))

  private def keySlot(key: String): Int =
    Cluster.keyToSlot(key.getBytes(StandardCharsets.UTF_8))

  private def expectCommand(v: Value, expected: List[String], hint: String): IO[Unit] =
    IO {
      val got = v match {
        case Value.RArray(items) =>
          items.map {
            case Value.RBulkString(bs) => new String(bs, StandardCharsets.US_ASCII)
            case other                 => s"<non-bulk:$other>"
          }
        case other => List(s"<non-array:$other>")
      }
      assertEquals(got, expected, hint)
    }

  private def deadlock(hint: String): IO[Nothing] =
    IO.raiseError(new AssertionError(s"DEADLOCK: $hint"))

  /** Builds the real ClusterImpl against the scripted network. */
  private def makeHarness(
      mainAddress: SocketAddress[Host],
      autoReconnect: Boolean = false
  ): Resource[IO, ClusterHarness] =
    for {
      network <- Resource.eval(FakeClusterNetwork.make())
      mainConn <- Resource.eval(ScriptedMainConnection.make())
      sup <- Supervisor[IO]
      conns <- Resource.eval(Ref.of[IO, Map[SocketAddress[Host], IO[Connection[IO]]]](Map.empty))
      fibs <- Resource.eval(Ref.of[IO, Map[SocketAddress[Host], Fiber[IO, Throwable, Unit]]](Map.empty))
      sm <- Resource.eval(Ref.of[IO, SlotMap](SlotMap.empty))
      cluster = new ClusterImpl[IO](sup, conns, fibs, sm, mainConn, mainAddress, autoReconnect)(
        using summon[Async[IO]], summon[Parallel[IO]], summon[Logger[IO]], network.network
      )
    } yield ClusterHarness(cluster, conns, fibs, sm, network, mainConn)

  private def makeClient(h: ClusterHarness, mainAddress: SocketAddress[Host]): ClusterClientImpl[IO, String, String] =
    new ClusterClientImpl[IO, String, String](mainAddress, Codec.utf8Codec, Codec.utf8Codec, h.cluster)

  /**
   * Waits until the connection fiber for `a` is visible in connectionFibers.
   * Eviction can only cancel a fiber that is registered, so tests that trigger
   * eviction must pass through here first. Witness loop, not a sleep: the
   * registration always happens; the loop just observes it.
   */
  private def awaitRegistered(h: ClusterHarness, a: SocketAddress[Host]): IO[Fiber[IO, Throwable, Unit]] = {
    def loop: IO[Fiber[IO, Throwable, Unit]] =
      h.connectionFibers.get.map(_.get(a)).flatMap {
        case Some(f) => IO.pure(f)
        case None    => IO.cede *> loop
      }
    loop.timeoutTo(5.seconds, deadlock(s"fiber for $a never registered in connectionFibers"))
  }

  /** Refreshes with a slot map that makes `mainAddress` the only master (evicts everything else). */
  private def refreshEvictingAllButMain(h: ClusterHarness, mainPort: Int): IO[Unit] =
    h.mainConn.response.set(Right(clusterSlotsValue((0, Cluster.HashSlotCount - 1, node(mainPort, "main-node"))))) *>
      h.cluster.refresh(false).timeoutTo(5.seconds, deadlock("refresh hung"))

  // ===========================================================================
  // Issue #3: getConnectionFromAddress coordination
  // ===========================================================================

  test("property: concurrent getConnectionFromAddress for the same new address opens exactly one connection and every caller succeeds") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        callers <- List.fill(20)(()).parTraverse(_ =>
          h.cluster.getConnectionFromAddress(x).timeoutTo(5.seconds, deadlock("concurrent getConnectionFromAddress caller hung")))
        count <- h.network.connectCount(x)
        _ <- IO(assertEquals(count, 1, s"expected exactly one TCP connect for 20 concurrent callers, got $count"))
        _ <- IO(assert(callers.forall(_ eq callers.head), "all callers must receive the same Connection instance"))
        // the shared connection must actually work
        f <- callers.head.send(pingCmd).start
        cmd <- FakeSocket.readWritten(sockX, "shared connection never wrote PING")
        _ <- expectCommand(cmd, List("PING"), "unexpected command on the wire")
        _ <- FakeSocket.pushResponse(sockX, Value.RString("PONG"))
        res <- f.joinWithNever.timeoutTo(5.seconds, deadlock("send on the shared connection hung"))
        _ <- IO(assertEquals(res, Value.RString("PONG")))
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #6: eviction of mainAddress
  // ===========================================================================

  test("property: refresh eviction never removes the mainAddress connection") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockM <- FakeSocket.make()
        sockX <- FakeSocket.make()
        _ <- h.network.script(main, Right(sockM))
        _ <- h.network.script(x, Right(sockX))
        connM <- h.cluster.getConnectionFromAddress(main)
        _ <- h.cluster.getConnectionFromAddress(x)
        _ <- awaitRegistered(h, main)
        _ <- awaitRegistered(h, x)
        // refresh: mainAddress becomes the only master; x is no longer a master
        _ <- refreshEvictingAllButMain(h, 7000)
        countM <- h.network.connectCount(main)
        _ <- IO(assertEquals(countM, 1, "mainAddress connection was evicted and re-created"))
        connM2 <- h.cluster.getConnectionFromAddress(main)
        _ <- IO(assert(connM2 eq connM, "mainAddress connection instance changed after refresh"))
        remaining <- h.connections.get
        _ <- IO(assert(remaining.contains(main), "mainAddress entry missing from the connections cache"))
        _ <- IO(assert(!remaining.contains(x), "stale non-master entry was not evicted"))
        // and the surviving main connection still works
        f <- connM2.send(pingCmd).start
        _ <- FakeSocket.readWritten(sockM, "main connection dead after refresh")
        _ <- FakeSocket.pushResponse(sockM, Value.RString("PONG"))
        res <- f.joinWithNever.timeoutTo(5.seconds, deadlock("send on main connection hung"))
        _ <- IO(assertEquals(res, Value.RString("PONG")))
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #7: fiber leak on eviction
  // ===========================================================================

  test("property: eviction cancels the connection fiber and purges both registries (no fiber leak)") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockM <- FakeSocket.make()
        sockX <- FakeSocket.make()
        _ <- h.network.script(main, Right(sockM))
        _ <- h.network.script(x, Right(sockX))
        _ <- h.cluster.getConnectionFromAddress(x)
        fiberX <- awaitRegistered(h, x)
        _ <- refreshEvictingAllButMain(h, 7000)
        outcome <- fiberX.join.timeoutTo(5.seconds, deadlock("evicted connection fiber never terminated"))
        _ <- IO(outcome match {
          case Outcome.Canceled() => ()
          case other              => fail(s"expected the evicted connection fiber to be Canceled, got $other")
        })
        fibs <- h.connectionFibers.get
        conns <- h.connections.get
        _ <- IO(assert(!fibs.contains(x), "evicted address still present in connectionFibers (fiber leak)"))
        _ <- IO(assert(!conns.contains(x), "evicted address still present in connections"))
      } yield ()
    }
  }

  test("property: an evicted address can be re-connected on demand (cache-miss path, no hang)") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockM <- FakeSocket.make()
        sockX1 <- FakeSocket.make()
        sockX2 <- FakeSocket.make()
        _ <- h.network.script(main, Right(sockM))
        _ <- h.network.script(x, Right(sockX1), Right(sockX2))
        conn1 <- h.cluster.getConnectionFromAddress(x)
        _ <- awaitRegistered(h, x)
        _ <- refreshEvictingAllButMain(h, 7000)
        conn2 <- h.cluster.getConnectionFromAddress(x).timeoutTo(5.seconds, deadlock("re-connect after eviction hung"))
        count <- h.network.connectCount(x)
        _ <- IO(assertEquals(count, 2, s"expected a fresh TCP connect after eviction, got $count"))
        _ <- IO(assert(!(conn2 eq conn1), "re-connect returned the evicted connection instance"))
        f <- conn2.send(pingCmd).start
        _ <- FakeSocket.readWritten(sockX2, "re-connected connection never wrote PING")
        _ <- FakeSocket.pushResponse(sockX2, Value.RString("PONG"))
        res <- f.joinWithNever.timeoutTo(5.seconds, deadlock("send on re-connected connection hung"))
        _ <- IO(assertEquals(res, Value.RString("PONG")))
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #4: slot map staleness — MOVED must correct it
  // ===========================================================================

  test("property: stale slot map is corrected by following a MOVED redirect") {
    val main = addr(7000)
    val x = addr(7001)
    val y = addr(7002)
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        sockY <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        _ <- h.network.script(y, Right(sockY))
        // stale slot map: everything routes to x, but the key actually lives on y
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x")))
        client = makeClient(h, main)
        key = "break-moved-key"
        f <- client.get(key).start
        cmd <- FakeSocket.readWritten(sockX, "GET never reached the stale master")
        _ <- expectCommand(cmd, List("GET", key), "unexpected command on the stale master")
        _ <- FakeSocket.pushResponse(sockX, Value.RError(s"MOVED ${keySlot(key)} 127.0.0.1:7002"))
        cmd2 <- FakeSocket.readWritten(sockY, "MOVED redirect was not followed to the new master")
        _ <- expectCommand(cmd2, List("GET", key), "unexpected command on the redirect target")
        _ <- FakeSocket.pushResponse(sockY, bulk("value-1"))
        res <- f.joinWithNever.timeoutTo(5.seconds, deadlock("get after MOVED hung"))
        _ <- IO(assertEquals(res, Some("value-1")))
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #8: rawToSlot fallback chains
  // ===========================================================================

  test("property: slot miss falls back to mainAddress routing and follows MOVED") {
    val main = addr(7000)
    val y = addr(7002)
    makeHarness(main).use { h =>
      for {
        sockM <- FakeSocket.make()
        sockY <- FakeSocket.make()
        _ <- h.network.script(main, Right(sockM))
        _ <- h.network.script(y, Right(sockY))
        // empty slot map: no entry for any slot
        _ <- h.slotMap.set(SlotMap.empty)
        client = makeClient(h, main)
        key = "break-slotmiss-key"
        f <- client.get(key).start
        cmd <- FakeSocket.readWritten(sockM, "slot-miss fallback never reached mainAddress")
        _ <- expectCommand(cmd, List("GET", key), "unexpected command on mainAddress")
        _ <- FakeSocket.pushResponse(sockM, Value.RError(s"MOVED ${keySlot(key)} 127.0.0.1:7002"))
        _ <- FakeSocket.readWritten(sockY, "MOVED from mainAddress was not followed")
        _ <- FakeSocket.pushResponse(sockY, bulk("value-2"))
        res <- f.joinWithNever.timeoutTo(5.seconds, deadlock("get after slot-miss fallback hung"))
        _ <- IO(assertEquals(res, Some("value-2")))
      } yield ()
    }
  }

  test("property: CLUSTERDOWN from the slot master falls back to mainAddress routing") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        sockM <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        _ <- h.network.script(main, Right(sockM))
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x")))
        client = makeClient(h, main)
        key = "break-clusterdown-key"
        f <- client.get(key).start
        _ <- FakeSocket.readWritten(sockX, "GET never reached the slot master")
        _ <- FakeSocket.pushResponse(sockX, Value.RError("CLUSTERDOWN Hash slot not served"))
        cmd <- FakeSocket.readWritten(sockM, "CLUSTERDOWN fallback never reached mainAddress")
        _ <- expectCommand(cmd, List("GET", key), "unexpected command on mainAddress")
        _ <- FakeSocket.pushResponse(sockM, bulk("value-3"))
        res <- f.joinWithNever.timeoutTo(5.seconds, deadlock("get after CLUSTERDOWN fallback hung"))
        _ <- IO(assertEquals(res, Some("value-3")))
      } yield ()
    }
  }

  test("property: CLUSTERDOWN from both the slot master and mainAddress terminates the caller with an error (no hang)") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        sockM <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        _ <- h.network.script(main, Right(sockM))
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x")))
        client = makeClient(h, main)
        key = "break-double-clusterdown"
        f <- client.get(key).start
        _ <- FakeSocket.readWritten(sockX, "GET never reached the slot master")
        _ <- FakeSocket.pushResponse(sockX, Value.RError("CLUSTERDOWN The cluster is down"))
        _ <- FakeSocket.readWritten(sockM, "CLUSTERDOWN fallback never reached mainAddress")
        _ <- FakeSocket.pushResponse(sockM, Value.RError("CLUSTERDOWN The cluster is down"))
        outcome <- f.join.timeoutTo(5.seconds, deadlock("caller hung on double CLUSTERDOWN"))
        _ <- IO(outcome match {
          case Outcome.Errored(_) =>
            () // an error is surfaced promptly — no hang, no silent drop
          case other =>
            fail(s"expected the caller to fail with an error on double CLUSTERDOWN, got $other")
        })
      } yield ()
    }
  }

  test("property: MOVED redirect following is bounded — raises a clear error after the max redirect limit") {
    val main = addr(7000)
    val x = addr(7001)
    val hops = (1 to 6).toList.map(i => addr(7100 + i))
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        socks <- hops.traverse(_ => FakeSocket.make())
        _ <- h.network.script(x, Right(sockX))
        _ <- (hops zip socks).traverse_ { case (a, s) => h.network.script(a, Right(s)) }
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x")))
        client = makeClient(h, main)
        key = "break-redirect-loop"
        slot = keySlot(key)
        f <- client.get(key).start
        // slot master redirects to hop 1 (rawToSlot follows this one unconditionally)
        _ <- FakeSocket.readWritten(sockX, "GET never reached the slot master")
        _ <- FakeSocket.pushResponse(sockX, Value.RError(s"MOVED $slot 127.0.0.1:7101"))
        // hops 1..5 redirect onward (budget 5..1), hop 6 exceeds the budget (0 left)
        _ <- (1 to 6).toList.traverse_ { i =>
          for {
            _ <- FakeSocket.readWritten(socks(i - 1), s"redirect hop $i never received the command")
            _ <- FakeSocket.pushResponse(socks(i - 1), Value.RError(s"MOVED $slot 127.0.0.1:${7100 + i + 1}"))
          } yield ()
        }
        outcome <- f.join.timeoutTo(5.seconds, deadlock("redirect loop never terminated"))
        _ <- IO(outcome match {
          case Outcome.Errored(e: IllegalStateException) =>
            assert(e.getMessage.contains("Too many MOVED"), s"unexpected error message: ${e.getMessage}")
          case other =>
            fail(s"expected IllegalStateException('Too many MOVED redirects...'), got $other")
        })
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #9: refresh() failure
  // ===========================================================================

  test("property: refresh failure (CLUSTER SLOTS send error) propagates and leaves slot map and connections untouched") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x")))
        connX <- h.cluster.getConnectionFromAddress(x)
        _ <- awaitRegistered(h, x)
        before <- h.slotMap.get
        boom = new RuntimeException("main connection dead")
        _ <- h.mainConn.response.set(Left(boom))
        result <- h.cluster.refresh(false).attempt.timeoutTo(5.seconds, deadlock("refresh hung"))
        _ <- IO(assertEquals(result, Left(boom), "refresh should propagate the send failure"))
        after <- h.slotMap.get
        _ <- IO(assert(after eq before, "slot map was modified by a failed refresh"))
        conns <- h.connections.get
        _ <- IO(assert(conns.contains(x), "connections cache was modified by a failed refresh"))
        // the cluster still routes per the old map
        conn <- h.cluster.getConnectionFromHash(0).timeoutTo(5.seconds, deadlock("getConnectionFromHash hung after failed refresh"))
        _ <- IO(assert(conn eq connX, "routing changed after a failed refresh"))
      } yield ()
    }
  }

  test("property: refresh failure (unparseable CLUSTER SLOTS output) propagates and leaves state untouched") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x")))
        _ <- h.cluster.getConnectionFromAddress(x)
        _ <- awaitRegistered(h, x)
        before <- h.slotMap.get
        _ <- h.mainConn.response.set(Right(Value.RError("ERR This instance has cluster support disabled")))
        result <- h.cluster.refresh(false).attempt.timeoutTo(5.seconds, deadlock("refresh hung"))
        _ <- IO(assert(result.isLeft, s"refresh should fail on unparseable output, got $result"))
        after <- h.slotMap.get
        _ <- IO(assert(after eq before, "slot map was modified by a failed refresh"))
        conns <- h.connections.get
        _ <- IO(assert(conns.contains(x), "connections cache was modified by a failed refresh"))
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #2: concurrent refresh vs in-flight operations
  // ===========================================================================

  test("property: refresh during an in-flight operation does not disturb it when no master is evicted") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x-old")))
        client = makeClient(h, main)
        key = "break-concurrent-refresh"
        f <- client.get(key).start
        _ <- FakeSocket.readWritten(sockX, "GET never reached the master")
        // refresh swaps in a new slot map (same master, new nodeId) mid-flight
        _ <- h.mainConn.response.set(Right(clusterSlotsValue((0, Cluster.HashSlotCount - 1, node(7001, "node-x-new")))))
        _ <- h.cluster.refresh(false).timeoutTo(5.seconds, deadlock("refresh hung"))
        sm <- h.slotMap.get
        _ <- IO(assertEquals(sm.slots.head.master.nodeId, "node-x-new", "refresh did not install the new slot map"))
        // the in-flight GET must still complete correctly
        _ <- FakeSocket.pushResponse(sockX, bulk("value-4"))
        res <- f.joinWithNever.timeoutTo(5.seconds, deadlock("in-flight get disturbed by refresh"))
        _ <- IO(assertEquals(res, Some("value-4")))
        count <- h.network.connectCount(x)
        _ <- IO(assertEquals(count, 1, "refresh re-created the master connection"))
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #1: eviction vs in-flight commands — liveness characterization
  // ===========================================================================

  test("property: in-flight send on an evicted connection terminates — no caller hangs") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockM <- FakeSocket.make()
        sockX <- FakeSocket.make()
        _ <- h.network.script(main, Right(sockM))
        _ <- h.network.script(x, Right(sockX))
        conn <- h.cluster.getConnectionFromAddress(x)
        _ <- awaitRegistered(h, x)
        f <- conn.send(getCmd("k")).start
        _ <- FakeSocket.readWritten(sockX, "command never reached the wire")
        _ <- refreshEvictingAllButMain(h, 7000)
        outcome <- f.join.timeoutTo(5.seconds, deadlock("in-flight send on evicted connection never terminated"))
        _ <- IO(outcome match {
          case Outcome.Errored(_: ConnectionClosedException) =>
            () // current behavior: the command is dropped with ConnectionClosedException (see BUG test below)
          case Outcome.Succeeded(_) =>
            () // also fine: the response arrived before the eviction took effect
          case Outcome.Errored(e) =>
            fail(s"unexpected error for in-flight send on evicted connection: $e")
          case Outcome.Canceled() =>
            fail("in-flight send was unexpectedly canceled")
        })
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #5: connection creation failure — BUG demonstrations.
  //
  // Analysis (verified against Connection.scala): Connection.make does NOT
  // perform the TCP connect during resource acquisition. The connect runs
  // inside runStreams, which is spawned with `.background`, i.e. in a separate
  // fiber that starts only after acquisition completes. getConnectionFromAddress
  // therefore completes its Deferred with Right(connection) BEFORE the connect
  // is even attempted, and the `.handleErrorWith` that is supposed to complete
  // the Deferred with Left(error) and remove the map entry never runs — the
  // supervised fiber never errors (a background fiber's failure does not
  // propagate to it). Consequences, demonstrated by the tests below:
  //   1. the connect error is never propagated to getConnectionFromAddress
  //      callers — they get a dead connection instead;
  //   2. the dead connection stays in the cache forever — the map entry is
  //      only removed by that dead error handler (or by eviction of
  //      non-masters), so a master that goes down and comes back is never
  //      re-connected: every operation on its slots fails permanently with
  //      ConnectionClosedException, even after the node recovers.
  // ===========================================================================

  test("FIXED: connection creation failure is propagated to getConnectionFromAddress callers") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        _ <- h.network.script(x, Left(new ConnectException("Connection refused")))
        result <- h.cluster.getConnectionFromAddress(x).attempt.timeoutTo(5.seconds, deadlock("getConnectionFromAddress hung on a down node"))
        _ <- IO(assert(
          result.isLeft,
          s"expected connect failure to propagate, got $result"
        ))
      } yield ()
    }
  }

  test("FIXED: a failed connection is not cached — retry succeeds after the node recovers") {
    val main = addr(7000)
    val x = addr(7001)
    makeHarness(main).use { h =>
      for {
        sockX2 <- FakeSocket.make()
        // Node is down: connect fails. With the NonEmptyHotswap fix, the
        // ConnectException propagates from Connection.make during Resource
        // acquisition, the error handler in getConnectionFromAddress completes
        // the Deferred with Left(error) and removes the map entry.
        _ <- h.network.script(x, Left(new ConnectException("Connection refused")))
        result1 <- h.cluster.getConnectionFromAddress(x).attempt
          .timeoutTo(5.seconds, deadlock("getConnectionFromAddress hung on a down node"))
        _ <- IO(assert(
          result1.isLeft,
          s"expected connect failure to propagate, got $result1"
        ))
        // The node recovers: the next connect succeeds. Since the failed entry
        // was removed from the cache, a fresh connection is created.
        _ <- h.network.script(x, Right(sockX2))
        conn2 <- h.cluster.getConnectionFromAddress(x)
          .timeoutTo(5.seconds, deadlock("re-connect hung"))
        count <- h.network.connectCount(x)
        _ <- IO(assertEquals(
          count,
          2,
          s"expected 2 connects (failed + retry after recovery), got $count"
        ))
        // The new connection works.
        sendFiber <- conn2.send(pingCmd).start
        _ <- FakeSocket.readWritten(sockX2, "recovered connection never wrote PING")
        _ <- FakeSocket.pushResponse(sockX2, Value.RString("PONG"))
        sendResult <- sendFiber.joinWithNever
          .timeoutTo(5.seconds, deadlock("send on recovered connection hung"))
        _ <- IO(assertEquals(sendResult, Value.RString("PONG")))
      } yield ()
    }
  }

  // ===========================================================================
  // Issue #1: eviction vs in-flight commands — BUG demonstration.
  //
  // When refresh() evicts a connection (the node is no longer a master), it
  // cancels the connection's fiber. The Connection's shutdown then fails every
  // in-flight send with ConnectionClosedException. ClusterClient has no retry
  // or fallback for that error: rawToSlot only pattern-matches on response
  // VALUES (MOVED / CLUSTERDOWN), so a raised error propagates straight to the
  // caller. During a failover the slot map already points at the new master,
  // so a robust client would retry the command there (or defer eviction until
  // in-flight commands drain); instead the command is dropped and the caller
  // gets an unexpected error.
  //
  // Choreography note for a future fix: the test pushes the response on BOTH
  // the old and the new master's socket, so either fix style (graceful
  // eviction, or retry on the new master == mainAddress) can complete the
  // caller. If a fix retries via a path that writes to the new master's socket
  // only after this push, witness the retried write before pushing there.
  // ===========================================================================

  test("BUG: in-flight command on an evicted connection is dropped — caller gets ConnectionClosedException instead of a retry on the new master".ignore) {
    val main = addr(7000) // mainAddress doubles as the NEW master after the refresh
    val x = addr(7001)     // old master, evicted by the refresh
    makeHarness(main).use { h =>
      for {
        sockX <- FakeSocket.make()
        sockM <- FakeSocket.make()
        _ <- h.network.script(x, Right(sockX))
        _ <- h.network.script(main, Right(sockM))
        // cache the new master's connection up front so any retry path converges on sockM
        _ <- h.cluster.getConnectionFromAddress(main)
        _ <- awaitRegistered(h, main)
        // stale slot map: everything routes to the old master x
        _ <- h.slotMap.set(allSlotsTo(node(7001, "node-x")))
        client = makeClient(h, main)
        key = "break-evict-inflight"
        f <- client.get(key).start
        _ <- FakeSocket.readWritten(sockX, "GET never reached the old master")
        _ <- awaitRegistered(h, x)
        // failover: refresh installs a slot map where mainAddress serves everything; x is evicted
        _ <- refreshEvictingAllButMain(h, 7000)
        // push the response on both sockets so either fix style can complete the caller
        _ <- FakeSocket.pushResponse(sockX, bulk("value-5"))
        _ <- FakeSocket.pushResponse(sockM, bulk("value-5"))
        outcome <- f.join.timeoutTo(5.seconds, deadlock("caller hung after eviction"))
        _ <- outcome match {
          case Outcome.Succeeded(fa) =>
            fa.map(res => assertEquals(res, Some("value-5")))
          case Outcome.Errored(e) =>
            IO(fail(
              s"BUG: in-flight command dropped on eviction — caller got $e instead of the value. " +
                "evictStaleConnections cancels the connection fiber, whose shutdown fails all in-flight " +
                "sends with ConnectionClosedException, and ClusterClient has no retry/fallback for that error."
            ))
          case Outcome.Canceled() =>
            IO(fail("BUG: caller was unexpectedly canceled"))
        }
      } yield ()
    }
  }

  // ===========================================================================
  // Real cluster (RedisClusterContainer): end-to-end liveness under
  // concurrent operations and concurrent refreshes.
  // The container fixture already blocks until the cluster has converged.
  // ===========================================================================

  private def realCluster(
      main: SocketAddress[Host]
  ): Resource[IO, (ClusterImpl[IO], ClusterClientImpl[IO, String, String])] =
    for {
      sup <- Supervisor[IO]
      conns <- Resource.eval(Ref.of[IO, Map[SocketAddress[Host], IO[Connection[IO]]]](Map.empty))
      fibs <- Resource.eval(Ref.of[IO, Map[SocketAddress[Host], Fiber[IO, Throwable, Unit]]](Map.empty))
      sm <- Resource.eval(Ref.of[IO, SlotMap](SlotMap.empty))
      mainConn <- Connection.make[IO](Network[IO].connect(main), autoReconnect = true)
      cluster = new ClusterImpl[IO](sup, conns, fibs, sm, mainConn, main, autoReconnect = true)(
        using summon[Async[IO]], summon[Parallel[IO]], summon[Logger[IO]], summon[Network[IO]]
      )
      client = new ClusterClientImpl[IO, String, String](main, Codec.utf8Codec, Codec.utf8Codec, cluster)
    } yield (cluster, client)

  test("real cluster: concurrent get/set with concurrent refreshes — nothing dropped, no hangs, no unexpected errors") {
    val redis = redisFixture()
    val main = SocketAddress(host"localhost", Port.fromInt(redis.getRedisPort()).get)
    realCluster(main).use { case (cluster, client) =>
      val runId = UUID.randomUUID().toString()
      // each worker only touches its own keys, so every assertion holds for every schedule
      val workers = (0 until 8).toList.map { w =>
        (0 until 15).toList.traverse_ { i =>
          val key = s"cb-$runId-$w-$i"
          val value = s"v-$w-$i"
          for {
            ok <- client.set(key, value)
            got <- client.get(key)
            _ <- IO {
              assert(ok, s"SET returned false for $key")
              assertEquals(got, Some(value), s"GET mismatch for $key")
            }
          } yield ()
        }
      }
      val refresher = (0 until 5).toList.traverse_ { _ =>
        cluster.refresh(false).attempt.flatMap {
          case Right(_) => IO.unit
          case Left(e)  => IO.raiseError(new AssertionError(s"refresh failed against the real cluster: $e"))
        }
      }
      (workers :+ refresher).parSequence.timeoutTo(
        90.seconds,
        deadlock("real-cluster workload hung")
      )
    }
  }
}
