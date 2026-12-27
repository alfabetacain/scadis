package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.codec.Codec
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import munit.CatsEffectSuite
import munit.ScalaCheckEffectSuite
import org.scalacheck.Gen
import org.scalacheck.Test
import org.scalacheck.effect.PropF
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.duration.*

/**
 * Property-based and comparison tests for the production [[Cluster]] /
 * [[ClusterClient]] implementation, using the obviously-correct [[ClusterSimple]]
 * reference implementation as the baseline.
 *
 * Test strategy:
 *   - Comparison properties run the SAME generated operation sequence against
 *     both implementations (on separate, UUID-namespaced key ranges) and assert
 *     identical results. Exceptions are normalized to (class, message) pairs so
 *     error behavior is compared as values, not by reference equality.
 *   - Hash/slot properties validate [[Cluster.keyToSlot]] against an independent
 *     table-driven CRC16 reference and against a real Redis Cluster's own slot
 *     assignment (CLUSTER SLOTS ranges + MOVED directives).
 *   - Stress tests assert schedule-independent invariants (every acknowledged
 *     SET is visible to later GETs, no operation is lost or stranded) and use
 *     timeouts purely as hang detectors — never timing-dependent sleeps.
 *
 * Determinism notes:
 *   - Every generated key is namespaced with a per-instance UUID; concurrent
 *     writers only touch keys that are distinct by construction.
 *   - The container wait strategy only guarantees replica resyncs, so every
 *     cluster-backed test relies on the container fixture (
 *     RedisClusterContainer.make) which blocks until convergence.
 *   - MOVED tests select keys by probing the server's actual responses instead
 *     of assuming a fixed slot layout.
 */
class ClusterPropertySuite extends CatsEffectSuite with ScalaCheckEffectSuite {

  private type TestClient = RedisClient[IO, String, String] with RawCommands[IO]

  private val clusterFixture = ResourceSuiteLocalFixture("redis-cluster", RedisClusterContainer.make())

  override def munitFixtures = List(clusterFixture)

  override def munitIOTimeout: Duration = 300.seconds

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  // Cluster-backed properties do real network round-trips (the reference client
  // opens a fresh TCP connection per operation), so 25 instances per property
  // balances coverage and runtime. Generators emit lists so that each instance
  // exercises several keys/operations.
  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(25)

  // === helpers ===============================================================

  private def clusterAddress(container: RedisClusterContainer): SocketAddress[Host] =
    SocketAddress(host"localhost", Port.fromString(container.getRedisPort().toString).get)

  /** Production client: shared Cluster state, cached connections, slot map. */
  private def prodClient(address: SocketAddress[Host]): Resource[IO, TestClient] =
    Cluster.make[IO](address, autoReconnect = false).map { cluster =>
      new RedisClientImpl[IO, String, String](new ClusterRouter(cluster, address), Codec.utf8Codec, Codec.utf8Codec)
    }

  /** Reference client: fresh connection per operation, no shared state. */
  private def simpleClient(address: SocketAddress[Host]): Resource[IO, TestClient] =
    ClusterSimple.make[IO, String, String](address, Codec.utf8Codec, Codec.utf8Codec)

  /**
   * Production client built on an explicitly managed [[Cluster]], so tests can
   * drive `refresh` directly. `RedisClientImpl` is `private[scadis]` and this
   * suite lives in the same package.
   */
  private def prodClientWithCluster(
      address: SocketAddress[Host]
  ): Resource[IO, (Cluster[IO], TestClient)] =
    Cluster.make[IO](address, autoReconnect = false).map { cluster =>
      val client = new RedisClientImpl[IO, String, String](new ClusterRouter(cluster, address), Codec.utf8Codec, Codec.utf8Codec)
      (cluster: Cluster[IO], client)
    }

  /** One-shot connection to a specific node (used for probes and direct checks). */
  private def directConnection[A](address: SocketAddress[Host])(f: Connection[IO] => IO[A]): IO[A] =
    Connection.make[IO](Network[IO].connect(address), autoReconnect = false).use(f)

  private def bs(s: String): Value.RBulkString =
    Value.RBulkString(s.getBytes(StandardCharsets.UTF_8))

  /** Total, deterministic, binary-safe rendering of a RESP value for comparisons. */
  private def renderValue(v: Value): String = v match {
    case Value.RNull              => "null"
    case Value.RString(s)         => s"str($s)"
    case Value.RLong(n)           => s"long($n)"
    case Value.RBulkString(bytes) => s"bulk(${bytes.map(b => f"$b%02x").mkString})"
    case Value.RError(msg)        => s"err($msg)"
    case Value.RArray(elems)      => elems.map(renderValue).mkString("[", ",", "]")
  }

  /** Normalize an outcome so successes and failures can be compared as values. */
  private def normalizeValue(r: Either[Throwable, Value]): Either[(String, String), String] = r match {
    case Left(err) => Left((err.getClass.getName, String.valueOf(err.getMessage)))
    case Right(v)  => Right(renderValue(v))
  }

  private def nodeAddress(node: Cluster.Node): IO[SocketAddress[Host]] =
    node.host match {
      case Some(h) =>
        Async[IO].fromOption(
          SocketAddress.fromString(s"${h.toString}:${node.port}"),
          new AssertionError(s"could not parse announced node address ${h.toString}:${node.port}")
        )
      case None =>
        IO.raiseError(new AssertionError(s"node ${node.nodeId} announced no host"))
    }

  // === cluster slots ==========================================================
  // The container fixture (RedisClusterContainer.make) already blocks until the
  // cluster has fully converged (cluster_state:ok on every master, all 16384
  // slots assigned, two consecutive stable probes). These helpers are one-shot
  // fetches for tests that need the slot map; no readiness polling is needed.

  /** One-shot CLUSTER SLOTS fetch from the main node. */
  private def fetchSlots(address: SocketAddress[Host]): IO[List[Cluster.Slot]] =
    directConnection(address) { conn =>
      conn.send(NonEmptyList.of(bs("CLUSTER"), bs("SLOTS"))).map {
        case Value.RArray(elems) =>
          elems.mapFilter(e => Option(e).collect { case arr: Value.RArray => arr }.flatMap(Cluster.parseSlot))
        case _ => List.empty
      }
    }

  // === key probing ============================================================

  /**
   * Scan candidate keys until one is (or is not) served by the node at
   * `address`, judged by the server's actual responses. Deterministic: the
   * choice is driven by observed MOVED/RNull responses, not by timing or by
   * assuming a fixed slot layout.
   */
  private def probeKeyOwnership(
      address: SocketAddress[Host],
      runId: String,
      wantMoved: Boolean
  ): IO[(String, Option[ClusterClient.Moved])] = {
    def loop(i: Int): IO[(String, Option[ClusterClient.Moved])] = {
      if (i >= 200)
        IO.raiseError(new AssertionError(s"no key with moved=$wantMoved found after 200 candidates (runId=$runId)"))
      else {
        val key = s"$runId-probe-$i"
        directConnection(address)(_.send(NonEmptyList.of(bs("GET"), bs(key)))).flatMap {
          case ClusterClient.MovedMatch(moved) =>
            if (wantMoved) IO.pure((key, Some(moved))) else loop(i + 1)
          case Value.RNull =>
            if (wantMoved) loop(i + 1) else IO.pure((key, None))
          case _: Value.RBulkString =>
            if (wantMoved) loop(i + 1) else IO.pure((key, None))
          case _ =>
            // Unexpected response (e.g. CLUSTERDOWN while converging) — skip.
            loop(i + 1)
        }
      }
    }
    loop(0)
  }

  /** Find `count` keys that map to pairwise-distinct slots according to keyToSlot. */
  private def findKeysWithDistinctSlots(prefix: String, count: Int): IO[List[String]] = {
    def loop(i: Int, acc: List[String]): IO[List[String]] = {
      if (acc.size >= count) IO.pure(acc.reverse)
      else if (i > 10000) IO.raiseError(new AssertionError(s"could not find $count keys with distinct slots"))
      else {
        val key  = s"$prefix-$i"
        val slot = Cluster.keyToSlot(key.getBytes(StandardCharsets.UTF_8))
        if (acc.exists(k => Cluster.keyToSlot(k.getBytes(StandardCharsets.UTF_8)) == slot)) loop(i + 1, acc)
        else loop(i + 1, key :: acc)
      }
    }
    loop(0, List.empty)
  }

  // === independent CRC16 reference =============================================

  /**
   * Independent, table-driven CRC-16/CCITT-FALSE (poly 0x1021, init 0x0000)
   * reference implementation. Deliberately different code from the bit-by-bit
   * [[Cluster.crc16]] so the property test compares two independent
   * implementations. Verified against binascii.crc_hqx and the standard check
   * vector crc16("123456789") = 0x31C3.
   */
  private object ReferenceCrc16 {
    private val table: Array[Int] = {
      val t = new Array[Int](256)
      var i = 0
      while (i < 256) {
        var crc = i << 8
        var bit = 0
        while (bit < 8) {
          crc = if ((crc & 0x8000) != 0) (crc << 1) ^ 0x1021 else crc << 1
          crc = crc & 0xffff
          bit += 1
        }
        t(i) = crc
        i += 1
      }
      t
    }

    def crc16(bytes: Array[Byte]): Int = {
      var crc = 0
      var i   = 0
      while (i < bytes.length) {
        crc = ((crc << 8) & 0xffff) ^ table(((crc >> 8) ^ (bytes(i) & 0xff)) & 0xff)
        i += 1
      }
      crc
    }
  }

  // === operation model for comparison tests ====================================

  private enum Op {
    case OpSet(key: String, value: String)
    case OpGet(key: String)
    case OpDel(key: String)
    case OpIncr(key: String)
    case OpMGet(key1: String, key2: String)
    case OpPing
    case OpEcho(payload: String)
  }

  private enum OpResult {
    case SetR(ok: Boolean)
    case GetR(value: Option[String])
    case PingR(value: String)
    case RawR(rendered: String)
  }

  private type Comparable = Either[(String, String), OpResult]

  private def normalize(r: Either[Throwable, OpResult]): Comparable = r match {
    case Left(err) => Left((err.getClass.getName, String.valueOf(err.getMessage)))
    case Right(v)  => Right(v)
  }

  private def interpret(client: TestClient, prefix: String, op: Op): IO[OpResult] =
    op match {
      case Op.OpSet(k, v) => client.set(prefix + k, v).map(OpResult.SetR(_))
      case Op.OpGet(k)    => client.get(prefix + k).map(OpResult.GetR(_))
      case Op.OpPing      => client.ping().map(OpResult.PingR(_))
      case Op.OpDel(k) =>
        client.raw(NonEmptyList.of(bs("DEL"), bs(prefix + k))).map(v => OpResult.RawR(renderValue(v)))
      case Op.OpIncr(k) =>
        client.raw(NonEmptyList.of(bs("INCR"), bs(prefix + k))).map(v => OpResult.RawR(renderValue(v)))
      case Op.OpMGet(k1, k2) =>
        client.raw(NonEmptyList.of(bs("MGET"), bs(prefix + k1), bs(prefix + k2))).map(v => OpResult.RawR(renderValue(v)))
      case Op.OpEcho(p) =>
        client.raw(NonEmptyList.of(bs("ECHO"), bs(p))).map(v => OpResult.RawR(renderValue(v)))
    }

  /** Run a sequence, capturing per-op outcomes (including failures) as values. */
  private def runSequence(
      client: TestClient,
      prefix: String,
      ops: List[Op]
  ): IO[List[Comparable]] =
    ops.traverse(op => interpret(client, prefix, op).attempt.map(normalize))

  // === generators ==============================================================

  /** Small key pool so generated sequences contain interactions (a Get may hit
    * a key written by an earlier Set in the same sequence). */
  private val genKey: Gen[String] = Gen.oneOf("aa", "bb", "cc")

  private val genValue: Gen[String] = Gen.alphaNumStr

  private val genOp: Gen[Op] = Gen.frequency(
    3 -> genKey.flatMap(k => genValue.map(v => Op.OpSet(k, v))),
    3 -> genKey.map(Op.OpGet(_)),
    1 -> genKey.map(Op.OpDel(_)),
    2 -> genKey.map(Op.OpIncr(_)),
    1 -> (for {
      k1 <- genKey
      k2 <- genKey
    } yield Op.OpMGet(k1, k2)),
    1 -> Gen.const(Op.OpPing),
    2 -> genValue.map(Op.OpEcho(_))
  )

  private val genOps: Gen[List[Op]] =
    Gen.choose(1, 8).flatMap(n => Gen.listOfN(n, genOp))

  /** Keys without hash tags — see the hash-tag characterization test below for
    * why `{`/`}` are excluded here. */
  private val genPlainKey: Gen[String] = Gen.frequency(
    4 -> Gen.alphaNumStr.suchThat(_.nonEmpty),
    2 -> Gen.choose(1, 24).flatMap(n => Gen.listOfN(n, Gen.alphaNumChar)).map(_.mkString),
    1 -> Gen
      .choose(1, 16)
      .flatMap(n => Gen.listOfN(n, Gen.choose(33, 126).map(_.toChar)))
      .map(_.mkString)
      .suchThat(s => !s.contains('{') && !s.contains('}')),
    1 -> Gen.oneOf(
      "foo",
      "bar",
      "hello",
      "world",
      "123456789",
      "key:with:colons",
      "key-with-dashes",
      "a",
      "zz",
      "日本語",
      "∞"
    )
  )

  // === pure hash properties ====================================================

  test("keyToSlot: known answers match Redis CLUSTER KEYSLOT and the CRC16 check vector") {
    // Verified against a real Redis 6.2 cluster (CLUSTER KEYSLOT) and the
    // CRC-16/CCITT-FALSE check vector crc16("123456789") = 0x31C3.
    val expectedSlots = List(
      "foo"       -> 12182,
      "bar"       -> 5061,
      "hello"     -> 866,
      "123456789" -> 12739,
      ""          -> 0
    )
    expectedSlots.foreach { case (key, slot) =>
      assertEquals(Cluster.keyToSlot(key.getBytes(StandardCharsets.UTF_8)), slot, s"keyToSlot('$key')")
    }
    assertEquals(Cluster.crc16("123456789".getBytes(StandardCharsets.UTF_8)), 0x31c3, "crc16 check vector")
  }

  test("property: keyToSlot is deterministic, always in range 0-16383, and matches an independent CRC16 reference") {
    val genBytes: Gen[Array[Byte]] =
      Gen.choose(0, 64).flatMap(n => Gen.listOfN(n, Gen.choose(0, 255).map(_.toByte))).map(_.toArray)
    val genKeyLists: Gen[List[Array[Byte]]] =
      Gen.choose(1, 10).flatMap(n => Gen.listOfN(n, genBytes))

    PropF.forAllF(genKeyLists) { keys =>
      IO {
        keys.foreach { k =>
          val slot = Cluster.keyToSlot(k)
          assert(slot >= 0 && slot < Cluster.HashSlotCount, s"slot $slot out of range for key ${k.toList}")
          assertEquals(slot, Cluster.keyToSlot(k), s"keyToSlot not deterministic for ${k.toList}")
          assertEquals(
            Cluster.crc16(k),
            ReferenceCrc16.crc16(k),
            s"crc16 disagrees with independent reference for ${k.toList}"
          )
          // keyToSlot applies hash-tag extraction before CRC16.
          // The reference must do the same.
          val tagExtracted = Cluster.hashTag(k)
          assertEquals(
            slot,
            ReferenceCrc16.crc16(tagExtracted) % Cluster.HashSlotCount,
            s"keyToSlot disagrees with independent reference for ${k.toList} (tag-extraction: ${tagExtracted.toList})"
          )
        }
      }
    }
  }

  // === hash properties against the real cluster =================================

  test("property: keyToSlot agrees with Redis Cluster's own slot assignment and MOVED directives") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    val genKeys: Gen[List[String]] =
      Gen.choose(1, 4).flatMap(n => Gen.listOfN(n, genPlainKey))

    PropF.forAllF(genKeys) { keys =>
      for {
        slots <- fetchSlots(address)
        masters = slots.map(_.master).distinctBy(_.nodeId)
        _ <- IO(assert(masters.size >= 2, s"expected at least 2 masters, got: $masters"))
        _ <- keys.traverse_ { key =>
          val slot = Cluster.keyToSlot(key.getBytes(StandardCharsets.UTF_8))
          for {
            owner <- Async[IO].fromOption(
              slots.find(s => slot >= s.start && slot <= s.end),
              new AssertionError(s"no CLUSTER SLOTS range covers slot $slot (key '$key')")
            )
            other <- Async[IO].fromOption(
              masters.find(_.nodeId != owner.master.nodeId),
              new AssertionError(s"no second master available for key '$key'")
            )
            ownerAddress <- nodeAddress(owner.master)
            otherAddress <- nodeAddress(other)
            ownerResult <- directConnection(ownerAddress)(_.send(NonEmptyList.of(bs("GET"), bs(key))))
            otherResult <- directConnection(otherAddress)(_.send(NonEmptyList.of(bs("GET"), bs(key))))
            _ <- IO {
              ownerResult match {
                case ClusterClient.MovedMatch(m) =>
                  fail(s"slot owner returned MOVED for key '$key' (slot $slot): $m — keyToSlot or slot parsing is wrong")
                case Value.RNull           => ()
                case _: Value.RBulkString  => ()
                case otherResponse         =>
                  fail(s"unexpected response from slot owner for key '$key': $otherResponse")
              }
              otherResult match {
                case ClusterClient.MovedMatch(m) =>
                  assertEquals(m.hash, slot, s"Redis MOVED slot for key '$key' disagrees with keyToSlot")
                  assertEquals(
                    m.port,
                    owner.master.port,
                    s"Redis MOVED target for key '$key' is not the CLUSTER SLOTS owner"
                  )
                case otherResponse =>
                  fail(s"non-owner master did not return MOVED for key '$key' (slot $slot): $otherResponse")
              }
            }
          } yield ()
        }
      } yield ()
    }
  }

  test("hash-tag keys: keyToSlot extracts {tag} substring, matching Redis CLUSTER KEYSLOT") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    val tagKey  = "foo{bar}zap"
    for {
      runId <- IO(UUID.randomUUID().toString())
      redisSlot <- directConnection(address)(_.send(NonEmptyList.of(bs("CLUSTER"), bs("KEYSLOT"), bs(tagKey)))).flatMap {
        case Value.RLong(n) => IO.pure(n.toInt)
        case other          => IO.raiseError(new AssertionError(s"unexpected CLUSTER KEYSLOT response: $other"))
      }
      scadisSlot = Cluster.keyToSlot(tagKey.getBytes(StandardCharsets.UTF_8))
      tagSlot    = Cluster.keyToSlot("bar".getBytes(StandardCharsets.UTF_8))
      _ <- IO {
        assertEquals(redisSlot, tagSlot, "Redis should hash only the {bar} substring for 'foo{bar}zap'")
        assertEquals(
          scadisSlot,
          redisSlot,
          s"keyToSlot('$tagKey') = $scadisSlot should match Redis slot $redisSlot (hash-tag support)"
        )
      }
      // End-to-end: both clients must return identical, correct results.
      // With hash-tag support, the production client routes directly to the
      // correct node — no MOVED round trip needed.
      key = s"$runId-$tagKey"
      prodResult <- prodClient(address).use { c =>
        for {
          ok  <- c.set(key, "tag-value")
          got <- c.get(key)
        } yield (ok, got)
      }
      simpleResult <- simpleClient(address).use { c =>
        for {
          ok  <- c.set(key, "tag-value")
          got <- c.get(key)
        } yield (ok, got)
      }
      _ <- IO {
        assertEquals(prodResult._1, simpleResult._1, "SET of hash-tag key diverged between clients")
        assertEquals(prodResult._2, simpleResult._2, "GET of hash-tag key diverged between clients")
        assert(prodResult._1, "production SET of hash-tag key failed")
        assertEquals(prodResult._2, Some("tag-value"), "production GET of hash-tag key returned wrong value")
      }
    } yield ()
  }

  // === roundtrip properties ======================================================

  test("property: set-then-get roundtrip on the production client returns correct values") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    val genPairs: Gen[List[(String, String)]] =
      Gen.choose(1, 8).flatMap(n =>
        Gen.listOfN(n, for {
          k <- Gen.alphaNumStr
          v <- Gen.alphaNumStr
        } yield (k, v))
      )

    PropF.forAllF(genPairs) { pairs =>
      prodClient(address).use { client =>
        val runId = UUID.randomUUID().toString()
        // Distinct keys by construction (index suffix), so concurrent SETs have
        // a deterministic final state regardless of scheduling.
        val keyed = pairs.zipWithIndex.map { case ((_, v), i) => (s"$runId-k$i", v) }
        for {
          sets <- keyed.parTraverse { case (k, v) => client.set(k, v) }
          gets <- keyed.parTraverse { case (k, _) => client.get(k) }
          _ <- IO {
            assert(sets.forall(identity), s"some SETs failed: $sets")
            assertEquals(gets, keyed.map { case (_, v) => Some(v) }, "roundtrip mismatch")
          }
        } yield ()
      }
    }
  }

  test("set-then-get roundtrip exercises every master, and both implementations see each other's writes") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    for {
      slots <- fetchSlots(address)
      runId <- IO(UUID.randomUUID().toString())
      masters = slots.map(_.master).distinctBy(_.nodeId)
      _ <- IO(assert(masters.size >= 2, s"expected at least 2 masters, got: $masters"))
      // For each master, deterministically find a key whose keyToSlot falls in
      // one of that master's CLUSTER SLOTS ranges.
      keys <- masters.traverse { m =>
        val ranges = slots.filter(_.master.nodeId == m.nodeId).map(s => (s.start, s.end))
        def scan(i: Int): IO[String] = {
          if (i > 10000)
            IO.raiseError(new AssertionError(s"no key mapping to master port ${m.port} found after 10000 candidates"))
          else {
            val key  = s"$runId-m${m.port}-$i"
            val slot = Cluster.keyToSlot(key.getBytes(StandardCharsets.UTF_8))
            if (ranges.exists { case (start, end) => slot >= start && slot <= end }) IO.pure(key)
            else scan(i + 1)
          }
        }
        scan(0)
      }
      expected = keys.map(k => (k, s"value-for-$k"))
      _ <- prodClient(address).use { client =>
        for {
          sets <- expected.traverse { case (k, v) => client.set(k, v) }
          gets <- expected.traverse { case (k, _) => client.get(k) }
          _ <- IO {
            assert(sets.forall(identity), s"production SET failed on some master: $sets")
            assertEquals(gets, expected.map { case (_, v) => Some(v) }, "production roundtrip mismatch")
          }
        } yield ()
      }
      // Cross-implementation visibility: the reference client reads what the
      // production client wrote, and vice versa.
      seenBySimple <- simpleClient(address).use { client =>
        expected.traverse { case (k, _) => client.get(k) }
      }
      _ <- IO(
        assertEquals(seenBySimple, expected.map { case (_, v) => Some(v) }, "reference client cannot see production writes")
      )
      simpleWrites = keys.map(k => (s"simple-$k", s"simple-value-$k"))
      _ <- simpleClient(address).use { client =>
        simpleWrites.traverse_ { case (k, v) => client.set(k, v) }
      }
      seenByProd <- prodClient(address).use { client =>
        simpleWrites.traverse { case (k, _) => client.get(k) }
      }
      _ <- IO(
        assertEquals(seenByProd, simpleWrites.map { case (_, v) => Some(v) }, "production client cannot see reference writes")
      )
    } yield ()
  }

  test("SCAN fans out to all masters and returns keys from every node") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    for {
      slots <- fetchSlots(address)
      runId <- IO(UUID.randomUUID().toString())
      masters = slots.map(_.master).distinctBy(_.nodeId)
      _ <- IO(assert(masters.size >= 2, s"expected at least 2 masters, got: $masters"))
      // Find one key per master
      keys <- masters.traverse { m =>
        val ranges = slots.filter(_.master.nodeId == m.nodeId).map(s => (s.start, s.end))
        def findKey(i: Int): IO[String] = {
          if (i > 10000)
            IO.raiseError(new AssertionError(s"no key for master port ${m.port} after 10000 tries"))
          else {
            val key  = s"$runId-scan-m${m.port}-$i"
            val slot = Cluster.keyToSlot(key.getBytes(StandardCharsets.UTF_8))
            if (ranges.exists { case (start, end) => slot >= start && slot <= end }) IO.pure(key)
            else findKey(i + 1)
          }
        }
        findKey(0)
      }
      _ <- prodClient(address).use { client =>
        keys.traverse_(k => client.set(k, "value"))
      }
      // SCAN with MATCH pattern should find all keys across all masters
      found <- prodClient(address).use { client =>
        client.scan(ScanOptions(matchPattern = Some(s"$runId-scan-*"))).compile.toList
      }
    } yield {
      assertEquals(found.toSet, keys.toSet, "SCAN should find keys on all masters via fan-out")
    }
  }

  test("property: concurrent readers and writers on a shared production client never lose data") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    val genValues: Gen[List[String]] =
      Gen.choose(2, 10).flatMap(n => Gen.listOfN(n, Gen.alphaNumStr))

    PropF.forAllF(genValues) { values =>
      prodClient(address).use { client =>
        val runId = UUID.randomUUID().toString()
        // Distinct keys by construction (index suffix), so the final state is
        // deterministic regardless of scheduling.
        val keyed = values.zipWithIndex.map { case (v, i) => (s"$runId-k$i", v) }
        val half  = keyed.size / 2
        val preKeyed = keyed.take(half)
        val newKeyed = keyed.drop(half)
        for {
          _ <- preKeyed.traverse_ { case (k, v) => client.set(k, v) }
          pair <- (
            newKeyed.parTraverse { case (k, v) => client.set(k, v) },
            preKeyed.parTraverse { case (k, _) => client.get(k) }
          ).parTupled
          finalGets <- keyed.parTraverse { case (k, _) => client.get(k) }
          _ <- IO {
            assert(pair._1.forall(identity), s"concurrent SETs failed: ${pair._1}")
            assertEquals(pair._2, preKeyed.map { case (_, v) => Some(v) }, "concurrent readers saw wrong values")
            assertEquals(finalGets, keyed.map { case (_, v) => Some(v) }, "data lost under concurrency")
          }
        } yield ()
      }
    }
  }

  // === comparison: identical operation sequences =================================

  test("property: production and reference clients produce identical results for the same operation sequence") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)

    PropF.forAllF(genOps) { ops =>
      val runId = UUID.randomUUID().toString()
      for {
        prodResults <- prodClient(address).use { client =>
          runSequence(client, s"$runId-p-", ops)
        }
        simpleResults <- simpleClient(address).use { client =>
          runSequence(client, s"$runId-s-", ops)
        }
        _ <- IO(
          assertEquals(prodResults, simpleResults, s"divergence between Cluster and ClusterSimple for ops: $ops")
        )
      } yield ()
    }
  }

  // === comparison: MOVED redirects ================================================

  private case class MovedScriptResult(
      setRaw: Value,
      getRaw: Value,
      getTyped: Option[String],
      localRaw: Value,
      localTyped: Option[String]
  )

  /** Same script against either client. `movedKey` is not served by the main
    * node (proven by probe), so every raw() call must follow a MOVED redirect;
    * `localKey` is served by the main node (no redirect baseline). */
  private def movedScript(
      client: TestClient,
      movedKey: String,
      localKey: String
  ): IO[MovedScriptResult] =
    for {
      setRaw     <- client.raw(NonEmptyList.of(bs("SET"), bs(movedKey), bs("moved-value")))
      getRaw     <- client.raw(NonEmptyList.of(bs("GET"), bs(movedKey)))
      getTyped   <- client.get(movedKey)
      localRaw   <- client.raw(NonEmptyList.of(bs("GET"), bs(localKey)))
      localTyped <- client.get(localKey)
    } yield MovedScriptResult(setRaw, getRaw, getTyped, localRaw, localTyped)

  test("comparison: MOVED redirect behavior is identical between Cluster and ClusterSimple") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    for {
      slots <- fetchSlots(address)
      runId <- IO(UUID.randomUUID().toString())
      probedMoved <- probeKeyOwnership(address, s"$runId-moved", wantMoved = true)
      movedKey  = probedMoved._1
      movedInfo = probedMoved._2
      probedLocal <- probeKeyOwnership(address, s"$runId-local", wantMoved = false)
      localKey = probedLocal._1
      movedSlot = Cluster.keyToSlot(movedKey.getBytes(StandardCharsets.UTF_8))
      _ <- IO {
        movedInfo.foreach { m =>
          assertEquals(m.hash, movedSlot, s"MOVED hash for '$movedKey' disagrees with keyToSlot")
          slots.find(s => m.hash >= s.start && m.hash <= s.end).foreach { owner =>
            assertEquals(m.port, owner.master.port, s"MOVED target for '$movedKey' is not the CLUSTER SLOTS owner")
          }
        }
      }
      prodScript <- prodClient(address).use(c => movedScript(c, movedKey, localKey))
      simpleScript <- simpleClient(address).use(c => movedScript(c, movedKey, localKey))
      _ <- IO {
        assertEquals(prodScript.setRaw, simpleScript.setRaw, "raw SET through MOVED diverged")
        assertEquals(prodScript.setRaw, Value.RString("OK"): Value, "raw SET through MOVED must return OK")
        assertEquals(prodScript.getRaw, simpleScript.getRaw, "raw GET through MOVED diverged")
        assertEquals(prodScript.getTyped, simpleScript.getTyped, "typed GET diverged")
        assertEquals(prodScript.getTyped, Some("moved-value"), "typed GET must return the value written through MOVED")
        assertEquals(prodScript.localRaw, simpleScript.localRaw, "raw GET of main-owned key diverged")
        assertEquals(prodScript.localTyped, simpleScript.localTyped, "typed GET of main-owned key diverged")
      }
      // The value must really live on the node the MOVED redirect pointed to.
      _ <- movedInfo.traverse_ { m =>
        val host = m.host.getOrElse(fail(s"MOVED without host: $m"))
        Async[IO]
          .fromOption(
            SocketAddress.fromString(s"$host:${m.port}"),
            new AssertionError(s"could not parse MOVED target $host:${m.port}")
          )
          .flatMap { target =>
            directConnection(target)(_.send(NonEmptyList.of(bs("GET"), bs(movedKey)))).flatMap {
              case Value.RBulkString(bytes) =>
                IO(
                  assertEquals(
                    new String(bytes, StandardCharsets.UTF_8),
                    "moved-value",
                    "value not stored on the MOVED target node"
                  )
                )
              case other =>
                IO(fail(s"unexpected response from MOVED target node: $other"))
            }
          }
      }
    } yield ()
  }

  // === comparison: error handling ==================================================

  private type ClientRun = TestClient => IO[Value]

  test("comparison: error responses are identical between Cluster and ClusterSimple") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    for {
      runId <- IO(UUID.randomUUID().toString())
      // A key not owned by the main node, so key-based error paths include
      // MOVED following on both clients.
      probed <- probeKeyOwnership(address, s"$runId-err", wantMoved = true)
      movedKey = probed._1
      crossKeys <- findKeysWithDistinctSlots(s"$runId-xs", 2)
      cases: List[(String, String, ClientRun)] = List(
        (
          "unknown command",
          "unknown command",
          (c: TestClient) => c.raw(NonEmptyList.of(bs("NOSUCHCOMMAND"), bs("arg1")))
        ),
        (
          "wrong argument count",
          "wrong number of arguments",
          (c: TestClient) => c.raw(NonEmptyList.of(bs("GET")))
        ),
        (
          "INCR on non-numeric value (via MOVED)",
          "not an integer",
          (c: TestClient) =>
            c.raw(NonEmptyList.of(bs("SET"), bs(movedKey), bs("notanumber"))) *>
              c.raw(NonEmptyList.of(bs("INCR"), bs(movedKey)))
        ),
        (
          "WRONGTYPE on string key (via MOVED)",
          "WRONGTYPE",
          (c: TestClient) =>
            c.raw(NonEmptyList.of(bs("SET"), bs(movedKey), bs("str"))) *>
              c.raw(NonEmptyList.of(bs("LPUSH"), bs(movedKey), bs("x")))
        ),
        (
          "CROSSSLOT MGET",
          "CROSSSLOT",
          (c: TestClient) =>
            c.raw(NonEmptyList.of(bs("MGET"), bs(crossKeys(0)), bs(crossKeys(1))))
        )
      )
      results <- cases.traverse { case (name, fragment, run) =>
        for {
          prod   <- prodClient(address).use(c => run(c).attempt)
          simple <- simpleClient(address).use(c => run(c).attempt)
        } yield (name, fragment, prod, simple)
      }
      _ <- IO {
        results.foreach { case (name, fragment, prod, simple) =>
          val p = normalizeValue(prod)
          val s = normalizeValue(simple)
          assertEquals(p, s, s"error case '$name' diverged between Cluster and ClusterSimple")
          p match {
            case Right(rendered) =>
              assert(rendered.startsWith("err("), s"error case '$name' unexpectedly succeeded: $rendered")
              assert(rendered.contains(fragment), s"error case '$name' missing '$fragment': $rendered")
            case Left((_, msg)) =>
              // Some errors (e.g. CROSSSLOT) are raised as exceptions with a
              // clear message rather than returned as raw error values.
              assert(msg.contains(fragment), s"error case '$name' exception missing '$fragment': $msg")
          }
        }
      }
      // Typed comparisons: missing key, PING, CLIENT ID.
      prodMissing   <- prodClient(address).use(_.get(s"$runId-missing"))
      simpleMissing <- simpleClient(address).use(_.get(s"$runId-missing"))
      prodPong      <- prodClient(address).use(_.ping())
      simplePong    <- simpleClient(address).use(_.ping())
      prodId        <- prodClient(address).use(_.clientId())
      simpleId      <- simpleClient(address).use(_.clientId())
      _ <- IO {
        assertEquals(prodMissing, simpleMissing, "GET of missing key diverged")
        assertEquals(prodMissing, None, "GET of missing key must be None")
        assertEquals(prodPong, simplePong, "PING diverged")
        assertEquals(prodPong, "PONG", "PING must return PONG")
        // Client IDs legitimately differ (different connections); both must be
        // valid positive ids — behavioral equivalence, not value equality.
        assert(prodId > 0 && simpleId > 0, s"clientId must be positive on both (prod=$prodId, simple=$simpleId)")
      }
    } yield ()
  }

  test("CROSSSLOT error message is clear and actionable") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    for {
      runId <- IO(UUID.randomUUID().toString())
      crossKeys <- findKeysWithDistinctSlots(s"$runId-xs", 2)
      result <- prodClient(address).use { c =>
        c.raw(NonEmptyList.of(bs("MGET"), bs(crossKeys(0)), bs(crossKeys(1)))).attempt
      }
      _ <- IO {
        result match {
          case Left(_: CrossSlotException) => ()
          case Left(other) =>
            fail(s"Expected CrossSlotException, got ${other.getClass.getName}: ${other.getMessage}")
          case Right(v) =>
            fail(s"Expected CROSSSLOT error, got success: $v")
        }
      }
    } yield ()
  }

  // === Cluster-level properties ====================================================

  test("property: getConnectionFromHash maps any int hash to a working connection (floorMod)") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    val genHash: Gen[Int] = Gen.frequency(
      1 -> Gen.const(Int.MinValue),
      1 -> Gen.const(Int.MaxValue),
      1 -> Gen.const(-1),
      1 -> Gen.const(0),
      1 -> Gen.const(1),
      1 -> Gen.const(Cluster.HashSlotCount - 1),
      1 -> Gen.const(Cluster.HashSlotCount),
      1 -> Gen.const(-Cluster.HashSlotCount),
      3 -> Gen.choose(Int.MinValue, Int.MaxValue)
    )

    PropF.forAllF(Gen.listOfN(4, genHash)) { hashes =>
      for {
        results <- Cluster.make[IO](address, autoReconnect = false).use { cluster =>
          hashes.traverse { h =>
            cluster.getConnectionFromHash(h).attempt.flatMap {
              case Right(conn) =>
                conn.send(NonEmptyList.of(bs("PING"))).attempt.map(r => (h, r))
              case Left(err) =>
                IO.pure((h, Left(err): Either[Throwable, Value]))
            }
          }
        }
        _ <- IO {
          results.foreach { case (h, r) =>
            r match {
              case Right(Value.RString("PONG")) => ()
              case Right(other)                 => fail(s"hash $h: unexpected PING response: $other")
              case Left(err)                    => fail(s"hash $h: getConnectionFromHash failed: $err")
            }
          }
        }
      } yield ()
    }
  }

  test("getMasterConnections returns one working connection per master") {
    val redis   = clusterFixture()
    val address = clusterAddress(redis)
    for {
      slots <- fetchSlots(address)
      expectedMasters = slots.map(_.master).distinctBy(_.nodeId).size
      result <- Cluster.make[IO](address, autoReconnect = false).use { cluster =>
        cluster.getMasterConnections().flatMap { connections =>
          connections
            .traverse(_.send(NonEmptyList.of(bs("PING"))))
            .map(responses => (connections.size, responses))
        }
      }
      _ <- IO {
        assertEquals(result._1, expectedMasters, "getMasterConnections returned wrong number of connections")
        result._2.foreach {
          case Value.RString("PONG") => ()
          case other                 => fail(s"unexpected PING response from master connection: $other")
        }
      }
    } yield ()
  }

  // === stress: concurrent mixed workload, compared across implementations ==========

  private case class FiberStep(ok: Boolean, got: Option[String], incr: String, pong: String, echo: String)

  /** Deterministic per-fiber workload: each fiber only touches its own keys, so
    * every assertion holds for every possible schedule. */
  private def fiberWork(
      client: TestClient,
      ns: String,
      runId: String,
      fiber: Int,
      ops: Int
  ): IO[List[FiberStep]] =
    (0 until ops).toList.traverse { i =>
      val key        = s"$runId-$ns-$fiber-$i"
      val counterKey = s"$runId-$ns-$fiber-counter"
      for {
        ok   <- client.set(key, s"v-$fiber-$i")
        got  <- client.get(key)
        incr <- client.raw(NonEmptyList.of(bs("INCR"), bs(counterKey))).map(v => renderValue(v))
        pong <- if (i % 3 == 0) client.ping() else IO.pure("skipped")
        echo <- client.raw(NonEmptyList.of(bs("ECHO"), bs(s"e-$fiber-$i"))).map(v => renderValue(v))
      } yield FiberStep(ok, got, incr, pong, echo)
    }

  test("stress: concurrent mixed workload produces identical results on Cluster and ClusterSimple") {
    val redis      = clusterFixture()
    val address    = clusterAddress(redis)
    val fiberCount = 8
    val opsPerFiber = 15
    for {
      runId <- IO(UUID.randomUUID().toString())
      prodResults <- prodClient(address).use { client =>
        (0 until fiberCount).toList
          .parTraverse(f => fiberWork(client, "p", runId, f, opsPerFiber))
          .timeoutTo(120.seconds, IO.raiseError(new AssertionError("production client workload deadlocked")))
      }
      simpleResults <- simpleClient(address).use { client =>
        (0 until fiberCount).toList
          .parTraverse(f => fiberWork(client, "s", runId, f, opsPerFiber))
          .timeoutTo(120.seconds, IO.raiseError(new AssertionError("reference client workload deadlocked")))
      }
      _ <- IO {
        assertEquals(prodResults.size, simpleResults.size, "fiber count mismatch")
        (prodResults zip simpleResults).zipWithIndex.foreach { case ((p, s), idx) =>
          assertEquals(p, s, s"fiber $idx diverged between Cluster and ClusterSimple")
        }
      }
      // Cross-check: a fresh reference client sees every value the production
      // client wrote under concurrency.
      expected = (0 until fiberCount).toList.flatMap(f =>
        (0 until opsPerFiber).toList.map(i => (s"$runId-p-$f-$i", s"v-$f-$i"))
      )
      seen <- simpleClient(address).use { client =>
        expected.traverse { case (k, _) => client.get(k) }
      }
      _ <- IO(
        assertEquals(seen, expected.map { case (_, v) => Some(v) }, "reference client cannot see values written under concurrency")
      )
    } yield ()
  }

  // === stress: refresh() ============================================================

  test("stress: operations during and after refresh() are never dropped") {
    val redis        = clusterFixture()
    val address      = clusterAddress(redis)
    val workerCount  = 8
    val opsPerWorker = 15
    val refreshRounds = 10
    for {
      runId <- IO(UUID.randomUUID().toString())
      phaseA = (0 until 10).toList.map(i => (s"$runId-a-$i", s"v-$i"))
      workerKeys = (w: Int) => (0 until opsPerWorker).toList.map(i => (s"$runId-b-$w-$i", s"vw-$w-$i"))
      phaseB = (0 until workerCount).toList.flatMap(workerKeys)
      phaseC = (0 until 20).toList.map(i => (s"$runId-c-$i", s"vc-$i"))
      allKeys = phaseA ++ phaseB ++ phaseC
      _ <- prodClientWithCluster(address).use { case (cluster, client) =>
        for {
          // Phase A: deterministic interleave — every foreground refresh is
          // sandwiched between a write and a read of the same key.
          _ <- phaseA.traverse_ { case (k, v) =>
            for {
              ok  <- client.set(k, v)
              _   <- cluster.refresh(background = false)
              got <- client.get(k)
              _ <- IO {
                assert(ok, s"phase A SET failed for $k")
                assertEquals(got, Some(v), s"phase A GET mismatch for $k")
              }
            } yield ()
          }
          // Phase B: concurrent foreground refreshes with concurrent workers.
          // The refresher waits until the first worker op has completed, so
          // refreshes overlap with in-flight work.
          gate <- Deferred[IO, Unit]
          worker = (w: Int) => workerKeys(w).traverse_ { case (k, v) =>
            for {
              ok  <- client.set(k, v)
              got <- client.get(k)
              _ <- IO {
                assert(ok, s"phase B worker $w SET failed for $k")
                assertEquals(got, Some(v), s"phase B worker $w GET mismatch for $k")
              }
              _ <- if (w == 0) gate.complete(()).void else IO.unit
            } yield ()
          }
          refresher = gate.get *> (0 until refreshRounds).toList.traverse_(_ => cluster.refresh(background = false))
          _ <- (refresher +: (0 until workerCount).toList.map(worker)).parSequence.timeoutTo(
            120.seconds,
            IO.raiseError(new AssertionError("phase B deadlocked: a refresh or worker never completed"))
          )
          // Phase C: background (supervised) refreshes while writes are in flight.
          _ <- (0 until 3).toList.traverse_(_ => cluster.refresh(background = true))
          _ <- phaseC.traverse_ { case (k, v) =>
            client.set(k, v).flatMap(ok => IO(assert(ok, s"phase C SET failed for $k")))
          }
          // No command may be dropped: every key written in all phases must be
          // readable through the production client.
          prodGets <- allKeys.traverse { case (k, _) => client.get(k) }
          _ <- IO(
            assertEquals(prodGets, allKeys.map { case (_, v) => Some(v) }, "production client lost data across refreshes")
          )
        } yield ()
      }
      // ... and through a fresh reference client, independent of the
      // production client's connection cache.
      _ <- simpleClient(address).use { client =>
        allKeys.traverse { case (k, _) => client.get(k) }.map { gets =>
          assertEquals(gets, allKeys.map { case (_, v) => Some(v) }, "reference client cannot see data written during refreshes")
        }
      }
    } yield ()
  }
}
