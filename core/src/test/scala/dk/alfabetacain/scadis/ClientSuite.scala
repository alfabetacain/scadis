package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.codec.Codec
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import munit.CatsEffectSuite
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.annotation.nowarn
import scala.concurrent.duration.*
import scala.util.Try

class ClientSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisContainer.make())

  override def munitFixtures = List(redisFixture)

  @nowarn("msg=private default argument")
  private def randomStr(prefix: String = ""): String = prefix + "-" + UUID.randomUUID().toString()

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  @nowarn("msg=private default argument")
  private def connection(
      redis: RedisContainer,
      autoReconnect: Boolean = true,
  ): Resource[IO, RedisClientImpl[IO, String, String]] = {
    val address = SocketAddress(
      host"localhost",
      Port.fromString(redis.getRedisPort().toString).get
    )
    Connection.make[IO](
      Network[IO].connect(address),
      autoReconnect
    ).map { conn =>
      new RedisClientImpl[IO, String, String](new SingleNodeRouter(conn), Codec.utf8Codec, Codec.utf8Codec)
    }
  }

  private def asString(input: Value): Either[String, String] = {
    input match {
      case Value.RLong(value) => Right(value.toString)
      case Value.RError(value) =>
        Left(value)
      case Value.RBulkString(data) => Try(new String(data, StandardCharsets.UTF_8)).toEither.left.map(_.toString())
      case Value.RString(value)    => Right(value)
      case Value.RArray(elements) =>
        elements.map(asString).sequence[Either[String, *], String].map(_.mkString(","))
      case Value.RNull => Left("null")
    }
  }

  test("Automatic reconnects") {
    val redis = redisFixture()
    connection(redis, true).use { conn =>
      val key   = randomStr("key")
      val value = randomStr("value")
      for {
        _          <- conn.set(key, value)
        clientId   <- conn.clientId()
        _          <- assertIO(conn.killClient(NonEmptyList.of(Client.KillClientFilter.Id(clientId)), false), 1L)
        foundValue <- conn.get(key)
      } yield assertEquals(foundValue, Some(value))
    }
  }

  test("fail when not reconnecting") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("key")
      for {
        clientId   <- client.clientId()
        killResult <- assertIO(client.killClient(NonEmptyList.of(Client.KillClientFilter.Id(clientId)), false), 1L)
        foundValue <- client.get(key).attempt
      } yield assert(foundValue.isLeft, foundValue)
    }
  }

  test("get/set") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key   = randomStr("key")
      val value = randomStr("value")
      for {
        _     <- assertIO(client.get(key), None)
        _     <- client.set(key, value)
        found <- client.get(key)
      } yield assertEquals(found, Some(value))
    }
  }

  test("a thousand pings") {
    val redis = redisFixture()
    List.fill(1000)(connection(redis, false).use { client =>
      client.ping()
    }).sequence.map(ls =>
      assert(ls.forall(_ == "PONG"), ls)
    ) // .parTraverse(ls => forEach(ls)(item => expect(item == "PONG")))
  }

  test("random client close does not deadlock") {
    val redis = redisFixture()
    List.fill(20)(connection(redis, false).allocated.flatMap { case (client, closer) =>
      val key   = randomStr("key")
      val value = randomStr("value")
      val action = (for {
        _     <- assertIO(client.get(key), None)
        _     <- IO.sleep(100.milli)
        _     <- client.set(key, value)
        found <- client.get(key)
      } yield assertEquals(found, Some(value))).recoverWith {
        case _: ConnectionClosedException => IO.unit
      }
      List(action, IO.sleep(100.milli).flatMap(_ => closer).void).parSequence.map(_.head)
    }).parSequence.map(_.combineAll)
  }

  test("Sending unknown command does not break the connection") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key   = randomStr("key")
      val value = randomStr("value")
      for {
        _     <- client.raw(NonEmptyList.of(Util.toBS("UNKNOWNCOMMAND")))
        _     <- client.set(key, value)
        found <- client.get(key)
      } yield assertEquals(found, Some(value))

    }
  }

  // --- Category 1: Flag-heavy, same response shape ---

  test("SET with NX — succeeds on missing key, fails on existing") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("nx")
      for {
        first  <- client.set(key, "v1", SetOptions(condition = Some(SetCondition.NX)))
        second <- client.set(key, "v2", SetOptions(condition = Some(SetCondition.NX)))
        value  <- client.get(key)
      } yield {
        assert(first, "First SET NX should succeed")
        assert(!second, "Second SET NX should fail (key exists)")
        assertEquals(value, Some("v1"))
      }
    }
  }

  test("SET with XX — fails on missing key, succeeds on existing") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("xx")
      for {
        first  <- client.set(key, "v1", SetOptions(condition = Some(SetCondition.XX)))
        _      <- client.set(key, "v0")
        second <- client.set(key, "v2", SetOptions(condition = Some(SetCondition.XX)))
        value  <- client.get(key)
      } yield {
        assert(!first, "SET XX on missing key should fail")
        assert(second, "SET XX on existing key should succeed")
        assertEquals(value, Some("v2"))
      }
    }
  }

  test("SET with EX — sets TTL") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("ex")
      for {
        _   <- client.set(key, "v", SetOptions(ttl = Some(SetTTL.EX(100))))
        ttl <- client.ttl(key)
      } yield assert(ttl > 0 && ttl <= 100, s"TTL should be (0, 100], got $ttl")
    }
  }

  test("SET with PX — sets TTL in milliseconds") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("px")
      for {
        _   <- client.set(key, "v", SetOptions(ttl = Some(SetTTL.PX(60000))))
        ttl <- client.pTtl(key)
      } yield assert(ttl > 0 && ttl <= 60000, s"PTTL should be (0, 60000], got $ttl")
    }
  }

  test("SET with KEEPTTL — preserves existing TTL") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("keepttl")
      for {
        _       <- client.set(key, "v1", SetOptions(ttl = Some(SetTTL.EX(100))))
        ttlBefore <- client.ttl(key)
        _       <- client.set(key, "v2", SetOptions(ttl = Some(SetTTL.KEEPTTL)))
        ttlAfter <- client.ttl(key)
      } yield {
        assert(ttlBefore > 0, s"TTL before should be positive, got $ttlBefore")
        assert(ttlAfter > 0, s"TTL after KEEPTTL should be positive, got $ttlAfter")
      }
    }
  }

  test("SET with combined NX + EX") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("nxex")
      for {
        result <- client.set(key, "v", SetOptions(
          condition = Some(SetCondition.NX),
          ttl = Some(SetTTL.EX(100))
        ))
        ttl <- client.ttl(key)
      } yield {
        assert(result, "SET NX EX should succeed")
        assert(ttl > 0 && ttl <= 100, s"TTL should be (0, 100], got $ttl")
      }
    }
  }

  test("SET GET — returns old value") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("setget")
      for {
        _       <- client.set(key, "old")
        oldVal  <- client.setGet(key, "new")
        newVal  <- client.get(key)
        missing <- client.setGet(randomStr("missing"), "v")
      } yield {
        assertEquals(oldVal, Some("old"))
        assertEquals(newVal, Some("new"))
        assertEquals(missing, None)
      }
    }
  }

  test("GETEX with no options — same as GET") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("getex")
      for {
        _     <- client.set(key, "v")
        value <- client.getEx(key)
      } yield assertEquals(value, Some("v"))
    }
  }

  test("GETEX with EX — sets TTL on read") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("getex-ex")
      for {
        _     <- client.set(key, "v")
        value <- client.getEx(key, GetExOptions(expiry = Some(GetExExpiry.EX(100))))
        ttl   <- client.ttl(key)
      } yield {
        assertEquals(value, Some("v"))
        assert(ttl > 0 && ttl <= 100, s"TTL should be (0, 100], got $ttl")
      }
    }
  }

  test("GETEX with PERSIST — removes TTL") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("getex-persist")
      for {
        _       <- client.set(key, "v", SetOptions(ttl = Some(SetTTL.EX(100))))
        ttlBefore <- client.ttl(key)
        value   <- client.getEx(key, GetExOptions(expiry = Some(GetExExpiry.PERSIST)))
        ttlAfter <- client.ttl(key)
      } yield {
        assert(ttlBefore > 0, s"TTL before should be positive, got $ttlBefore")
        assertEquals(value, Some("v"))
        assertEquals(ttlAfter, -1L, "TTL should be -1 (no expiry) after PERSIST")
      }
    }
  }

  test("EXPIRE with NX — only sets TTL when key has none") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("expire-nx")
      for {
        _        <- client.set(key, "v")
        first    <- client.expire(key, 100, ExpireOptions(condition = Some(ExpireCondition.NX)))
        ttlAfterFirst <- client.ttl(key)
        second   <- client.expire(key, 200, ExpireOptions(condition = Some(ExpireCondition.NX)))
        ttlAfterSecond <- client.ttl(key)
      } yield {
        assert(first, "First EXPIRE NX should succeed (no prior TTL)")
        assert(!second, "Second EXPIRE NX should fail (TTL already set)")
        assert(ttlAfterFirst > 0, s"TTL should be set, got $ttlAfterFirst")
        assert(ttlAfterSecond > 0 && ttlAfterSecond <= 100, s"TTL should be unchanged, got $ttlAfterSecond")
      }
    }
  }

  test("EXPIRE with XX — only sets TTL when key already has one") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("expire-xx")
      for {
        _      <- client.set(key, "v")
        first  <- client.expire(key, 100, ExpireOptions(condition = Some(ExpireCondition.XX)))
        _      <- client.expire(key, 100)
        second <- client.expire(key, 200, ExpireOptions(condition = Some(ExpireCondition.XX)))
        ttl    <- client.ttl(key)
      } yield {
        assert(!first, "EXPIRE XX on key without TTL should fail")
        assert(second, "EXPIRE XX on key with TTL should succeed")
        assert(ttl > 100 && ttl <= 200, s"TTL should be updated to ~200, got $ttl")
      }
    }
  }

  test("EXPIRE with GT — only sets TTL when new value is greater") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("expire-gt")
      for {
        _      <- client.set(key, "v")
        _      <- client.expire(key, 100)
        lower  <- client.expire(key, 50, ExpireOptions(condition = Some(ExpireCondition.GT)))
        higher <- client.expire(key, 200, ExpireOptions(condition = Some(ExpireCondition.GT)))
        ttl    <- client.ttl(key)
      } yield {
        assert(!lower, "EXPIRE GT with lower value should fail")
        assert(higher, "EXPIRE GT with higher value should succeed")
        assert(ttl > 100 && ttl <= 200, s"TTL should be ~200, got $ttl")
      }
    }
  }

  test("EXPIRE with LT — only sets TTL when new value is less") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("expire-lt")
      for {
        _      <- client.set(key, "v")
        _      <- client.expire(key, 200)
        higher <- client.expire(key, 300, ExpireOptions(condition = Some(ExpireCondition.LT)))
        lower  <- client.expire(key, 100, ExpireOptions(condition = Some(ExpireCondition.LT)))
        ttl    <- client.ttl(key)
      } yield {
        assert(!higher, "EXPIRE LT with higher value should fail")
        assert(lower, "EXPIRE LT with lower value should succeed")
        assert(ttl > 0 && ttl <= 100, s"TTL should be ~100, got $ttl")
      }
    }
  }

  // --- Category 2: Response-shape variants ---

  test("LPOP with count — returns list of popped elements") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("lpop-count")
      for {
        _     <- client.lPush(key, "a")
        _     <- client.lPush(key, "b")
        _     <- client.lPush(key, "c")
        popped <- client.lPopCount(key, 2)
        remaining <- client.lLen(key)
      } yield {
        assertEquals(popped.size, 2)
        assertEquals(remaining, 1L)
      }
    }
  }

  test("LPOP with count on empty list — returns empty list") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("lpop-empty")
      for {
        popped <- client.lPopCount(key, 5)
      } yield assertEquals(popped, List.empty)
    }
  }

  test("RPOP with count — returns list of popped elements") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("rpop-count")
      for {
        _     <- client.rPush(key, "a")
        _     <- client.rPush(key, "b")
        _     <- client.rPush(key, "c")
        popped <- client.rPopCount(key, 2)
        remaining <- client.lLen(key)
      } yield {
        assertEquals(popped.size, 2)
        assertEquals(remaining, 1L)
      }
    }
  }

  test("SPOP with count — returns list of popped members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("spop-count")
      for {
        _     <- client.sAdd(key, "a")
        _     <- client.sAdd(key, "b")
        _     <- client.sAdd(key, "c")
        popped <- client.sPopCount(key, 2)
        remaining <- client.sCard(key)
      } yield {
        assertEquals(popped.size, 2)
        assertEquals(remaining, 1L)
      }
    }
  }

  test("SRANDMEMBER with count — returns list of random members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("srand-count")
      for {
        _     <- client.sAdd(key, "a")
        _     <- client.sAdd(key, "b")
        _     <- client.sAdd(key, "c")
        members <- client.sRandMemberCount(key, 2)
        card <- client.sCard(key)
      } yield {
        assertEquals(members.size, 2)
        assertEquals(card, 3L, "SRANDMEMBER should not remove elements")
      }
    }
  }

  // --- Category 3: Multi-key commands ---

  test("MGET — returns values for multiple keys") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val k1 = randomStr("mget-1")
      val k2 = randomStr("mget-2")
      val k3 = randomStr("mget-3")
      for {
        _       <- client.set(k1, "v1")
        _       <- client.set(k2, "v2")
        values  <- client.mget(NonEmptyList.of(k1, k2, k3))
      } yield {
        assertEquals(values, List(Some("v1"), Some("v2"), None))
      }
    }
  }

  test("MSET — sets multiple key-value pairs") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val k1 = randomStr("mset-1")
      val k2 = randomStr("mset-2")
      for {
        result <- client.mset(NonEmptyList.of((k1, "v1"), (k2, "v2")))
        v1     <- client.get(k1)
        v2     <- client.get(k2)
      } yield {
        assert(result, "MSET should return true")
        assertEquals(v1, Some("v1"))
        assertEquals(v2, Some("v2"))
      }
    }
  }

  test("DEL with multiple keys") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val k1 = randomStr("del-1")
      val k2 = randomStr("del-2")
      val k3 = randomStr("del-3")
      for {
        _       <- client.set(k1, "v1")
        _       <- client.set(k2, "v2")
        _       <- client.set(k3, "v3")
        deleted <- client.delMany(NonEmptyList.of(k1, k2, k3))
        e1      <- client.exists(k1)
        e2      <- client.exists(k2)
        e3      <- client.exists(k3)
      } yield {
        assertEquals(deleted, 3L)
        assert(!e1 && !e2 && !e3, "All keys should be deleted")
      }
    }
  }

  test("EXISTS with multiple keys — returns count") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val k1 = randomStr("exists-1")
      val k2 = randomStr("exists-2")
      val k3 = randomStr("exists-3")
      for {
        _     <- client.set(k1, "v1")
        _     <- client.set(k2, "v2")
        count <- client.existsMany(NonEmptyList.of(k1, k2, k3))
      } yield assertEquals(count, 2L)
    }
  }

  test("SDIFF — members in first set but not others") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val k1 = randomStr("sdiff-1")
      val k2 = randomStr("sdiff-2")
      for {
        _      <- client.sAdd(k1, "a")
        _      <- client.sAdd(k1, "b")
        _      <- client.sAdd(k1, "c")
        _      <- client.sAdd(k2, "b")
        _      <- client.sAdd(k2, "d")
        result <- client.sDiff(NonEmptyList.of(k1, k2))
      } yield {
        assertEquals(result.toSet, Set("a", "c"))
      }
    }
  }

  test("SINTER — members present in all sets") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val k1 = randomStr("sinter-1")
      val k2 = randomStr("sinter-2")
      for {
        _      <- client.sAdd(k1, "a")
        _      <- client.sAdd(k1, "b")
        _      <- client.sAdd(k1, "c")
        _      <- client.sAdd(k2, "b")
        _      <- client.sAdd(k2, "c")
        _      <- client.sAdd(k2, "d")
        result <- client.sInter(NonEmptyList.of(k1, k2))
      } yield {
        assertEquals(result.toSet, Set("b", "c"))
      }
    }
  }

  test("SUNION — members present in any set") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val k1 = randomStr("sunion-1")
      val k2 = randomStr("sunion-2")
      for {
        _      <- client.sAdd(k1, "a")
        _      <- client.sAdd(k1, "b")
        _      <- client.sAdd(k2, "c")
        _      <- client.sAdd(k2, "d")
        result <- client.sUnion(NonEmptyList.of(k1, k2))
      } yield {
        assertEquals(result.toSet, Set("a", "b", "c", "d"))
      }
    }
  }

  // --- Category 4: Float/double commands ---

  test("ZADD — adds member with score, returns true for new member") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zadd")
      for {
        first  <- client.zAdd(key, 1.5, "member1")
        second <- client.zAdd(key, 2.5, "member1")
        card   <- client.zCard(key)
      } yield {
        assert(first, "First ZADD should return true (new member)")
        assert(!second, "Second ZADD should return false (existing member)")
        assertEquals(card, 1L)
      }
    }
  }

  test("ZSCORE — returns score of member") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zscore")
      for {
        _       <- client.zAdd(key, 3.14, "pi")
        score   <- client.zScore(key, "pi")
        missing <- client.zScore(key, "nonexistent")
      } yield {
        assertEquals(score, Some(3.14))
        assertEquals(missing, None)
      }
    }
  }

  test("ZINCRBY — increments score, returns new score") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zincrby")
      for {
        _     <- client.zAdd(key, 1.0, "m")
        score <- client.zIncrBy(key, 2.5, "m")
      } yield assertEquals(score, 3.5, 0.001)
    }
  }

  test("INCRBYFLOAT — increments by double, returns new value") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("incrbyfloat")
      for {
        _     <- client.set(key, "1.5")
        value <- client.incrByFloat(key, 2.3)
      } yield assertEquals(value, 3.8, 0.001)
    }
  }

  test("HINCRBYFLOAT — increments hash field by double") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hincrbyfloat")
      for {
        _     <- client.hSet(key, "field", "1.5")
        value <- client.hIncrByFloat(key, "field", 2.3)
      } yield assertEquals(value, 3.8, 0.001)
    }
  }

  test("ZRANGE WITHSCORES — returns (member, score) pairs") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zrange-ws")
      for {
        _       <- client.zAdd(key, 1.0, "a")
        _       <- client.zAdd(key, 2.0, "b")
        _       <- client.zAdd(key, 3.0, "c")
        pairs   <- client.zRangeWithScores(key, 0, -1)
      } yield {
        assertEquals(pairs.size, 3)
        assertEquals(pairs.map(_._1).toSet, Set("a", "b", "c"))
        assert(pairs.forall { case (_, score) => score >= 1.0 && score <= 3.0 })
      }
    }
  }

  test("ZREVRANGE WITHSCORES — returns (member, score) pairs in reverse order") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zrevrange-ws")
      for {
        _       <- client.zAdd(key, 1.0, "a")
        _       <- client.zAdd(key, 2.0, "b")
        _       <- client.zAdd(key, 3.0, "c")
        pairs   <- client.zRevRangeWithScores(key, 0, -1)
      } yield {
        assertEquals(pairs.size, 3)
        assertEquals(pairs.head._1, "c", "Highest score should be first")
      }
    }
  }

  test("ZRANK WITHSCORE — returns (rank, score) pair") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zrank-ws")
      for {
        _       <- client.zAdd(key, 1.0, "a")
        _       <- client.zAdd(key, 2.0, "b")
        _       <- client.zAdd(key, 3.0, "c")
        result  <- client.zRankWithScore(key, "b")
        missing <- client.zRankWithScore(key, "nonexistent")
      } yield {
        assertEquals(result, Some((1L, 2.0)))
        assertEquals(missing, None)
      }
    }
  }

  test("ZREVRANK WITHSCORE — returns (rank, score) pair") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zrevrank-ws")
      for {
        _       <- client.zAdd(key, 1.0, "a")
        _       <- client.zAdd(key, 2.0, "b")
        _       <- client.zAdd(key, 3.0, "c")
        result  <- client.zRevRankWithScore(key, "b")
      } yield {
        assertEquals(result, Some((1L, 2.0)))
      }
    }
  }

  // --- Category 5: Variadic same-key commands ---

  test("HDEL with multiple fields") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hdel-many")
      for {
        _       <- client.hSetMany(key, NonEmptyList.of(("f1", "v1"), ("f2", "v2"), ("f3", "v3")))
        deleted <- client.hDelMany(key, NonEmptyList.of("f1", "f2"))
        remaining <- client.hLen(key)
      } yield {
        assertEquals(deleted, 2L)
        assertEquals(remaining, 1L)
      }
    }
  }

  test("HSET with multiple field-value pairs") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hset-many")
      for {
        added <- client.hSetMany(key, NonEmptyList.of(("f1", "v1"), ("f2", "v2"), ("f3", "v3")))
        len   <- client.hLen(key)
        v1    <- client.hGet(key, "f1")
        v2    <- client.hGet(key, "f2")
      } yield {
        assertEquals(added, 3L)
        assertEquals(len, 3L)
        assertEquals(v1, Some("v1"))
        assertEquals(v2, Some("v2"))
      }
    }
  }

  test("HMGET — returns values for multiple fields") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hmget")
      for {
        _       <- client.hSetMany(key, NonEmptyList.of(("f1", "v1"), ("f2", "v2")))
        values  <- client.hMget(key, NonEmptyList.of("f1", "f2", "f3"))
      } yield {
        assertEquals(values, List(Some("v1"), Some("v2"), None))
      }
    }
  }

  test("LPUSH with multiple elements") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("lpush-many")
      for {
        len <- client.lPushMany(key, NonEmptyList.of("a", "b", "c"))
      } yield assertEquals(len, 3L)
    }
  }

  test("RPUSH with multiple elements") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("rpush-many")
      for {
        len <- client.rPushMany(key, NonEmptyList.of("a", "b", "c"))
        items <- client.lRange(key, 0, -1)
      } yield {
        assertEquals(len, 3L)
        assertEquals(items, List("a", "b", "c"))
      }
    }
  }

  test("SADD with multiple members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sadd-many")
      for {
        added <- client.sAddMany(key, NonEmptyList.of("a", "b", "c"))
        card  <- client.sCard(key)
      } yield {
        assertEquals(added, 3L)
        assertEquals(card, 3L)
      }
    }
  }

  test("SREM with multiple members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("srem-many")
      for {
        _       <- client.sAddMany(key, NonEmptyList.of("a", "b", "c", "d"))
        removed <- client.sRemMany(key, NonEmptyList.of("a", "b"))
        card    <- client.sCard(key)
      } yield {
        assertEquals(removed, 2L)
        assertEquals(card, 2L)
      }
    }
  }

  test("ZREM with multiple members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zrem-many")
      for {
        _       <- client.zAdd(key, 1.0, "a")
        _       <- client.zAdd(key, 2.0, "b")
        _       <- client.zAdd(key, 3.0, "c")
        removed <- client.zRemMany(key, NonEmptyList.of("a", "b"))
        card    <- client.zCard(key)
      } yield {
        assertEquals(removed, 2L)
        assertEquals(card, 1L)
      }
    }
  }

  test("PFADD with multiple elements") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("pfadd-many")
      for {
        first  <- client.pfAddMany(key, NonEmptyList.of("a", "b", "c"))
        second <- client.pfAddMany(key, NonEmptyList.of("a", "b", "c"))
        count  <- client.pfCount(key)
      } yield {
        assert(first, "First PFADD should alter the HLL")
        assert(!second, "Second PFADD with same elements should not alter")
        assert(count > 0, s"PFCOUNT should be positive, got $count")
      }
    }
  }

  // --- Geospatial tests ---

  test("GEOADD single member") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geo")
      for {
        isNew    <- client.geoAdd(key, 13.361389, 38.115556, "Palermo")
        isNew2   <- client.geoAdd(key, 13.361389, 38.115556, "Palermo")
        position <- client.geoPos(key, NonEmptyList.of("Palermo"))
      } yield {
        assert(isNew, "First GEOADD should return true")
        assert(!isNew2, "Second GEOADD with same member should return false")
        assertEquals(position.size, 1)
        val (lon, lat) = position.head.get
        assert(Math.abs(lon - 13.361389) < 0.001, s"Longitude too far off: $lon")
        assert(Math.abs(lat - 38.115556) < 0.001, s"Latitude too far off: $lat")
      }
    }
  }

  test("GEOADD multiple members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geo-many")
      for {
        added <- client.geoAddMany(key, NonEmptyList.of(
          (13.361389, 38.115556, "Palermo"),
          (15.087269, 37.502669, "Catania")
        ))
        positions <- client.geoPos(key, NonEmptyList.of("Palermo", "Catania"))
      } yield {
        assertEquals(added, 2L)
        assertEquals(positions.size, 2)
        assert(positions.forall(_.isDefined), "Both members should have positions")
      }
    }
  }

  test("GEODIST between two members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geo-dist")
      for {
        _        <- client.geoAddMany(key, NonEmptyList.of(
          (13.361389, 38.115556, "Palermo"),
          (15.087269, 37.502669, "Catania")
        ))
        distKm   <- client.geoDist(key, "Palermo", "Catania", GeoUnit.Kilometers)
        distM    <- client.geoDist(key, "Palermo", "Catania", GeoUnit.Meters)
        distNone <- client.geoDist(key, "Palermo", "NonExistent", GeoUnit.Kilometers)
      } yield {
        // Palermo to Catania is roughly 166 km
        assert(distKm.isDefined, "Distance should be defined")
        assert(distKm.get > 150 && distKm.get < 200, s"Distance ~166km, got ${distKm.get}")
        assert(distM.isDefined, "Distance in meters should be defined")
        assert(Math.abs(distM.get - distKm.get * 1000) < 1, "Meters should be ~1000x kilometers")
        assertEquals(distNone, None)
      }
    }
  }

  test("GEOHASH returns geohash strings") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geo-hash")
      for {
        _     <- client.geoAdd(key, 13.361389, 38.115556, "Palermo")
        hashes <- client.geoHash(key, NonEmptyList.of("Palermo", "NonExistent"))
      } yield {
        assertEquals(hashes.size, 2)
        assert(hashes.head.isDefined, "Palermo should have a geohash")
        assert(hashes.head.get.nonEmpty, "Geohash should not be empty")
        assertEquals(hashes(1), None, "NonExistent should have no geohash")
      }
    }
  }

  test("GEOPOS returns coordinates") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geo-pos")
      for {
        _    <- client.geoAddMany(key, NonEmptyList.of(
          (13.361389, 38.115556, "Palermo"),
          (15.087269, 37.502669, "Catania")
        ))
        positions <- client.geoPos(key, NonEmptyList.of("Palermo", "Catania", "NonExistent"))
      } yield {
        assertEquals(positions.size, 3)
        assert(positions(0).isDefined, "Palermo should have a position")
        assert(positions(1).isDefined, "Catania should have a position")
        assertEquals(positions(2), None, "NonExistent should have no position")
      }
    }
  }

  // --- SORT tests ---

  test("SORT basic ascending") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sort")
      for {
        _      <- client.lPushMany(key, NonEmptyList.of("3", "1", "2"))
        sorted <- client.sort(key)
      } yield assertEquals(sorted, List("1", "2", "3"))
    }
  }

  test("SORT descending") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sort-desc")
      for {
        _      <- client.lPushMany(key, NonEmptyList.of("1", "3", "2"))
        sorted <- client.sort(key, SortOptions(order = SortOrder.Desc))
      } yield assertEquals(sorted, List("3", "2", "1"))
    }
  }

  test("SORT with ALPHA") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sort-alpha")
      for {
        _      <- client.lPushMany(key, NonEmptyList.of("banana", "apple", "cherry"))
        sorted <- client.sort(key, SortOptions(alpha = true))
      } yield assertEquals(sorted, List("apple", "banana", "cherry"))
    }
  }

  test("SORT with LIMIT") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sort-limit")
      for {
        _      <- client.lPushMany(key, NonEmptyList.of("5", "3", "1", "4", "2"))
        sorted <- client.sort(key, SortOptions(limit = Some((1, 2))))
      } yield assertEquals(sorted, List("2", "3"))
    }
  }

  test("SORT with STORE") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key  = randomStr("sort-store-src")
      val dest = randomStr("sort-store-dest")
      for {
        _     <- client.lPushMany(key, NonEmptyList.of("3", "1", "2"))
        count <- client.sortStore(key, dest)
        stored <- client.lRange(dest, 0, -1)
      } yield {
        assertEquals(count, 3L)
        assertEquals(stored, List("1", "2", "3"))
      }
    }
  }

  test("SORT with BY pattern") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sort-by")
      for {
        _ <- client.lPushMany(key, NonEmptyList.of("a", "b", "c"))
        _ <- client.set(s"${key}_weight_a", "3")
        _ <- client.set(s"${key}_weight_b", "1")
        _ <- client.set(s"${key}_weight_c", "2")
        sorted <- client.sort(key, SortOptions(
          by = Some(s"${key}_weight_*"),
          alpha = true
        ))
      } yield assertEquals(sorted, List("b", "c", "a"))
    }
  }

  test("SORT with GET pattern") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sort-get")
      for {
        _ <- client.lPushMany(key, NonEmptyList.of("a", "b"))
        _ <- client.set(s"${key}_name_a", "Alice")
        _ <- client.set(s"${key}_name_b", "Bob")
        names <- client.sort(key, SortOptions(
          alpha = true,
          get = List(s"${key}_name_*")
        ))
      } yield assertEquals(names, List("Alice", "Bob"))
    }
  }

  // --- Scan tests ---

  test("SCAN iterates all keys") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val prefix = randomStr("scan")
      val keys = (1 to 20).map(i => s"$prefix-$i").toList
      for {
        _      <- keys.traverse(k => client.set(k, "value"))
        found  <- client.scan(ScanOptions(matchPattern = Some(s"$prefix-*"))).compile.toList
      } yield {
        assertEquals(found.toSet, keys.toSet)
      }
    }
  }

  test("SCAN with COUNT hint") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val prefix = randomStr("scan-count")
      val keys = (1 to 50).map(i => s"$prefix-$i").toList
      for {
        _      <- keys.traverse(k => client.set(k, "value"))
        found  <- client.scan(ScanOptions(
          matchPattern = Some(s"$prefix-*"),
          count = Some(10)
        )).compile.toList
      } yield {
        assertEquals(found.toSet, keys.toSet)
      }
    }
  }

  test("SCAN empty result") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val prefix = randomStr("scan-empty")
      for {
        found <- client.scan(ScanOptions(matchPattern = Some(s"$prefix-*"))).compile.toList
      } yield assertEquals(found, List.empty)
    }
  }

  test("HSCAN iterates hash fields") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hscan")
      val fields = (1 to 20).map(i => (s"field-$i", s"value-$i")).toList
      for {
        _      <- client.hSetMany(key, NonEmptyList.fromListUnsafe(fields))
        found  <- client.hScan(key).compile.toList
      } yield {
        assertEquals(found.toSet, fields.toSet)
      }
    }
  }

  test("HSCAN with MATCH pattern") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hscan-match")
      for {
        _ <- client.hSetMany(key, NonEmptyList.of(
          ("name:first", "Alice"),
          ("name:last", "Smith"),
          ("age", "30")
        ))
        found <- client.hScan(key, ScanOptions(matchPattern = Some("name:*"))).compile.toList
      } yield {
        assertEquals(found.toSet, Set(("name:first", "Alice"), ("name:last", "Smith")))
      }
    }
  }

  test("SSCAN iterates set members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sscan")
      val members = (1 to 20).map(i => s"member-$i").toList
      for {
        _      <- client.sAddMany(key, NonEmptyList.fromListUnsafe(members))
        found  <- client.sScan(key).compile.toList
      } yield {
        assertEquals(found.toSet, members.toSet)
      }
    }
  }

  test("ZSCAN iterates sorted set with scores") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zscan")
      for {
        _ <- client.zAdd(key, 1.0, "a")
        _ <- client.zAdd(key, 2.0, "b")
        _ <- client.zAdd(key, 3.0, "c")
        found <- client.zScan(key).compile.toList
      } yield {
        assertEquals(found.toSet, Set(("a", 1.0), ("b", 2.0), ("c", 3.0)))
      }
    }
  }

  test("ZSCAN with MATCH pattern") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zscan-match")
      for {
        _ <- client.zAdd(key, 1.0, "user:1")
        _ <- client.zAdd(key, 2.0, "user:2")
        _ <- client.zAdd(key, 3.0, "post:1")
        found <- client.zScan(key, ScanOptions(matchPattern = Some("user:*"))).compile.toList
      } yield {
        assertEquals(found.toSet, Set(("user:1", 1.0), ("user:2", 2.0)))
      }
    }
  }

  // --- Quick-win command tests ---

  test("SORT_RO basic") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("sort-ro")
      for {
        _      <- client.lPushMany(key, NonEmptyList.of("3", "1", "2"))
        sorted <- client.sortRo(key)
      } yield assertEquals(sorted, List("1", "2", "3"))
    }
  }

  test("TIME returns seconds and microseconds") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      for {
        result <- client.time()
        (sec, micro) = result
      } yield {
        assert(sec > 0, s"Seconds should be positive, got $sec")
        assert(micro >= 0 && micro < 1000000, s"Microseconds should be 0-999999, got $micro")
      }
    }
  }

  test("INFO returns server info") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      for {
        full    <- client.info()
        section <- client.info(Some("server"))
      } yield {
        assert(full.nonEmpty, "INFO should return non-empty string")
        assert(full.contains("redis_version"), "INFO should contain redis_version")
        assert(section.contains("redis_version"), "INFO server should contain redis_version")
      }
    }
  }

  test("ZMSCORE returns scores for multiple members") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("zmscore")
      for {
        _      <- client.zAdd(key, 1.5, "a")
        _      <- client.zAdd(key, 2.5, "b")
        scores <- client.zmScore(key, NonEmptyList.of("a", "b", "missing"))
      } yield {
        assertEquals(scores, List(Some(1.5), Some(2.5), None))
      }
    }
  }

  test("PFMERGE merges HyperLogLogs") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val dest = randomStr("pfmerge-dest")
      val src1 = randomStr("pfmerge-src1")
      val src2 = randomStr("pfmerge-src2")
      for {
        _      <- client.pfAdd(src1, "a")
        _      <- client.pfAdd(src1, "b")
        _      <- client.pfAdd(src2, "c")
        result <- client.pfMerge(dest, NonEmptyList.of(src1, src2))
        count  <- client.pfCount(dest)
      } yield {
        assert(result, "PFMERGE should return true")
        assert(count >= 3, s"Merged HLL should have at least 3 elements, got $count")
      }
    }
  }

  test("MSETNX sets only if none exist") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("msetnx-1")
      val key2 = randomStr("msetnx-2")
      for {
        first  <- client.mSetNx(NonEmptyList.of((key1, "v1"), (key2, "v2")))
        second <- client.mSetNx(NonEmptyList.of((key1, "v1x"), (key2, "v2x")))
        v1     <- client.get(key1)
        v2     <- client.get(key2)
      } yield {
        assert(first, "First MSETNX should succeed")
        assert(!second, "Second MSETNX should fail (keys exist)")
        assertEquals(v1, Some("v1"))
        assertEquals(v2, Some("v2"))
      }
    }
  }

  test("SINTERCARD returns intersection cardinality") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("sintercard-1")
      val key2 = randomStr("sintercard-2")
      for {
        _   <- client.sAddMany(key1, NonEmptyList.of("a", "b", "c", "d"))
        _   <- client.sAddMany(key2, NonEmptyList.of("b", "c", "e"))
        card <- client.sInterCard(NonEmptyList.of(key1, key2))
      } yield assertEquals(card, 2L)
    }
  }

  test("SINTERCARD with LIMIT") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("sintercard-limit-1")
      val key2 = randomStr("sintercard-limit-2")
      for {
        _   <- client.sAddMany(key1, NonEmptyList.of("a", "b", "c", "d", "e"))
        _   <- client.sAddMany(key2, NonEmptyList.of("a", "b", "c", "d", "e"))
        card <- client.sInterCard(NonEmptyList.of(key1, key2), limit = Some(3))
      } yield assertEquals(card, 3L)
    }
  }

  test("HRANDFIELD returns a random field") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hrandfield")
      for {
        _     <- client.hSet(key, "field1", "value1")
        field <- client.hRandField(key)
        empty <- client.hRandField(randomStr("empty"))
      } yield {
        assert(field.isDefined, "HRANDFIELD should return a field")
        assertEquals(field.get, "field1")
        assertEquals(empty, None)
      }
    }
  }

  test("HRANDFIELD with count returns multiple fields") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hrandfield-count")
      for {
        _      <- client.hSetMany(key, NonEmptyList.of(("f1", "v1"), ("f2", "v2"), ("f3", "v3")))
        fields <- client.hRandFieldCount(key, 2)
      } yield {
        assertEquals(fields.size, 2)
        assert(fields.toSet.subsetOf(Set("f1", "f2", "f3")), "All fields should be from the hash")
      }
    }
  }

  test("HRANDFIELD with WITHVALUES returns field-value pairs") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("hrandfield-wv")
      for {
        _     <- client.hSetMany(key, NonEmptyList.of(("f1", "v1"), ("f2", "v2")))
        pairs <- client.hRandFieldCountWithValues(key, 2)
      } yield {
        assertEquals(pairs.size, 2)
        assert(pairs.toSet.subsetOf(Set(("f1", "v1"), ("f2", "v2"))), "Pairs should match hash contents")
      }
    }
  }

  test("COPY copies a key") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val source = randomStr("copy-src")
      val dest   = randomStr("copy-dest")
      for {
        _      <- client.set(source, "hello")
        copied <- client.copy(source, dest)
        value  <- client.get(dest)
      } yield {
        assert(copied, "COPY should return true")
        assertEquals(value, Some("hello"))
      }
    }
  }

  test("COPY with REPLACE overwrites existing key") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val source = randomStr("copy-replace-src")
      val dest   = randomStr("copy-replace-dest")
      for {
        _       <- client.set(source, "new")
        _       <- client.set(dest, "old")
        noReplace <- client.copy(source, dest)
        replaced  <- client.copy(source, dest, CopyOptions(replace = true))
        value     <- client.get(dest)
      } yield {
        assert(!noReplace, "COPY without REPLACE should fail when dest exists")
        assert(replaced, "COPY with REPLACE should succeed")
        assertEquals(value, Some("new"))
      }
    }
  }

  test("SCRIPT LOAD returns SHA1 digest") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      for {
        sha <- client.scriptLoad("return 1")
      } yield {
        assertEquals(sha.length, 40, "SHA1 should be 40 hex characters")
        assert(sha.forall(c => c.isDigit || (c >= 'a' && c <= 'f')), "SHA1 should be lowercase hex")
      }
    }
  }

  test("LCS returns longest common subsequence") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("lcs-1")
      val key2 = randomStr("lcs-2")
      for {
        _   <- client.set(key1, "ohmytext")
        _   <- client.set(key2, "mynewtext")
        lcs <- client.lcs(key1, key2)
      } yield assertEquals(lcs, "mytext")
    }
  }

  test("LCS LEN returns length of longest common subsequence") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("lcs-len-1")
      val key2 = randomStr("lcs-len-2")
      for {
        _   <- client.set(key1, "ohmytext")
        _   <- client.set(key2, "mynewtext")
        len <- client.lcsLen(key1, key2)
      } yield assertEquals(len, 6L)
    }
  }

  // --- GEOSEARCH tests ---

  test("GEOSEARCH basic radius search") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geosearch")
      for {
        _ <- client.geoAddMany(key, NonEmptyList.of(
          (13.361389, 38.115556, "Palermo"),
          (15.087269, 37.502669, "Catania")
        ))
        results <- client.geoSearch(
          key,
          GeoSearchOrigin.FromMember("Palermo"),
          GeoSearchShape.ByRadius(200, GeoUnit.Kilometers)
        )
      } yield {
        assertEquals(results.size, 2)
        assert(results.exists(_.member == "Palermo"))
        assert(results.exists(_.member == "Catania"))
      }
    }
  }

  test("GEOSEARCH with WITHDIST") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geosearch-dist")
      for {
        _ <- client.geoAddMany(key, NonEmptyList.of(
          (13.361389, 38.115556, "Palermo"),
          (15.087269, 37.502669, "Catania")
        ))
        results <- client.geoSearch(
          key,
          GeoSearchOrigin.FromMember("Palermo"),
          GeoSearchShape.ByRadius(200, GeoUnit.Kilometers),
          GeoSearchOptions(withDist = true)
        )
      } yield {
        assertEquals(results.size, 2)
        val palermo = results.find(_.member == "Palermo").get
        val catania = results.find(_.member == "Catania").get
        assert(palermo.dist.exists(_ < 1), "Palermo dist from itself should be ~0")
        assert(catania.dist.exists(d => d > 150 && d < 200), s"Catania dist should be ~166km, got ${catania.dist}")
      }
    }
  }

  test("GEOSEARCH with WITHCOORD") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geosearch-coord")
      for {
        _ <- client.geoAdd(key, 13.361389, 38.115556, "Palermo")
        results <- client.geoSearch(
          key,
          GeoSearchOrigin.FromLonLat(13.361389, 38.115556),
          GeoSearchShape.ByRadius(10, GeoUnit.Kilometers),
          GeoSearchOptions(withCoord = true)
        )
      } yield {
        assertEquals(results.size, 1)
        val r = results.head
        assertEquals(r.member, "Palermo")
        assert(r.coords.isDefined, "Should have coords")
        val (lon, lat) = r.coords.get
        assert(Math.abs(lon - 13.361389) < 0.01, s"Lon too far off: $lon")
        assert(Math.abs(lat - 38.115556) < 0.01, s"Lat too far off: $lat")
      }
    }
  }

  test("GEOSEARCH with COUNT and order") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key = randomStr("geosearch-count")
      for {
        _ <- client.geoAddMany(key, NonEmptyList.of(
          (13.361389, 38.115556, "Palermo"),
          (15.087269, 37.502669, "Catania"),
          (12.315515, 41.895466, "Rome")
        ))
        results <- client.geoSearch(
          key,
          GeoSearchOrigin.FromLonLat(13.361389, 38.115556),
          GeoSearchShape.ByRadius(500, GeoUnit.Kilometers),
          GeoSearchOptions(order = Some(SortOrder.Asc), count = Some(2))
        )
      } yield {
        assertEquals(results.size, 2)
        assertEquals(results.head.member, "Palermo")
      }
    }
  }

  test("GEOSEARCHSTORE stores results") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val src  = randomStr("geosearchstore-src")
      val dest = randomStr("geosearchstore-dest")
      for {
        _ <- client.geoAddMany(src, NonEmptyList.of(
          (13.361389, 38.115556, "Palermo"),
          (15.087269, 37.502669, "Catania")
        ))
        count <- client.geoSearchStore(
          dest,
          src,
          GeoSearchOrigin.FromMember("Palermo"),
          GeoSearchShape.ByRadius(200, GeoUnit.Kilometers)
        )
        members <- client.zRange(dest, 0, -1)
      } yield {
        assertEquals(count, 2L)
        assertEquals(members.toSet, Set("Palermo", "Catania"))
      }
    }
  }

  // --- ZINTER/ZUNION/ZDIFF tests ---

  test("ZINTER returns intersection") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("zinter-1")
      val key2 = randomStr("zinter-2")
      for {
        _ <- client.zAdd(key1, 1.0, "a")
        _ <- client.zAdd(key1, 2.0, "b")
        _ <- client.zAdd(key1, 3.0, "c")
        _ <- client.zAdd(key2, 1.0, "b")
        _ <- client.zAdd(key2, 2.0, "c")
        _ <- client.zAdd(key2, 3.0, "d")
        result <- client.zInter(NonEmptyList.of(key1, key2))
      } yield assertEquals(result.toSet, Set("b", "c"))
    }
  }

  test("ZINTER with WITHSCORES") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("zinter-scores-1")
      val key2 = randomStr("zinter-scores-2")
      for {
        _ <- client.zAdd(key1, 1.0, "a")
        _ <- client.zAdd(key1, 2.0, "b")
        _ <- client.zAdd(key2, 3.0, "a")
        _ <- client.zAdd(key2, 4.0, "b")
        result <- client.zInterWithScores(NonEmptyList.of(key1, key2))
      } yield {
        // Default AGGREGATE is SUM: a=1+3=4, b=2+4=6
        assertEquals(result.toSet, Set(("a", 4.0), ("b", 6.0)))
      }
    }
  }

  test("ZINTER with WEIGHTS and AGGREGATE") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("zinter-weights-1")
      val key2 = randomStr("zinter-weights-2")
      for {
        _ <- client.zAdd(key1, 1.0, "a")
        _ <- client.zAdd(key2, 2.0, "a")
        result <- client.zInterWithScores(
          NonEmptyList.of(key1, key2),
          ZAggregateOptions(
            weights = Some(List(2.0, 3.0)),
            aggregate = Some(ZAggregate.Max)
          )
        )
      } yield {
        // a: max(1*2, 2*3) = max(2, 6) = 6
        assertEquals(result, List(("a", 6.0)))
      }
    }
  }

  test("ZUNION returns union") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("zunion-1")
      val key2 = randomStr("zunion-2")
      for {
        _ <- client.zAdd(key1, 1.0, "a")
        _ <- client.zAdd(key1, 2.0, "b")
        _ <- client.zAdd(key2, 3.0, "c")
        result <- client.zUnion(NonEmptyList.of(key1, key2))
      } yield assertEquals(result.toSet, Set("a", "b", "c"))
    }
  }

  test("ZUNION with WITHSCORES sums scores") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("zunion-scores-1")
      val key2 = randomStr("zunion-scores-2")
      for {
        _ <- client.zAdd(key1, 1.0, "a")
        _ <- client.zAdd(key2, 2.0, "a")
        _ <- client.zAdd(key2, 3.0, "b")
        result <- client.zUnionWithScores(NonEmptyList.of(key1, key2))
      } yield {
        assertEquals(result.toSet, Set(("a", 3.0), ("b", 3.0)))
      }
    }
  }

  test("ZDIFF returns difference") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("zdiff-1")
      val key2 = randomStr("zdiff-2")
      for {
        _ <- client.zAdd(key1, 1.0, "a")
        _ <- client.zAdd(key1, 2.0, "b")
        _ <- client.zAdd(key1, 3.0, "c")
        _ <- client.zAdd(key2, 1.0, "b")
        result <- client.zDiff(NonEmptyList.of(key1, key2))
      } yield assertEquals(result.toSet, Set("a", "c"))
    }
  }

  test("ZDIFF with WITHSCORES") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val key1 = randomStr("zdiff-scores-1")
      val key2 = randomStr("zdiff-scores-2")
      for {
        _ <- client.zAdd(key1, 1.0, "a")
        _ <- client.zAdd(key1, 2.0, "b")
        _ <- client.zAdd(key2, 5.0, "b")
        result <- client.zDiffWithScores(NonEmptyList.of(key1, key2))
      } yield assertEquals(result, List(("a", 1.0)))
    }
  }

  test("ZRANGESTORE copies range to destination") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      val src  = randomStr("zrangestore-src")
      val dest = randomStr("zrangestore-dest")
      for {
        _ <- client.zAdd(src, 1.0, "a")
        _ <- client.zAdd(src, 2.0, "b")
        _ <- client.zAdd(src, 3.0, "c")
        count <- client.zRangeStore(dest, src, 0, 1)
        members <- client.zRange(dest, 0, -1)
      } yield {
        assertEquals(count, 2L)
        assertEquals(members, List("a", "b"))
      }
    }
  }

  // --- CONFIG tests ---

  test("CONFIG GET returns parameter values") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      for {
        pairs <- client.configGet(NonEmptyList.of("maxmemory", "timeout"))
      } yield {
        assert(pairs.exists(_._1 == "maxmemory"), "Should contain maxmemory")
        assert(pairs.exists(_._1 == "timeout"), "Should contain timeout")
      }
    }
  }

  test("CONFIG SET and GET roundtrip") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      for {
        _     <- client.configSet(NonEmptyList.of(("maxmemory", "100mb")))
        pairs <- client.configGet(NonEmptyList.of("maxmemory"))
      } yield {
        assert(pairs.exists(p => p._1 == "maxmemory" && p._2 == "104857600"),
          s"maxmemory should be 104857600, got: $pairs")
      }
    }
  }
}
