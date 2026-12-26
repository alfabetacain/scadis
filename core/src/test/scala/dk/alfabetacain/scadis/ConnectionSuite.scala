package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.codec.Codec
import fs2.io.net.Network
import munit.CatsEffectSuite
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.util.UUID
import scala.concurrent.duration.*

class ConnectionSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisContainer.make())

  override def munitFixtures = List(redisFixture)

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  private def randomStr(prefix: String): String = prefix + "-" + UUID.randomUUID().toString()

  private def client(
      redis: RedisContainer,
      autoReconnect: Boolean,
      maxPending: Int = 10
  ): Resource[IO, RedisClientImpl[IO, String, String]] = {
    val address = SocketAddress(
      host"localhost",
      Port.fromString(redis.getRedisPort().toString).get
    )
    Connection.make[IO](
      Network[IO].connect(address),
      autoReconnect,
      maxPending
    ).map { conn =>
      new RedisClientImpl[IO, String, String](new SingleNodeRouter(conn), Codec.utf8Codec, Codec.utf8Codec)
    }
  }

  test("get/set/ping roundtrip") {
    val redis = redisFixture()
    client(redis, autoReconnect = false).use { c =>
      val key   = randomStr("key")
      val value = randomStr("value")
      for {
        _     <- assertIO(c.get(key), None)
        _     <- c.set(key, value)
        found <- c.get(key)
        pong  <- c.ping()
      } yield {
        assertEquals(found, Some(value))
        assertEquals(pong, "PONG")
      }
    }
  }

  test("pipelining: concurrent sends all complete") {
    val redis = redisFixture()
    client(redis, autoReconnect = false, maxPending = 100).use { c =>
      val count = 50
      val keys  = List.fill(count)(randomStr("pipe"))
      for {
        _       <- keys.parTraverse(k => c.set(k, s"value-$k"))
        results <- keys.parTraverse(k => c.get(k))
      } yield assert(
        results.zip(keys).forall { case (v, k) => v.contains(s"value-$k") },
        s"Expected all $count values, got: $results"
      )
    }
  }

  test("reconnect: kill connection, pending command survives") {
    val redis = redisFixture()
    client(redis, autoReconnect = true).use { c =>
      val key   = randomStr("key")
      val value = randomStr("value")
      for {
        _        <- c.set(key, value)
        clientId <- c.clientId()
        // Kill our own connection. The next command should trigger reconnect.
        _      <- assertIO(c.killClient(NonEmptyList.of(Client.KillClientFilter.Id(clientId)), false), 1L)
        found  <- c.get(key)
        pong   <- c.ping()
      } yield {
        assertEquals(found, Some(value))
        assertEquals(pong, "PONG")
      }
    }
  }

  test("no reconnect: connection close causes failure") {
    val redis = redisFixture()
    client(redis, autoReconnect = false).use { c =>
      val key = randomStr("key")
      for {
        clientId <- c.clientId()
        _        <- assertIO(c.killClient(NonEmptyList.of(Client.KillClientFilter.Id(clientId)), false), 1L)
        result   <- c.get(key).attempt
      } yield assert(result.isLeft, s"Expected failure, got: $result")
    }
  }

  test("rapid open/close does not deadlock") {
    val redis = redisFixture()
    List.fill(20)(
      client(redis, autoReconnect = false).allocated.flatMap { case (c, closer) =>
        val action = (for {
          _ <- IO.sleep(50.millis)
          _ <- c.ping()
        } yield ()).recoverWith { case _: Connection.ConnectionClosedException => IO.unit }
        List(action, IO.sleep(50.millis) *> closer).parSequence.void
      }
    ).parSequence.map(_ => assert(true))
  }

  test("backpressure: more concurrent sends than maxPending still complete") {
    val redis = redisFixture()
    client(redis, autoReconnect = false, maxPending = 5).use { c =>
      val count = 20
      for {
        results <- List.fill(count)(c.ping()).parSequence
      } yield assert(results.forall(_ == "PONG"), s"Got: $results")
    }
  }
}
