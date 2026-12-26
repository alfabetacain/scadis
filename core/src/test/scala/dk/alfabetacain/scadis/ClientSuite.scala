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
        case _: Connection.ConnectionClosedException => IO.unit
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
}
