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

/**
 * Runs identical scenarios against all three Connection implementations
 * to verify they produce the same results.
 *
 * ConnectionSimple  — fresh TCP connection per send, no pipelining (reference)
 * ConnectionRef     — single Ref, pipelining, reconnect support
 * Connection        — Channel + Queue, pipelining, reconnect support (original)
 */
class ConnectionComparisonSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisContainer.make())

  override def munitFixtures = List(redisFixture)

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  private def randomStr(prefix: String): String = prefix + "-" + UUID.randomUUID().toString()

  private enum Impl {
    case Simple, Ref, Original
  }

  private def makeClient(redis: RedisContainer, impl: Impl): Resource[IO, Client[IO, String, String]] = {
    val address = SocketAddress(
      host"localhost",
      Port.fromString(redis.getRedisPort().toString).get
    )
    val connect = Network[IO].connect(address)
    val connResource = impl match {
      case Impl.Simple   => ConnectionSimple.make[IO](connect)
      case Impl.Ref      => ConnectionRef.make[IO](connect, autoReconnect = false)
      case Impl.Original => Connection.make[IO](connect, autoReconnect = false)
    }
    connResource.map { conn =>
      new ClientImpl[IO, String, String](conn, Codec.utf8Codec, Codec.utf8Codec)
    }
  }

  // Run the same scenario (with pre-generated data) against all three
  // implementations and verify identical results.
  private def compareAll[A](scenario: Client[IO, String, String] => IO[A]): IO[Unit] = {
    val redis = redisFixture()
    Impl.values.toList.traverse { impl =>
      makeClient(redis, impl).use { client =>
        scenario(client).attempt.map(result => (impl, result))
      }
    }.map { results =>
      val (firstImpl, firstResult) = results.head
      results.foreach { case (impl, result) =>
        assertEquals(
          result,
          firstResult,
          s"${impl} differs from ${firstImpl}"
        )
      }
    }
  }

  test("compare: get/set/ping") {
    val key   = randomStr("cmp")
    val value = randomStr("val")
    compareAll { client =>
      for {
        _     <- client.set(key, value)
        found <- client.get(key)
        pong  <- client.ping()
      } yield (found, pong)
    }
  }

  test("compare: sequential commands maintain order") {
    val keys = List.fill(10)(randomStr("seq"))
    compareAll { client =>
      for {
        _       <- keys.traverse(k => client.set(k, s"v-$k"))
        results <- keys.traverse(k => client.get(k))
      } yield results
    }
  }

  test("compare: concurrent sends") {
    val keys = List.fill(20)(randomStr("conc"))
    compareAll { client =>
      for {
        _       <- keys.parTraverse(k => client.set(k, s"v-$k"))
        results <- keys.parTraverse(k => client.get(k))
      } yield results
    }
  }

  test("compare: missing key returns None") {
    val key = randomStr("missing")
    compareAll { client =>
      client.get(key)
    }
  }

  test("compare: unknown command returns error") {
    compareAll { client =>
      client.raw(NonEmptyList.of(Util.toBS("UNKNOWNCOMMAND"))).attempt
    }
  }

  test("compare: overwrite existing key") {
    val key = randomStr("overwrite")
    compareAll { client =>
      for {
        _ <- client.set(key, "first")
        _ <- client.set(key, "second")
        v <- client.get(key)
      } yield v
    }
  }
}
