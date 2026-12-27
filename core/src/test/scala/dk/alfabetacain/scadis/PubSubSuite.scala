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

class PubSubSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisContainer.make())

  override def munitFixtures = List(redisFixture)

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  private def randomStr(prefix: String): String = prefix + "-" + UUID.randomUUID().toString()

  private def client(redis: RedisContainer): Resource[IO, RedisClientImpl[IO, String, String]] = {
    val address = SocketAddress(
      host"localhost",
      Port.fromString(redis.getRedisPort().toString).get
    )
    Connection.make[IO](Network[IO].connect(address), autoReconnect = false).map { conn =>
      new RedisClientImpl[IO, String, String](new SingleNodeRouter(conn), Codec.utf8Codec, Codec.utf8Codec)
    }
  }

  private def subscriber(redis: RedisContainer): Resource[IO, Subscriber[IO]] = {
    val address = SocketAddress(
      host"localhost",
      Port.fromString(redis.getRedisPort().toString).get
    )
    Subscriber.make[IO](Network[IO].connect(address))
  }

  test("publish returns 0 when no subscribers") {
    val redis = redisFixture()
    client(redis).use { c =>
      val channel = randomStr("chan")
      c.publish(channel, "hello").map { count =>
        assertEquals(count, 0L)
      }
    }
  }

  test("subscribe and receive a message") {
    val redis = redisFixture()
    val channel = randomStr("chan")
    val payload = randomStr("payload")
    
    (subscriber(redis), client(redis)).tupled.use { case (sub, pub) =>
      for {
        _ <- sub.subscribe(NonEmptyList.of(channel))
        // Give the subscription time to propagate (Redis is fast but async)
        _ <- IO.sleep(50.millis)
        count <- pub.publish(channel, payload)
        msg <- sub.messages.take(1).compile.toList.timeout(5.seconds)
      } yield {
        assertEquals(count, 1L, "Should have 1 subscriber")
        assertEquals(msg.size, 1)
        msg.head match {
          case PubSubMessage.Message(ch, pl) =>
            assertEquals(ch, channel)
            assertEquals(new String(pl, "US-ASCII"), payload)
          case other => fail(s"Expected Message, got $other")
        }
      }
    }
  }

  test("pattern subscribe receives messages on matching channels") {
    val redis = redisFixture()
    val pattern = s"news.${randomStr("topic")}.*"
    val channel = pattern.replace("*", "tech")
    val payload = randomStr("payload")
    
    (subscriber(redis), client(redis)).tupled.use { case (sub, pub) =>
      for {
        _ <- sub.psubscribe(NonEmptyList.of(pattern))
        _ <- IO.sleep(50.millis)
        count <- pub.publish(channel, payload)
        msg <- sub.messages.take(1).compile.toList.timeout(5.seconds)
      } yield {
        assertEquals(count, 1L)
        msg.head match {
          case PubSubMessage.PMessage(pat, ch, pl) =>
            assertEquals(pat, pattern)
            assertEquals(ch, channel)
            assertEquals(new String(pl, "US-ASCII"), payload)
          case other => fail(s"Expected PMessage, got $other")
        }
      }
    }
  }

  test("unsubscribe stops receiving messages") {
    val redis = redisFixture()
    val channel = randomStr("chan")
    
    (subscriber(redis), client(redis)).tupled.use { case (sub, pub) =>
      for {
        _ <- sub.subscribe(NonEmptyList.of(channel))
        _ <- IO.sleep(50.millis)
        _ <- sub.unsubscribe(NonEmptyList.of(channel))
        _ <- IO.sleep(50.millis)
        count <- pub.publish(channel, "after-unsub")
      } yield {
        assertEquals(count, 0L, "Should have 0 subscribers after unsubscribe")
      }
    }
  }

  test("multiple channels on one subscription") {
    val redis = redisFixture()
    val ch1 = randomStr("ch1")
    val ch2 = randomStr("ch2")
    
    (subscriber(redis), client(redis)).tupled.use { case (sub, pub) =>
      for {
        _ <- sub.subscribe(NonEmptyList.of(ch1, ch2))
        _ <- IO.sleep(50.millis)
        count1 <- pub.publish(ch1, "msg1")
        count2 <- pub.publish(ch2, "msg2")
        msgs <- sub.messages.take(2).compile.toList.timeout(5.seconds)
      } yield {
        assertEquals(count1, 1L)
        assertEquals(count2, 1L)
        assertEquals(msgs.size, 2)
        val channels = msgs.collect { case PubSubMessage.Message(ch, _) => ch }.toSet
        assertEquals(channels, Set(ch1, ch2))
      }
    }
  }

  test("multiple subscribers each receive the message") {
    val redis = redisFixture()
    val channel = randomStr("chan")
    val payload = randomStr("payload")
    
    (subscriber(redis), subscriber(redis), client(redis)).tupled.use { case (sub1, sub2, pub) =>
      for {
        _ <- sub1.subscribe(NonEmptyList.of(channel))
        _ <- sub2.subscribe(NonEmptyList.of(channel))
        _ <- IO.sleep(50.millis)
        count <- pub.publish(channel, payload)
        msgs1 <- sub1.messages.take(1).compile.toList.timeout(5.seconds)
        msgs2 <- sub2.messages.take(1).compile.toList.timeout(5.seconds)
      } yield {
        assertEquals(count, 2L, "Should have 2 subscribers")
        assertEquals(msgs1.size, 1)
        assertEquals(msgs2.size, 1)
      }
    }
  }

  test("punsubscribe stops pattern messages") {
    val redis = redisFixture()
    val pattern = s"temp.${randomStr("x")}.*"
    val channel = pattern.replace("*", "data")
    
    (subscriber(redis), client(redis)).tupled.use { case (sub, pub) =>
      for {
        _ <- sub.psubscribe(NonEmptyList.of(pattern))
        _ <- IO.sleep(50.millis)
        _ <- sub.punsubscribe(NonEmptyList.of(pattern))
        _ <- IO.sleep(50.millis)
        count <- pub.publish(channel, "after-punsub")
      } yield {
        assertEquals(count, 0L, "Should have 0 subscribers after punsubscribe")
      }
    }
  }

  test("reconnect: subscriber recovers after proxy cut") {
    val channel = randomStr("chan")
    val payload1 = randomStr("before")
    val payload2 = randomStr("after")
    val proxyListenPort = 8666
    
    val resources = for {
      network <- Resource.eval(IO(org.testcontainers.containers.Network.newNetwork()))
      _ <- Resource.onFinalize(IO(network.close()))
      redis <- RedisContainer.make(Some(network), Some("redis"))
      toxi <- ToxiproxyResource.make(network)
      proxy <- toxi.proxy("redis-proxy", proxyListenPort, "redis", 6379)
    } yield (redis, toxi, proxy)
    
    resources.use { case (redis, toxi, proxy) =>
      val proxyAddress = SocketAddress(
        host"localhost",
        Port.fromInt(toxi.proxyPort(proxyListenPort)).get
      )
      
      val subResource = Subscriber.make[IO](Network[IO].connect(proxyAddress))
      val pubResource = client(redis)
      
      (subResource, pubResource).tupled.use { case (sub, pub) =>
        for {
          // 1. Subscribe and verify initial connection works.
          _ <- sub.subscribe(NonEmptyList.of(channel))
          _ <- IO.sleep(50.millis)
          count1 <- pub.publish(channel, payload1)
          msg1 <- sub.messages.take(1).compile.toList.timeout(5.seconds)
          
          // 2. Cut the connection via toxiproxy.
          _ <- toxi.cut(proxy)
          _ <- IO.sleep(200.millis)
          
          // 3. Restore — subscriber should auto-reconnect and resubscribe.
          _ <- toxi.restore(proxy)
          _ <- IO.sleep(500.millis)
          
          // 4. Publish again — subscriber should receive after reconnect.
          _ <- pub.publish(channel, payload2)
          msg2 <- sub.messages.take(1).compile.toList.timeout(10.seconds)
          
        } yield {
          assertEquals(count1, 1L, "First publish should reach 1 subscriber")
          assertEquals(msg1.size, 1, "Should receive first message")
          msg1.head match {
            case PubSubMessage.Message(_, pl) =>
              assertEquals(new String(pl, "US-ASCII"), payload1)
            case other => fail(s"Expected Message, got $other")
          }
          
          // After reconnect + resubscribe, the second message should arrive.
          assertEquals(msg2.size, 1, "Should receive message after reconnect")
          msg2.head match {
            case PubSubMessage.Message(_, pl) =>
              assertEquals(new String(pl, "US-ASCII"), payload2)
            case other => fail(s"Expected Message, got $other")
          }
        }
      }
    }
  }
}
