package dk.alfabetacain.scadis

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.codec.Codec
import munit.CatsEffectSuite
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.util.UUID
import scala.annotation.nowarn

class ClusterSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisClusterContainer.make())

  override def munitFixtures = List(redisFixture)

  @nowarn("msg=private default argument")
  private def randomStr(prefix: String = ""): String = prefix + "-" + UUID.randomUUID().toString()

  private given Logger[IO] = Slf4jLogger.getLogger

  @nowarn("msg=private default argument")
  private def connection(
      redis: RedisClusterContainer,
      autoReconnect: Boolean = true,
  ): Resource[IO, ClusterClient[IO, String, String]] = {
    for {
      connection <- ClusterClient.make[IO, String, String](
        SocketAddress(host"localhost", Port.fromString(redis.getRedisPort().toString).get),
        ClusterClient.Config(autoReconnect),
        Codec.utf8Codec,
        Codec.utf8Codec,
      )
    } yield connection
  }

  test("get/set many times") {
    val redis = redisFixture()
    connection(redis, false).use { client =>
      List.fill(100) {
        val key   = randomStr("key")
        val value = randomStr("value")
        for {
          _       <- assertIO(client.get(key), None)
          _       <- client.set(key, value)
          updated <- client.get(key)
        } yield assertEquals(updated, Some(value))
      }.sequence
    }
  }
}
