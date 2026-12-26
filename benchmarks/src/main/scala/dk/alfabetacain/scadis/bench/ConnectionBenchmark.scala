package dk.alfabetacain.scadis.bench

import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.*
import dk.alfabetacain.scadis.codec.Codec
import fs2.io.net.Network
import org.openjdk.jmh.annotations.*
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.util.concurrent.TimeUnit

class BenchRedisContainer(dockerImageName: DockerImageName)
    extends GenericContainer[BenchRedisContainer](dockerImageName) {
  def getRedisPort(): Int = this.getMappedPort(6379)
}

@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 3)
@Fork(1)
class ConnectionBenchmark {

  @Param(Array("1", "10", "50"))
  var concurrency: Int = _

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  private var redis: BenchRedisContainer = _
  private var client: RedisClient[IO, String, String] = _
  private var releaseClient: IO[Unit] = _
  private var runtime: IORuntime = _

  @Setup(Level.Trial)
  def setup(): Unit = {
    runtime = IORuntime.global

    redis = new BenchRedisContainer(DockerImageName.parse("redis:6.2.0"))
      .withExposedPorts(6379)
      .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*", 1))
    redis.start()

    val port = redis.getRedisPort()
    val address = SocketAddress(host"localhost", Port.fromInt(port).get)
    val connect = Network[IO].connect(address)

    val connResource = Connection.make[IO](connect, autoReconnect = false, maxPending = concurrency * 4)

    val allocated = connResource.map { conn =>
      new RedisClientImpl[IO, String, String](new SingleNodeRouter(conn), Codec.utf8Codec, Codec.utf8Codec)
    }.allocated.unsafeRunSync()(using runtime)

    client = allocated._1
    releaseClient = allocated._2

    // Warmup: ensure connection is established
    List.fill(10)(()).traverse_(_ => client.ping()).unsafeRunSync()(using runtime)
  }

  @TearDown(Level.Trial)
  def tearDown(): Unit = {
    releaseClient.unsafeRunSync()(using runtime)
    redis.stop()
  }

  @Benchmark
  def throughput(): Unit = {
    List.fill(concurrency)(())
      .parTraverse_(_ => client.ping())
      .unsafeRunSync()(using runtime)
  }
}

@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 3)
@Fork(1)
class ConnectionLatencyBenchmark {

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  private var redis: BenchRedisContainer = _
  private var client: RedisClient[IO, String, String] = _
  private var releaseClient: IO[Unit] = _
  private var runtime: IORuntime = _

  @Setup(Level.Trial)
  def setup(): Unit = {
    runtime = IORuntime.global

    redis = new BenchRedisContainer(DockerImageName.parse("redis:6.2.0"))
      .withExposedPorts(6379)
      .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*", 1))
    redis.start()

    val port = redis.getRedisPort()
    val address = SocketAddress(host"localhost", Port.fromInt(port).get)
    val connect = Network[IO].connect(address)

    val connResource = Connection.make[IO](connect, autoReconnect = false)

    val allocated = connResource.map { conn =>
      new RedisClientImpl[IO, String, String](new SingleNodeRouter(conn), Codec.utf8Codec, Codec.utf8Codec)
    }.allocated.unsafeRunSync()(using runtime)

    client = allocated._1
    releaseClient = allocated._2

    List.fill(10)(()).traverse_(_ => client.ping()).unsafeRunSync()(using runtime)
  }

  @TearDown(Level.Trial)
  def tearDown(): Unit = {
    releaseClient.unsafeRunSync()(using runtime)
    redis.stop()
  }

  @Benchmark
  def singlePing(): String = {
    client.ping().unsafeRunSync()(using runtime)
  }
}
