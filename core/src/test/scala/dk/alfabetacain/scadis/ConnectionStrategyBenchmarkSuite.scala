package dk.alfabetacain.scadis

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.codec.Codec
import fs2.io.net.Network
import munit.CatsEffectSuite
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

/**
 * Compares three connection strategies:
 *
 * - Connection:         full pipelining, background writer/reader fibers
 * - ConnectionSequential: one send at a time, persistent connection, mutex
 * - ConnectionSimple:   fresh TCP connection per send
 *
 * Measures single-sender latency (sequential pings) and concurrent
 * throughput. For rigorous JMH benchmarks of the production Connection
 * implementation, use the benchmarks subproject.
 */
class ConnectionStrategyBenchmarkSuite extends CatsEffectSuite {

  private val redisFixture = ResourceSuiteLocalFixture("redis", RedisContainer.make())

  override def munitFixtures = List(redisFixture)

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  private enum Strategy {
    case Pipelined, Sequential, Simple
  }

  private def makeClient(redis: RedisContainer, strategy: Strategy): Resource[IO, RedisClientImpl[IO, String, String]] = {
    val address = SocketAddress(
      host"localhost",
      Port.fromString(redis.getRedisPort().toString).get
    )
    val connect = Network[IO].connect(address)
    val connResource = strategy match {
      case Strategy.Pipelined   => Connection.make[IO](connect, autoReconnect = false)
      case Strategy.Sequential  => ConnectionSequential.make[IO](connect)
      case Strategy.Simple      => ConnectionSimple.make[IO](connect)
    }
    connResource.map { conn =>
      new RedisClientImpl[IO, String, String](new SingleNodeRouter(conn), Codec.utf8Codec, Codec.utf8Codec)
    }
  }

  private def percentile(sorted: List[Double], p: Double): Double = {
    if (sorted.isEmpty) 0.0
    else {
      val idx = math.ceil(p / 100.0 * sorted.size).toInt - 1
      sorted(math.max(0, math.min(idx, sorted.size - 1)))
    }
  }

  test("benchmark: sequential ping latency (single sender, one at a time)") {
    val redis = redisFixture()
    val iterations = 200
    val warmup = 30

    def measure(strategy: Strategy): IO[(Double, Double, Double)] = {
      makeClient(redis, strategy).use { client =>
        for {
          _ <- List.fill(warmup)(()).traverse_(_ => client.ping())
          latencies <- List.fill(iterations)(()).traverse { _ =>
            for {
              start <- IO.monotonic
              _     <- client.ping()
              end   <- IO.monotonic
            } yield (end - start).toMicros.toDouble
          }
        } yield {
          val sorted = latencies.sorted
          (percentile(sorted, 50) / 1000.0, percentile(sorted, 99) / 1000.0, latencies.sum / latencies.size / 1000.0)
        }
      }
    }

    for {
      results <- Strategy.values.toList.traverse { s =>
        measure(s).map(r => (s.toString, r))
      }
      _ <- IO(println("\n=== Sequential Ping Latency (single sender) ==="))
      _ <- IO(println(f"${"Strategy"}%-12s ${"p50(ms)"}%-10s ${"p99(ms)"}%-10s ${"mean(ms)"}%-10s"))
      _ <- IO(println("-" * 50))
      _ <- results.traverse_ { case (name, (p50, p99, mean)) =>
        IO(println(f"$name%-12s $p50%-10.3f $p99%-10.3f $mean%-10.3f"))
      }
    } yield ()
  }

  test("benchmark: concurrent throughput (N parallel senders)") {
    val redis = redisFixture()
    val concurrencyLevels = List(1, 10, 50)
    val opsPerWorker = 30
    val warmupRounds = 2
    val measureRounds = 3

    def runRound(strategy: Strategy, concurrency: Int): IO[Long] = {
      makeClient(redis, strategy).use { client =>
        for {
          start <- IO.monotonic
          _ <- List.fill(concurrency)(()).parTraverse_ { _ =>
            List.fill(opsPerWorker)(()).traverse_(_ => client.ping())
          }
          end <- IO.monotonic
        } yield (end - start).toMicros
      }
    }

    for {
      results <- concurrencyLevels.traverse { concurrency =>
        Strategy.values.toList.traverse { strategy =>
          for {
            _ <- List.fill(warmupRounds)(()).traverse_(_ => runRound(strategy, concurrency))
            rounds <- List.fill(measureRounds)(()).traverse(_ => runRound(strategy, concurrency))
            medianMicros = rounds.sorted.apply(rounds.size / 2)
            totalOps = concurrency * opsPerWorker
            opsPerSec = totalOps.toDouble / (medianMicros / 1000000.0)
          } yield (strategy.toString, concurrency, opsPerSec)
        }
      }
      flattened = results.flatten
      _ <- IO(println("\n=== Concurrent Throughput ==="))
      _ <- IO(println(f"${"Strategy"}%-12s ${"Conc"}%-6s ${"Ops/sec"}%-12s"))
      _ <- IO(println("-" * 35))
      _ <- flattened.traverse_ { case (name, conc, opsSec) =>
        IO(println(f"$name%-12s $conc%-6d $opsSec%-12.0f"))
      }
    } yield ()
  }
}
