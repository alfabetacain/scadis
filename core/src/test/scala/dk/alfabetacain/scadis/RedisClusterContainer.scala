package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import com.comcast.ip4s.*
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import org.testcontainers.containers.GenericContainer
import org.testcontainers.utility.DockerImageName
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

import java.nio.charset.StandardCharsets
import scala.concurrent.duration.*

class RedisClusterContainer(dockerImageName: DockerImageName)
    extends GenericContainer[RedisClusterContainer](dockerImageName) {
  def getRedisPort(): Int = this.getMappedPort(RedisClusterContainer.redisPort)

  /** Host-reachable address of the main node (port 7001). */
  def mainAddress: SocketAddress[Host] =
    SocketAddress(host"localhost", Port.fromInt(getRedisPort()).get)
}

object RedisClusterContainer {

  private val redisPort = 7001

  private given Logger[IO] = Slf4jLogger.getLogger[IO]

  private def bs(s: String): Value.RBulkString =
    Value.RBulkString(s.getBytes(StandardCharsets.UTF_8))

  /** One-shot connection to a specific node. */
  private def directConnection[A](address: SocketAddress[Host])(f: Connection[IO] => IO[A]): IO[A] =
    Connection.make[IO](Network[IO].connect(address), autoReconnect = false).use(f)

  /** CLUSTER INFO of a single node: (stateOk, allSlotsAssigned). */
  private def fetchNodeInfo(address: SocketAddress[Host]): IO[(Boolean, Boolean)] =
    directConnection(address) { conn =>
      conn.send(NonEmptyList.of(bs("CLUSTER"), bs("INFO"))).map {
        case Value.RBulkString(bytes) =>
          val text = new String(bytes, StandardCharsets.US_ASCII)
          (text.contains("cluster_state:ok"),
           text.contains(s"cluster_slots_assigned:${Cluster.HashSlotCount}"))
        case _ => (false, false)
      }
    }.handleErrorWith(_ => IO.pure((false, false)))

  /** Fetch CLUSTER INFO + CLUSTER SLOTS from the main node. */
  private def fetchClusterState(address: SocketAddress[Host]): IO[(Boolean, List[Cluster.Slot])] =
    directConnection(address) { conn =>
      for {
        info  <- conn.send(NonEmptyList.of(bs("CLUSTER"), bs("INFO")))
        slots <- conn.send(NonEmptyList.of(bs("CLUSTER"), bs("SLOTS")))
      } yield {
        val stateOk = info match {
          case Value.RBulkString(bytes) =>
            new String(bytes, StandardCharsets.US_ASCII).contains("cluster_state:ok")
          case _ => false
        }
        val parsed = slots match {
          case Value.RArray(elems) =>
            elems.mapFilter(e => Option(e).collect { case arr: Value.RArray => arr }.flatMap(Cluster.parseSlot))
          case _ => List.empty
        }
        (stateOk, parsed)
      }
    }.handleErrorWith(_ => IO.pure((false, List.empty)))

  private def coversAllSlots(slots: List[Cluster.Slot]): Boolean = {
    val covered = Array.fill(Cluster.HashSlotCount)(false)
    slots.foreach { s =>
      val start = math.max(0, s.start)
      val end   = math.min(Cluster.HashSlotCount - 1, s.end)
      var i = start
      while (i <= end) {
        covered(i) = true
        i += 1
      }
    }
    covered.forall(identity)
  }

  private def nodeAddress(node: Cluster.Node): IO[SocketAddress[Host]] =
    node.host match {
      case Some(h) =>
        IO.fromOption(SocketAddress.fromString(s"${h.toString}:${node.port}"))(
          new AssertionError(s"could not parse announced node address ${h.toString}:${node.port}")
        )
      case None =>
        IO.raiseError(new AssertionError(s"node ${node.nodeId} announced no host"))
    }

  /**
   * Block until the cluster has fully converged. Condition-based polling (no
   * fixed sleeps); commands issued before convergence can fail with
   * CLUSTERDOWN, which would make tests flaky.
   *
   * Readiness requires ALL of:
   *   - the main node reports cluster_state:ok and its CLUSTER SLOTS covers
   *     every slot 0-16383;
   *   - EVERY master independently reports cluster_state:ok with all slots
   *     assigned. During convergence nodes disagree while gossip propagates:
   *     the main node can look ready while another master still answers
   *     commands with CLUSTERDOWN;
   *   - the condition holds on two consecutive probes, so a transient ok
   *     cannot slip through.
   */
  private def waitForReady(address: SocketAddress[Host]): IO[Unit] = {
    val maxAttempts = 300 // 300 * 200ms = 60s budget

    def probe(): IO[Either[String, Unit]] =
      fetchClusterState(address).flatMap { case (stateOk, slots) =>
        if (!stateOk || slots.isEmpty || !coversAllSlots(slots))
          IO.pure(Left(s"main node stateOk=$stateOk ranges=${slots.map(s => (s.start, s.end))}"))
        else {
          val masters = slots.map(_.master).distinctBy(_.nodeId)
          masters
            .traverse(m => nodeAddress(m).flatMap(fetchNodeInfo).handleErrorWith(_ => IO.pure((false, false))))
            .map { infos =>
              val notReady = masters.zip(infos).collect {
                case (m, info) if !(info._1 && info._2) => (m.port, info)
              }
              if (notReady.isEmpty) Right(())
              else Left(s"masters not ready: $notReady")
            }
        }
      }

    def loop(remaining: Int, stableCount: Int, lastDiagnostic: String): IO[Unit] =
      probe().flatMap {
        case Right(_) =>
          if (stableCount >= 1) IO.unit
          else IO.sleep(200.millis) *> loop(remaining - 1, stableCount + 1, lastDiagnostic)
        case Left(diagnostic) =>
          if (remaining <= 0)
            IO.raiseError(new AssertionError(s"cluster did not converge within 60s (last probe: $diagnostic)"))
          else IO.sleep(200.millis) *> loop(remaining - 1, 0, diagnostic)
      }

    loop(maxAttempts, 0, "no probe yet")
  }

  def make(): Resource[IO, RedisClusterContainer] = {
    for {
      container <- Resource.eval(IO(
        new RedisClusterContainer(DockerImageName.parse("grokzen/redis-cluster:6.2.0"))
          .withEnv("MASTERS", "3")
          .withEnv("INITIAL_PORT", "7000")
          .withExposedPorts(7000, 7001, 7002, 7003, 7004)
      ))
      _ <- Resource.make(IO(container.start()))(_ => IO(container.stop()))
      _ <- Resource.eval(waitForReady(container.mainAddress))
    } yield container
  }
}
