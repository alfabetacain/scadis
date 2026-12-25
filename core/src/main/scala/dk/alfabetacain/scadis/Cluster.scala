package dk.alfabetacain.scadis

import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.SocketAddress
import dk.alfabetacain.scadis.Cluster.{parseSlot, Slot}
import dk.alfabetacain.scadis.Util.toBS
import dk.alfabetacain.scadis.codec.Codec
import dk.alfabetacain.scadis.parser.Value
import fs2.io.net.Network
import org.typelevel.log4cats.Logger

trait Cluster[F[_]] {
  def refresh(background: Boolean): F[Unit]
  def getConnectionFromAddress(address: SocketAddress[Host]): F[Connection[F]]
  def getConnectionFromHash(hash: Int): F[Connection[F]]
  def getMasterConnections(): F[List[Connection[F]]]
}

class ClusterImpl[F[_]: Async: Parallel: Logger: Network](
    supervisor: Supervisor[F],
    connections: Ref[F, Map[SocketAddress[Host], F[Connection[F]]]],
    slotMap: Ref[F, List[Slot]],
    mainConnection: Connection[F],
    mainAddress: SocketAddress[Host],
    autoReconnect: Boolean,
) extends Cluster[F] {

  override def refresh(background: Boolean): F[Unit] = {
    val refreshFiber = for {
      res <- mainConnection.send(
        NonEmptyList.of(
          toBS("CLUSTER"),
          toBS("SLOTS")
        )
      )
      asArray <- Async[F].fromOption(
        Option(res).collect { case arr: Value.RArray => arr },
        new IllegalStateException(s"CLUSTER SLOTS output is not an array")
      )
      parsed <- Async[F].fromOption(
        asArray.value.map { elem =>
          Option(elem).collect { case arr: Value.RArray => arr }.flatMap(parseSlot)
        }.sequence,
        new IllegalStateException(s"Could not parse slots")
      )
      // Store the slot→master mapping for hash-based routing
      _ <- slotMap.set(parsed)
      // Ensure connections exist for all masters
      _ <- parsed.map(_.master).toSet.toList.map[F[Connection[F]]] { master =>
        getConnectionFromAddress(
          master.host.flatMap(host => SocketAddress.fromString(s"$host:${master.port}")).getOrElse(mainAddress)
        )
      }.parSequence
    } yield ()
    if (background) {
      supervisor.supervise(refreshFiber).void
    } else {
      refreshFiber
    }
  }

  override def getConnectionFromAddress(address: SocketAddress[Host]): F[Connection[F]] = {

    for {
      deferred <- Deferred[F, Connection[F]]
      result <- connections.modify { map =>
        map.get(address) match {
          case None => (map + (address -> deferred.get), Left(deferred))
          case Some(value) =>
            (map, Right(value))
        }
      }
      connection <- result match {
        case Left(_) =>
          for {
            _ <- supervisor.supervise(Connection.make(
              Network[F].connect(address),
              autoReconnect,
            ).use { client =>
              for {
                _ <- deferred.complete(client)
                _ <- Async[F].never[Unit]
              } yield ()
            })
            client <- deferred.get
          } yield client
        case Right(value) => value
      }
    } yield connection
  }

  override def getConnectionFromHash(hash: Int): F[Connection[F]] = {
    // Redis Cluster has 16384 hash slots (0-16383). The caller may pass
    // either a raw hash or a slot number; floorMod normalizes both.
    val slot = Math.floorMod(hash, Cluster.HashSlotCount)
    for {
      slots <- slotMap.get
      slotInfo <- Async[F].fromOption(
        slots.find(s => slot >= s.start && slot <= s.end),
        new IllegalStateException(
          s"No slot mapping found for slot $slot (hash $hash). " +
            s"Known slots: ${slots.map(s => s"${s.start}-${s.end}").mkString(", ")}"
        )
      )
      address <- slotInfo.master.host match {
        case Some(host) =>
          Async[F].fromOption(
            SocketAddress.fromString(s"$host:${slotInfo.master.port}"),
            new IllegalStateException(
              s"Could not parse master address: $host:${slotInfo.master.port}"
            )
          )
        case None =>
          // Master host is empty (e.g., unknown endpoint). Fall back to main.
          Async[F].pure(mainAddress)
      }
      conn <- getConnectionFromAddress(address)
    } yield conn
  }

  override def getMasterConnections(): F[List[Connection[F]]] = {
    for {
      slots <- slotMap.get
      masters = slots.map(_.master).distinctBy(_.nodeId)
      conns <- masters.traverse { master =>
        val address = master.host
          .flatMap(host => SocketAddress.fromString(s"$host:${master.port}"))
          .getOrElse(mainAddress)
        getConnectionFromAddress(address)
      }
    } yield conns
  }

}

object Cluster {

  /** Redis Cluster divides the key space into 16384 hash slots. */
  final val HashSlotCount: Int = 16384

  /**
   * CRC-16/CCITT (polynomial 0x1021, init 0x0000) as used by Redis Cluster
   * for mapping keys to hash slots. The slot is crc16(key) % 16384.
   */
  def crc16(bytes: Array[Byte]): Int = {
    var crc = 0x0000
    var i = 0
    while (i < bytes.length) {
      crc = crc ^ ((bytes(i) & 0xFF) << 8)
      var bit = 0
      while (bit < 8) {
        if ((crc & 0x8000) != 0) {
          crc = (crc << 1) ^ 0x1021
        } else {
          crc = crc << 1
        }
        crc = crc & 0xFFFF
        bit += 1
      }
      i += 1
    }
    crc
  }

  /** Maps a key to its Redis Cluster hash slot (0-16383). */
  def keyToSlot(key: Array[Byte]): Int = {
    crc16(key) % HashSlotCount
  }

  final case class Node(host: Option[Host], port: Int, nodeId: String)
  final case class Slot(start: Int, end: Int, master: Node, replicas: List[Node])

  private[scadis] def parseNode(input: Value.RArray): Option[Node] = {
    input.value match {
      case hostEntry :: portEntry :: node :: _ =>
        val host = Option(hostEntry).collect { case bs: Value.RBulkString => bs }
          .flatMap(bs => Codec.utf8Codec.decode(bs).toOption)
          .flatMap(host => Host.fromString(host))
        for {
          port <-
            Option(portEntry).collect { case l: Value.RLong => l.value.toInt }
          nodeIdEntry <-
            Option(node).collect { case bs: Value.RBulkString => bs }
          nodeId <-
            Codec.utf8Codec.decode(nodeIdEntry).toOption
        } yield Node(host, port.toInt, nodeId)

      case _ => None
    }
  }

  private[scadis] def parseSlot(input: Value.RArray): Option[Slot] = {
    input.value match {
      case startEntry :: endEntry :: masterEntry :: replicaEntries =>
        for {
          start       <- Option(startEntry).collect { case l: Value.RLong => l.value.toInt }
          end         <- Option(endEntry).collect { case l: Value.RLong => l.value.toInt }
          masterEntry <- Option(masterEntry).collect { case arr: Value.RArray => arr }
          master      <- parseNode(masterEntry)
        } yield {
          // Replicas are best-effort: skip entries that don't parse rather
          // than failing the entire slot.
          val replicas = replicaEntries.mapFilter { entry =>
            Option(entry).collect { case arr: Value.RArray => arr }.flatMap(parseNode)
          }
          Slot(start.toInt, end.toInt, master, replicas)
        }

      case _ => None
    }
  }

  def make[F[_]: Async: Parallel: Logger: Network](mainAddress: SocketAddress[Host], autoReconnect: Boolean) = {
    for {
      supervisor     <- Supervisor[F]
      connections    <- Resource.eval(Ref.of[F, Map[SocketAddress[Host], F[Connection[F]]]](Map.empty))
      slotMap        <- Resource.eval(Ref.of[F, List[Slot]](List.empty))
      mainConnection <- Connection.make[F](Network[F].connect(mainAddress), autoReconnect)
      cluster = new ClusterImpl[F](supervisor, connections, slotMap, mainConnection, mainAddress, autoReconnect)
      _ <- Resource.eval(cluster.refresh(false))
    } yield cluster
  }
}
