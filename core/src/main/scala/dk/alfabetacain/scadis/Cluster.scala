package dk.alfabetacain.scadis

import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.Fiber
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Supervisor
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.SocketAddress
import dk.alfabetacain.scadis.Cluster.{parseSlot, Node, SlotMap}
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
    connectionFibers: Ref[F, Map[SocketAddress[Host], Fiber[F, Throwable, Unit]]],
    slotMap: Ref[F, SlotMap],
    mainConnection: Connection[F],
    mainAddress: SocketAddress[Host],
    autoReconnect: Boolean,
) extends Cluster[F] {

  private def addressForNode(node: Node): SocketAddress[Host] = {
    node.host
      .flatMap(host => SocketAddress.fromString(s"$host:${node.port}"))
      .getOrElse(mainAddress)
  }

  override def refresh(background: Boolean): F[Unit] = {
    val refreshFiber = for {
      res <- mainConnection.send(
        NonEmptyList.of(toBS("CLUSTER"), toBS("SLOTS"))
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
      // Build O(1) slot lookup array and store alongside the slot list
      _ <- slotMap.set(SlotMap.fromSlots(parsed))
      // Compute the set of current master addresses
      currentMasters = parsed.map(_.master).map(addressForNode).toSet
      // Evict connections to nodes that are no longer masters
      _ <- evictStaleConnections(currentMasters)
      // Ensure connections exist for all current masters
      _ <- currentMasters.toList.parTraverse_(getConnectionFromAddress)
    } yield ()
    if (background) {
      supervisor.supervise(refreshFiber).void
    } else {
      refreshFiber
    }
  }

  /** Cancel and remove connections to addresses that are no longer masters. */
  private def evictStaleConnections(currentMasters: Set[SocketAddress[Host]]): F[Unit] = {
    for {
      stale <- connections.get.map { map =>
        map.keys.filter(addr => addr != mainAddress && !currentMasters.contains(addr)).toList
      }
      _ <- stale.traverse_ { addr =>
        for {
          _ <- connections.update(_ - addr)
          fiberOpt <- connectionFibers.get.map(_.get(addr))
          _ <- connectionFibers.update(_ - addr)
          _ <- fiberOpt.fold(Async[F].unit)(_.cancel)
        } yield ()
      }
    } yield ()
  }

  override def getConnectionFromAddress(address: SocketAddress[Host]): F[Connection[F]] = {
    for {
      // Use Either in the Deferred so connection failures propagate to
      // callers instead of hanging forever on deferred.get.
      deferred <- Deferred[F, Either[Throwable, Connection[F]]]
      result <- connections.modify { map =>
        map.get(address) match {
          case None =>
            val effect = deferred.get.flatMap(Async[F].fromEither)
            (map + (address -> effect), Left(deferred))
          case Some(value) =>
            (map, Right(value))
        }
      }
      connection <- result match {
        case Left(d) =>
          for {
            fiber <- supervisor.supervise(
              Connection.make(
                Network[F].connect(address),
                autoReconnect,
              ).use { client =>
                d.complete(Right(client)).void *> Async[F].never[Unit]
              }.handleErrorWith { err =>
                // Connection creation failed. Complete the deferred with
                // the error and remove the map entry so future calls retry.
                for {
                  _ <- d.complete(Left(err)).void
                  _ <- connections.update(_ - address)
                  _ <- connectionFibers.update(_ - address)
                } yield ()
              }
            )
            _ <- connectionFibers.update(_ + (address -> fiber))
            client <- d.get.flatMap(Async[F].fromEither)
          } yield client
        case Right(value) => value
      }
    } yield connection
  }

  override def getConnectionFromHash(hash: Int): F[Connection[F]] = {
    val slot = Math.floorMod(hash, Cluster.HashSlotCount)
    for {
      sm <- slotMap.get
      master <- Async[F].fromOption(
        sm.masterForSlot(slot),
        new IllegalStateException(
          s"No slot mapping found for slot $slot (hash $hash)"
        )
      )
      conn <- getConnectionFromAddress(addressForNode(master))
    } yield conn
  }

  override def getMasterConnections(): F[List[Connection[F]]] = {
    for {
      sm <- slotMap.get
      masters = sm.slots.map(_.master).distinctBy(_.nodeId)
      conns <- masters.traverse { master =>
        getConnectionFromAddress(addressForNode(master))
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

  /**
   * Slot mapping with O(1) lookup. The `lookup` array is indexed by slot
   * number (0-16383) and contains the master node for each slot.
   */
  final case class SlotMap(slots: List[Slot], lookup: Array[Option[Node]]) {
    def masterForSlot(slot: Int): Option[Node] = {
      if (slot >= 0 && slot < lookup.length) lookup(slot) else None
    }
  }

  object SlotMap {
    def empty: SlotMap = SlotMap(List.empty, Array.fill(HashSlotCount)(None))

    def fromSlots(slots: List[Slot]): SlotMap = {
      val lookup = Array.fill(HashSlotCount)(Option.empty[Node])
      slots.foreach { slot =>
        val s = math.max(0, slot.start)
        val e = math.min(HashSlotCount - 1, slot.end)
        var i = s
        while (i <= e) {
          lookup(i) = Some(slot.master)
          i += 1
        }
      }
      SlotMap(slots, lookup)
    }
  }

  private[scadis] def parseNode(input: Value.RArray): Option[Node] = {
    input.value match {
      case hostEntry :: portEntry :: node :: _ =>
        val host = Option(hostEntry).collect { case bs: Value.RBulkString => bs }
          .flatMap(bs => Codec.utf8Codec.decode(bs).toOption)
          .flatMap(host => Host.fromString(host))
        for {
          port <- Option(portEntry).collect { case l: Value.RLong => l.value.toInt }
          nodeIdEntry <- Option(node).collect { case bs: Value.RBulkString => bs }
          nodeId <- Codec.utf8Codec.decode(nodeIdEntry).toOption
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
      supervisor       <- Supervisor[F]
      connections      <- Resource.eval(Ref.of[F, Map[SocketAddress[Host], F[Connection[F]]]](Map.empty))
      connectionFibers <- Resource.eval(Ref.of[F, Map[SocketAddress[Host], Fiber[F, Throwable, Unit]]](Map.empty))
      slotMap          <- Resource.eval(Ref.of[F, SlotMap](SlotMap.empty))
      mainConnection   <- Connection.make[F](Network[F].connect(mainAddress), autoReconnect)
      cluster = new ClusterImpl[F](
        supervisor, connections, connectionFibers, slotMap,
        mainConnection, mainAddress, autoReconnect
      )
      _ <- Resource.eval(cluster.refresh(false))
    } yield cluster
  }
}
