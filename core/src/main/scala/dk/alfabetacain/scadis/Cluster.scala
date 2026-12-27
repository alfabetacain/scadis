package dk.alfabetacain.scadis

import cats.Parallel
import cats.data.NonEmptyList
import cats.effect.kernel.Async
import cats.effect.kernel.Deferred
import cats.effect.kernel.Fiber
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Supervisor
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.comcast.ip4s.Host
import com.comcast.ip4s.Port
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
    connections: Ref[F, Map[SocketAddress[Host], Cluster.ConnectionEntry[F]]],
    slotMap: Ref[F, SlotMap],
    mainConnection: Connection[F],
    mainAddress: SocketAddress[Host],
    autoReconnect: Boolean,
) extends Cluster[F] {

  private def addressForNode(node: Node): SocketAddress[Host] = {
    node.host
      .map(host => SocketAddress(host, node.port))
      .getOrElse(mainAddress)
  }

  override def refresh(background: Boolean): F[Unit] = {
    val refreshFiber = for {
      res <- mainConnection.send(
        NonEmptyList.of(toBS("CLUSTER"), toBS("SLOTS"))
      )
      asArray <- Async[F].fromOption(
        Option(res).collect { case arr: Value.RArray => arr },
        new ClusterStateException(s"CLUSTER SLOTS output is not an array")
      )
      parsed <- Async[F].fromOption(
        asArray.value.map { elem =>
          Option(elem).collect { case arr: Value.RArray => arr }.flatMap(parseSlot)
        }.sequence,
        new ClusterStateException(s"Could not parse slots")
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

  /**
   * Cancel and remove connections to addresses that are no longer masters.
   * Single atomic modify on the merged map — no TOCTOU between separate
   * refs. Waits on fiberDeferred before cancelling: the winner of the
   * atomic insert always completes it after spawning the fiber.
   */
  private def evictStaleConnections(currentMasters: Set[SocketAddress[Host]]): F[Unit] = {
    for {
      evicted <- connections.modify { map =>
        val (stale, fresh) = map.partition { case (addr, _) =>
          addr != mainAddress && !currentMasters.contains(addr)
        }
        (fresh, stale.values.toList)
      }
      _ <- evicted.traverse_ { entry =>
        entry.fiberDeferred.get.flatMap(_.cancel)
      }
    } yield ()
  }

  override def getConnectionFromAddress(address: SocketAddress[Host]): F[Connection[F]] = {
    for {
      deferred <- Deferred[F, Either[Throwable, Connection[F]]]
      fiberDeferred <- Deferred[F, Fiber[F, Throwable, Unit]]
      entry = Cluster.ConnectionEntry(deferred.get.flatMap(Async[F].fromEither), fiberDeferred)
      // Atomic insert: only one caller wins and spawns the fiber.
      // Losers get the existing entry — no connection storm.
      result <- connections.modify { map =>
        map.get(address) match {
          case None        => (map + (address -> entry), Left((deferred, fiberDeferred)))
          case Some(existing) => (map, Right(existing))
        }
      }
      connection <- result match {
        case Left((d, fd)) =>
          // We won the insert — spawn the fiber and complete fiberDeferred.
          // The fiber is registered in the same entry that eviction sees,
          // so there is no window where an entry exists without its fiber
          // being discoverable.
          for {
            fiber <- supervisor.supervise(
              Connection.make(
                Network[F].connect(address),
                autoReconnect,
              ).use { client =>
                d.complete(Right(client)).void *> Async[F].never[Unit]
              }.handleErrorWith { err =>
                for {
                  _ <- d.complete(Left(err)).void
                  _ <- connections.update(_ - address)
                } yield ()
              }.onCancel(
                // Safety net: if eviction cancels this fiber during
                // connection creation, complete the Deferred so the caller
                // doesn't hang. rawToSlot's attempt catches this and falls
                // back to mainAddress. Deferred.complete is idempotent.
                d.complete(Left(new ConnectionClosedException())).void
              )
            )
            _ <- fd.complete(fiber)
            client <- d.get.flatMap(Async[F].fromEither)
          } yield client
        case Right(existing) =>
          // We lost the race — use the existing entry.
          existing.connEffect
      }
    } yield connection
  }

  override def getConnectionFromHash(hash: Int): F[Connection[F]] = {
    val slot = Math.floorMod(hash, Cluster.HashSlotCount)
    for {
      sm <- slotMap.get
      master <- Async[F].fromOption(
        sm.masterForSlot(slot),
        new SlotNotFoundException(slot)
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

  /** Maps a key to its Redis Cluster hash slot (0-16383).
    * Supports hash tags: if the key contains `{...}` with at least one
    * character between the first `{` and the first `}` after it, only
    * that substring is hashed. Otherwise the whole key is hashed.
    * See https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/#hash-tags
    */
  def keyToSlot(key: Array[Byte]): Int = {
    crc16(hashTag(key)) % HashSlotCount
  }

  /** Extract the hash-tag substring per Redis rules:
    * - Find the first `{` byte
    * - Find the first `}` byte after it
    * - If both exist and there's at least one byte between them,
    *   return the substring between the braces
    * - Otherwise return the whole key unchanged
    *
    * Examples:
    *   "foo{bar}zap"  → "bar"
    *   "foo{}{bar}"   → "foo{}{bar}"  (empty tag — whole key)
    *   "foo{bar"      → "foo{bar"     (no closing brace — whole key)
    *   "foo{{bar}}zap" → "{bar"       (first `{` to first `}`)
    */
  private[scadis] def hashTag(key: Array[Byte]): Array[Byte] = {
    val openIdx = key.indexOf('{'.toByte)
    if (openIdx < 0) key
    else {
      val closeIdx = key.indexOf('}'.toByte, openIdx + 1)
      if (closeIdx < 0 || closeIdx == openIdx + 1) key
      else key.slice(openIdx + 1, closeIdx)
    }
  }

  final case class Node(host: Option[Host], port: Port, nodeId: String)
  final case class Slot(start: Int, end: Int, master: Node, replicas: List[Node])

  /**
   * A cached connection entry: the effect that yields the connection,
   * plus a Deferred that will be completed with the fiber that owns its
   * lifecycle. The fiber is spawned only by the caller that wins the
   * atomic insert (preventing connection storms), and eviction waits on
   * the Deferred before cancelling — so there is no TOCTOU between
   * separate refs.
   */
  final case class ConnectionEntry[F[_]](
      connEffect: F[Connection[F]],
      fiberDeferred: Deferred[F, Fiber[F, Throwable, Unit]]
  )

  /**
   * Slot mapping with O(1) lookup. The `lookup` array is indexed by slot
   * number (0-16383) and contains the master node for each slot.
   * Uses IArray — zero-cost immutable wrapper around Array.
   */
  final case class SlotMap(slots: List[Slot], lookup: IArray[Option[Node]]) {
    def masterForSlot(slot: Int): Option[Node] = {
      if (slot >= 0 && slot < lookup.length) lookup(slot) else None
    }
  }

  object SlotMap {
    def empty: SlotMap = SlotMap(List.empty, IArray.from(Array.fill(HashSlotCount)(None)))

    def fromSlots(slots: List[Slot]): SlotMap = {
      val lookup = Array.fill(HashSlotCount)(Option.empty[Node])
      slots.foreach { slot =>
        val s = math.max(0, slot.start)
        val e = math.min(HashSlotCount - 1, slot.end)
        for (i <- s to e) lookup(i) = Some(slot.master)
      }
      // unsafeFromArray is safe: lookup is local and never escapes this function
      SlotMap(slots, IArray.unsafeFromArray(lookup))
    }
  }

  private[scadis] def parseNode(input: Value.RArray): Option[Node] = {
    input.value match {
      case hostEntry :: portEntry :: node :: _ =>
        val host = Option(hostEntry).collect { case bs: Value.RBulkString => bs }
          .flatMap(bs => Codec.utf8Codec.decode(bs).toOption)
          .map(stripBrackets)
          .flatMap(host => Host.fromString(host))
        for {
          portInt <- Option(portEntry).collect { case l: Value.RLong => l.value.toInt }
          port    <- Port.fromInt(portInt)
          nodeIdEntry <- Option(node).collect { case bs: Value.RBulkString => bs }
          nodeId <- Codec.utf8Codec.decode(nodeIdEntry).toOption
        } yield Node(host, port, nodeId)

      case _ => None
    }
  }

  /** Strips brackets from bracketed IPv6 addresses (e.g. "[::1]" → "::1"). */
  private def stripBrackets(s: String): String = {
    if (s.startsWith("[") && s.endsWith("]")) s.substring(1, s.length - 1)
    else s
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
      connections      <- Resource.eval(Ref.of[F, Map[SocketAddress[Host], Cluster.ConnectionEntry[F]]](Map.empty))
      slotMap          <- Resource.eval(Ref.of[F, SlotMap](SlotMap.empty))
      mainConnection   <- Connection.make[F](Network[F].connect(mainAddress), autoReconnect)
      cluster = new ClusterImpl[F](
        supervisor, connections, slotMap,
        mainConnection, mainAddress, autoReconnect
      )
      _ <- Resource.eval(cluster.refresh(false))
    } yield cluster
  }
}
