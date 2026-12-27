package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Sync
import cats.syntax.all._
import dk.alfabetacain.scadis.Client.KillClientFilter
import dk.alfabetacain.scadis.Util.expect
import dk.alfabetacain.scadis.Util.toBS
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import dk.alfabetacain.scadis.parser.Value
import fs2.Stream

// --- Command option types ---

/** SET condition: NX (only if not exists) or XX (only if exists). Mutually exclusive. */
sealed trait SetCondition
object SetCondition {
  case object NX extends SetCondition
  case object XX extends SetCondition
}

/** SET TTL option. Mutually exclusive — pick at most one. */
sealed trait SetTTL
object SetTTL {
  case class EX(seconds: Long) extends SetTTL
  case class PX(millis: Long) extends SetTTL
  case class EXAT(unixSeconds: Long) extends SetTTL
  case class PXAT(unixMillis: Long) extends SetTTL
  case object KEEPTTL extends SetTTL
}

/** Options for SET. Each field is an Option — mutually exclusive groups are unrepresentable. */
case class SetOptions(
    condition: Option[SetCondition] = None,
    ttl: Option[SetTTL] = None
)

/** EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT condition flags. Mutually exclusive. */
sealed trait ExpireCondition
object ExpireCondition {
  case object NX extends ExpireCondition
  case object XX extends ExpireCondition
  case object GT extends ExpireCondition
  case object LT extends ExpireCondition
}

/** Options for EXPIRE-family commands. */
case class ExpireOptions(condition: Option[ExpireCondition] = None)

/** GETEX expiry option. Mutually exclusive — pick at most one. */
sealed trait GetExExpiry
object GetExExpiry {
  case class EX(seconds: Long) extends GetExExpiry
  case class PX(millis: Long) extends GetExExpiry
  case class EXAT(unixSeconds: Long) extends GetExExpiry
  case class PXAT(unixMillis: Long) extends GetExExpiry
  case object PERSIST extends GetExExpiry
}

/** Options for GETEX. */
case class GetExOptions(expiry: Option[GetExExpiry] = None)

/** Unit for geospatial distance queries. */
sealed trait GeoUnit {
  private[scadis] def wireName: String
}
object GeoUnit {
  case object Meters     extends GeoUnit { private[scadis] def wireName = "M"  }
  case object Kilometers extends GeoUnit { private[scadis] def wireName = "KM" }
  case object Feet       extends GeoUnit { private[scadis] def wireName = "FT" }
  case object Miles      extends GeoUnit { private[scadis] def wireName = "MI" }
}

/** Sort order for SORT. */
sealed trait SortOrder {
  private[scadis] def wireName: String
}
object SortOrder {
  case object Asc  extends SortOrder { private[scadis] def wireName = "ASC"  }
  case object Desc extends SortOrder { private[scadis] def wireName = "DESC" }
}

/**
 * Options for SORT. The `by` and `get` patterns are encoded with the same
 * encoder as keys/values. `get` patterns can appear multiple times — each
 * adds one element per result row. When `store` is set, use `sortStore`
 * instead of `sort` since the response shape differs.
 */
case class SortOptions[I](
    by: Option[I] = None,
    limit: Option[(Long, Long)] = None,
    get: List[I] = Nil,
    order: SortOrder = SortOrder.Asc,
    alpha: Boolean = false
)

/**
 * Options for SCAN/HSCAN/SSCAN/ZSCAN. `matchPattern` filters elements
 * server-side (glob-style). `count` is a hint for how many elements
 * to return per batch. `keyType` only applies to SCAN (not HSCAN/SSCAN/ZSCAN).
 */
case class ScanOptions[I](
    matchPattern: Option[I] = None,
    count: Option[Long] = None,
    keyType: Option[String] = None
)

/** Options for COPY. */
case class CopyOptions(
    db: Option[Long] = None,
    replace: Boolean = false
)

// --- Geospatial search types ---

/** Origin for GEOSEARCH: either a member name or explicit coordinates. */
sealed trait GeoSearchOrigin[I]
object GeoSearchOrigin {
  case class FromMember[I](member: I) extends GeoSearchOrigin[I]
  case class FromLonLat[I](lon: Double, lat: Double) extends GeoSearchOrigin[I]
}

/** Search shape for GEOSEARCH: radius or bounding box. */
sealed trait GeoSearchShape
object GeoSearchShape {
  case class ByRadius(radius: Double, unit: GeoUnit) extends GeoSearchShape
  case class ByBox(width: Double, height: Double, unit: GeoUnit) extends GeoSearchShape
}

/** Options for GEOSEARCH. */
case class GeoSearchOptions(
    order: Option[SortOrder] = None,
    count: Option[Long] = None,
    countAny: Boolean = false,
    withCoord: Boolean = false,
    withDist: Boolean = false,
    withHash: Boolean = false
)

/** A single GEOSEARCH result with optional coordinate/distance/hash data. */
case class GeoSearchResult[O](
    member: O,
    coords: Option[(Double, Double)] = None,
    dist: Option[Double] = None,
    hash: Option[Long] = None
)

// --- Sorted set aggregate types ---

/** AGGREGATE option for ZINTER/ZUNION. */
sealed trait ZAggregate {
  private[scadis] def wireName: String
}
object ZAggregate {
  case object Sum extends ZAggregate { private[scadis] def wireName = "SUM" }
  case object Min extends ZAggregate { private[scadis] def wireName = "MIN" }
  case object Max extends ZAggregate { private[scadis] def wireName = "MAX" }
}

/** Options for ZINTER/ZUNION. */
case class ZAggregateOptions(
    weights: Option[List[Double]] = None,
    aggregate: Option[ZAggregate] = None
)

/**
 * User-facing Redis client. Typed commands over an encoder/decoder pair.
 *
 * The same trait is implemented by both single-node and cluster backends —
 * the routing strategy is an infrastructure concern, invisible to callers.
 */
trait RedisClient[F[_], I, O] {
  def get(key: I): F[Option[O]]

  /** SET with optional condition (NX/XX) and TTL (EX/PX/EXAT/PXAT/KEEPTTL). Returns true if set. */
  def set(key: I, value: I, opts: SetOptions = SetOptions()): F[Boolean]

  /** SET with the GET flag — returns the previous value. Always includes GET on the wire. */
  def setGet(key: I, value: I, opts: SetOptions = SetOptions()): F[Option[O]]

  def ping(): F[String]
  def clientId(): F[Long]
  def killClient(filters: NonEmptyList[KillClientFilter], killMe: Boolean): F[Long]

  // --- String commands ---

  def append(key: I, value: I): F[Long]
  def decr(key: I): F[Long]
  def decrBy(key: I, decrement: Long): F[Long]
  def getDel(key: I): F[Option[O]]

  /** GETEX with optional expiry (EX/PX/EXAT/PXAT/PERSIST). Returns the value. */
  def getEx(key: I, opts: GetExOptions = GetExOptions()): F[Option[O]]

  /** Substring between `start` and `end`. The reply is always a (possibly empty) string, never null. */
  def getRange(key: I, start: Long, end: Long): F[O]

  def getSet(key: I, value: I): F[Option[O]]
  def incr(key: I): F[Long]
  def incrBy(key: I, increment: Long): F[Long]

  /** INCRBYFLOAT — increments by a double, returns the new value as a double. */
  def incrByFloat(key: I, increment: Double): F[Double]
  def pSetEx(key: I, milliseconds: Long, value: I): F[Boolean]
  def setEx(key: I, seconds: Long, value: I): F[Boolean]
  def setNx(key: I, value: I): F[Boolean]
  def setRange(key: I, offset: Long, value: I): F[Long]
  def strLen(key: I): F[Long]

  /**
   * MGET — returns values for multiple keys. In cluster mode, all keys must
   * hash to the same slot (Redis returns CROSSSLOT otherwise).
   * Routes by the first key.
   */
  def mget(keys: NonEmptyList[I]): F[List[Option[O]]]

  /**
   * MSET — sets multiple key-value pairs. In cluster mode, all keys must
   * hash to the same slot. Routes by the first key.
   */
  def mset(pairs: NonEmptyList[(I, I)]): F[Boolean]

  // --- Hash commands ---

  def hDel(key: I, field: I): F[Long]

  /** HDEL with multiple fields. Returns the number of fields removed. */
  def hDelMany(key: I, fields: NonEmptyList[I]): F[Long]
  def hExists(key: I, field: I): F[Boolean]
  def hGet(key: I, field: I): F[Option[O]]

  /** HMGET — returns values for multiple fields. None for missing fields. */
  def hMget(key: I, fields: NonEmptyList[I]): F[List[Option[O]]]

  /** All fields and values as one flat, alternating list: field, value, field, value, ... */
  def hGetAll(key: I): F[List[O]]

  def hIncrBy(key: I, field: I, increment: Long): F[Long]

  /** HINCRBYFLOAT — increments a hash field by a double, returns the new value. */
  def hIncrByFloat(key: I, field: I, increment: Double): F[Double]
  def hKeys(key: I): F[List[O]]
  def hLen(key: I): F[Long]
  def hSet(key: I, field: I, value: I): F[Long]

  /** HSET with multiple field-value pairs. Returns the number of new fields added. */
  def hSetMany(key: I, pairs: NonEmptyList[(I, I)]): F[Long]
  def hSetNx(key: I, field: I, value: I): F[Boolean]
  def hStrLen(key: I, field: I): F[Long]
  def hVals(key: I): F[List[O]]

  // --- List commands ---

  def lIndex(key: I, index: Long): F[Option[O]]
  def lLen(key: I): F[Long]

  /** Basic LPOP without the optional count — pops a single element. */
  def lPop(key: I): F[Option[O]]

  /** LPOP with count — pops up to `count` elements, returns them as a list. */
  def lPopCount(key: I, count: Long): F[List[O]]

  def lPush(key: I, element: I): F[Long]

  /** LPUSH with multiple elements. Returns the list length after the push. */
  def lPushMany(key: I, elements: NonEmptyList[I]): F[Long]

  def lPushX(key: I, element: I): F[Long]
  def lRange(key: I, start: Long, stop: Long): F[List[O]]
  def lRem(key: I, count: Long, element: I): F[Long]
  def lSet(key: I, index: Long, element: I): F[Boolean]
  def lTrim(key: I, start: Long, stop: Long): F[Boolean]

  /** Basic RPOP without the optional count — pops a single element. */
  def rPop(key: I): F[Option[O]]

  /** RPOP with count — pops up to `count` elements, returns them as a list. */
  def rPopCount(key: I, count: Long): F[List[O]]

  def rPush(key: I, element: I): F[Long]

  /** RPUSH with multiple elements. Returns the list length after the push. */
  def rPushMany(key: I, elements: NonEmptyList[I]): F[Long]

  def rPushX(key: I, element: I): F[Long]

  // --- Set commands ---

  def sAdd(key: I, member: I): F[Long]

  /** SADD with multiple members. Returns the number of new members added. */
  def sAddMany(key: I, members: NonEmptyList[I]): F[Long]
  def sCard(key: I): F[Long]
  def sIsMember(key: I, member: I): F[Boolean]
  def sMembers(key: I): F[List[O]]

  /** Basic SPOP without the optional count — pops a single member. */
  def sPop(key: I): F[Option[O]]

  /** SPOP with count — pops up to `count` members, returns them as a list. */
  def sPopCount(key: I, count: Long): F[List[O]]

  /** Basic SRANDMEMBER without the optional count — returns a single member. */
  def sRandMember(key: I): F[Option[O]]

  /** SRANDMEMBER with count — returns up to `count` random members as a list. */
  def sRandMemberCount(key: I, count: Long): F[List[O]]

  def sRem(key: I, member: I): F[Long]

  /** SREM with multiple members. Returns the number of members removed. */
  def sRemMany(key: I, members: NonEmptyList[I]): F[Long]

  /**
   * SDIFF — members in the first set but not in the others.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def sDiff(keys: NonEmptyList[I]): F[List[O]]

  /**
   * SINTER — members present in all sets.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def sInter(keys: NonEmptyList[I]): F[List[O]]

  /**
   * SUNION — members present in any set.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def sUnion(keys: NonEmptyList[I]): F[List[O]]

  // --- Sorted set commands ---

  /** ZADD — adds a member with a score. Returns true if the member was new. */
  def zAdd(key: I, score: Double, member: I): F[Boolean]

  def zCard(key: I): F[Long]

  /** Basic ZRANGE by rank; the BYSCORE/BYLEX/REV/LIMIT/WITHSCORES variants are not modeled. */
  def zRange(key: I, start: Long, stop: Long): F[List[O]]

  /** ZRANGE with WITHSCORES — returns (member, score) pairs. */
  def zRangeWithScores(key: I, start: Long, stop: Long): F[List[(O, Double)]]

  /** Basic ZRANK without WITHSCORE. None when the member is absent. */
  def zRank(key: I, member: I): F[Option[Long]]

  /** ZRANK with WITHSCORE — returns (rank, score) pair. None when the member is absent. */
  def zRankWithScore(key: I, member: I): F[Option[(Long, Double)]]

  def zRem(key: I, member: I): F[Long]

  /** ZREM with multiple members. Returns the number of members removed. */
  def zRemMany(key: I, members: NonEmptyList[I]): F[Long]
  def zRemRangeByRank(key: I, start: Long, stop: Long): F[Long]

  /** Basic ZREVRANGE by rank; the WITHSCORES variant is not modeled. */
  def zRevRange(key: I, start: Long, stop: Long): F[List[O]]

  /** ZREVRANGE with WITHSCORES — returns (member, score) pairs. */
  def zRevRangeWithScores(key: I, start: Long, stop: Long): F[List[(O, Double)]]

  /** Basic ZREVRANK without WITHSCORE. None when the member is absent. */
  def zRevRank(key: I, member: I): F[Option[Long]]

  /** ZREVRANK with WITHSCORE — returns (rank, score) pair. None when the member is absent. */
  def zRevRankWithScore(key: I, member: I): F[Option[(Long, Double)]]

  /** ZSCORE — returns the score of a member. None when the member is absent. */
  def zScore(key: I, member: I): F[Option[Double]]

  /** ZINCRBY — increments a member's score, returns the new score. */
  def zIncrBy(key: I, increment: Double, member: I): F[Double]

  // --- Bitmap commands ---

  /** Basic BITCOUNT over the whole value; the start/end/BYTE/BIT variants are not modeled. */
  def bitCount(key: I): F[Long]

  /** Basic BITPOS. Returns the position of the first bit matching `bit`, or -1 when there is none. */
  def bitPos(key: I, bit: Boolean): F[Long]

  def getBit(key: I, offset: Long): F[Boolean]

  /** Sets the bit at `offset` and returns its previous value. */
  def setBit(key: I, offset: Long, value: Boolean): F[Boolean]

  // --- HyperLogLog commands ---

  /** Adds `element`. Returns true when the HyperLogLog representation was altered. */
  def pfAdd(key: I, element: I): F[Boolean]

  /** PFADD with multiple elements. Returns true when the representation was altered. */
  def pfAddMany(key: I, elements: NonEmptyList[I]): F[Boolean]

  def pfCount(key: I): F[Long]

  // --- Geospatial commands ---

  /** GEOADD — adds a member at (longitude, latitude). Returns true if the member was new. */
  def geoAdd(key: I, longitude: Double, latitude: Double, member: I): F[Boolean]

  /** GEOADD with multiple entries. Returns the number of new members added. */
  def geoAddMany(key: I, entries: NonEmptyList[(Double, Double, I)]): F[Long]

  /**
   * GEODIST — distance between two members in the given unit.
   * None when either member is missing.
   */
  def geoDist(key: I, member1: I, member2: I, unit: GeoUnit): F[Option[Double]]

  /**
   * GEOHASH — geohash strings for the given members.
   * None for members that don't exist.
   */
  def geoHash(key: I, members: NonEmptyList[I]): F[List[Option[String]]]

  /**
   * GEOPOS — (longitude, latitude) pairs for the given members.
   * None for members that don't exist.
   */
  def geoPos(key: I, members: NonEmptyList[I]): F[List[Option[(Double, Double)]]]

  // --- Sort commands ---

  /**
   * SORT — returns sorted elements. With `get` patterns, returns the
   * GET results instead of the elements themselves.
   * For STORE, use `sortStore`.
   */
  def sort(key: I, opts: SortOptions[I] = SortOptions()): F[List[O]]

  /**
   * SORT with STORE — stores the result at `dest`, returns the number
   * of elements stored.
   */
  def sortStore(key: I, dest: I, opts: SortOptions[I] = SortOptions()): F[Long]

  // --- Scan commands ---

  /**
   * SCAN — incrementally iterate over all keys matching the options.
   * Returns a stream that handles cursor pagination internally.
   * In cluster mode, scans only the node that receives the command.
   */
  def scan(opts: ScanOptions[I] = ScanOptions()): Stream[F, O]

  /**
   * HSCAN — incrementally iterate over hash field-value pairs.
   * Returns a stream of (field, value) tuples.
   */
  def hScan(key: I, opts: ScanOptions[I] = ScanOptions()): Stream[F, (O, O)]

  /**
   * SSCAN — incrementally iterate over set members.
   */
  def sScan(key: I, opts: ScanOptions[I] = ScanOptions()): Stream[F, O]

  /**
   * ZSCAN — incrementally iterate over sorted set member-score pairs.
   * Returns a stream of (member, score) tuples.
   */
  def zScan(key: I, opts: ScanOptions[I] = ScanOptions()): Stream[F, (O, Double)]

  // --- Additional quick-win commands ---

  /** SORT_RO — read-only variant of SORT (no STORE). Same options as `sort`. */
  def sortRo(key: I, opts: SortOptions[I] = SortOptions()): F[List[O]]

  /** TIME — returns (unix seconds, microseconds). */
  def time(): F[(Long, Long)]

  /** INFO — returns server info as a decoded string. Optional section filter. */
  def info(section: Option[String] = None): F[O]

  /** ZMSCORE — returns scores for multiple members. None for missing members. */
  def zmScore(key: I, members: NonEmptyList[I]): F[List[Option[Double]]]

  /**
   * PFMERGE — merges multiple HyperLogLogs into dest.
   * In cluster mode, all keys must hash to the same slot. Routes by dest.
   */
  def pfMerge(dest: I, sources: NonEmptyList[I]): F[Boolean]

  /**
   * MSETNX — sets multiple keys only if none exist. Returns true if all were set.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def mSetNx(pairs: NonEmptyList[(I, I)]): F[Boolean]

  /**
   * SINTERCARD — cardinality of the intersection. Optional LIMIT stops early.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def sInterCard(keys: NonEmptyList[I], limit: Option[Long] = None): F[Long]

  /** HRANDFIELD — returns a single random field. None when the key is empty. */
  def hRandField(key: I): F[Option[O]]

  /** HRANDFIELD with count — returns up to `count` random fields. */
  def hRandFieldCount(key: I, count: Long): F[List[O]]

  /** HRANDFIELD with count and WITHVALUES — returns (field, value) pairs. */
  def hRandFieldCountWithValues(key: I, count: Long): F[List[(O, O)]]

  /**
   * COPY — copies a key to another. Returns true if copied.
   * In cluster mode, both keys must hash to the same slot. Routes by source.
   */
  def copy(source: I, dest: I, opts: CopyOptions = CopyOptions()): F[Boolean]

  /** SCRIPT LOAD — loads a script, returns its SHA1 digest as a hex string. */
  def scriptLoad(script: I): F[String]

  /** LCS — returns the longest common subsequence of two string values. */
  def lcs(key1: I, key2: I): F[O]

  /** LCS with LEN — returns the length of the longest common subsequence. */
  def lcsLen(key1: I, key2: I): F[Long]

  // --- Geospatial search ---

  /**
   * GEOSEARCH — search for members within a radius or bounding box.
   * Returns results with optional coordinate/distance/hash data
   * depending on the `withCoord`/`withDist`/`withHash` flags in opts.
   */
  def geoSearch(
      key: I,
      origin: GeoSearchOrigin[I],
      shape: GeoSearchShape,
      opts: GeoSearchOptions = GeoSearchOptions()
  ): F[List[GeoSearchResult[O]]]

  /**
   * GEOSEARCHSTORE — search and store results at `dest`.
   * Returns the number of elements stored.
   * In cluster mode, both keys must hash to the same slot. Routes by source.
   */
  def geoSearchStore(
      dest: I,
      source: I,
      origin: GeoSearchOrigin[I],
      shape: GeoSearchShape,
      opts: GeoSearchOptions = GeoSearchOptions(),
      storeDist: Boolean = false
  ): F[Long]

  // --- Sorted set aggregate operations ---

  /**
   * ZINTER — intersection of multiple sorted sets.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def zInter(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[O]]

  /** ZINTER with WITHSCORES — returns (member, score) pairs. */
  def zInterWithScores(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[(O, Double)]]

  /**
   * ZUNION — union of multiple sorted sets.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def zUnion(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[O]]

  /** ZUNION with WITHSCORES — returns (member, score) pairs. */
  def zUnionWithScores(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[(O, Double)]]

  /**
   * ZDIFF — difference of multiple sorted sets.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def zDiff(keys: NonEmptyList[I]): F[List[O]]

  /** ZDIFF with WITHSCORES — returns (member, score) pairs. */
  def zDiffWithScores(keys: NonEmptyList[I]): F[List[(O, Double)]]

  /**
   * ZRANGESTORE — copy a sorted set range to another key.
   * Returns the number of elements stored.
   * In cluster mode, both keys must hash to the same slot. Routes by source.
   */
  def zRangeStore(dest: I, source: I, min: Long, max: Long): F[Long]

  // --- Config commands ---

  /** CONFIG GET — returns (parameter, value) pairs. */
  def configGet(parameters: NonEmptyList[String]): F[List[(String, String)]]

  /** CONFIG SET — sets configuration parameters. Returns true on success. */
  def configSet(pairs: NonEmptyList[(String, String)]): F[Boolean]

  // --- Connection commands ---

  def echo(message: I): F[O]
  def select(index: Long): F[Boolean]

  // --- Pub/Sub ---

  /**
   * PUBLISH — post a message to a channel. Returns the number of subscribers
   * that received the message. Use a separate [[Subscriber]] resource for
   * receiving messages.
   */
  def publish(channel: I, message: I): F[Long]

  // --- Server commands ---

  def dbSize(): F[Long]

  /** Basic FLUSHDB without the ASYNC/SYNC flag. */
  def flushDb(): F[Boolean]

  /** Basic FLUSHALL without the ASYNC/SYNC flag. */
  def flushAll(): F[Boolean]

  def lastSave(): F[Long]

  // --- Generic (key) commands ---

  def del(key: I): F[Long]

  /**
   * DEL with multiple keys. In cluster mode, all keys must hash to the same slot.
   * Routes by the first key.
   */
  def delMany(keys: NonEmptyList[I]): F[Long]

  def exists(key: I): F[Boolean]

  /**
   * EXISTS with multiple keys — returns the count of existing keys.
   * In cluster mode, all keys must hash to the same slot. Routes by the first key.
   */
  def existsMany(keys: NonEmptyList[I]): F[Long]

  /** EXPIRE with optional condition (NX/XX/GT/LT). False when the key is missing. */
  def expire(key: I, seconds: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean]

  /** EXPIREAT with optional condition (NX/XX/GT/LT). */
  def expireAt(key: I, timestamp: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean]

  /** Expiry as a Unix timestamp in seconds; -1 when the key has no expiry, -2 when it is missing. */
  def expireTime(key: I): F[Long]

  /**
   * Named `keyType` because `type` is a reserved word.
   * One of "string", "list", "set", "zset", "hash", "stream", "none".
   */
  def keyType(key: I): F[String]

  def persist(key: I): F[Boolean]

  /** PEXPIRE with optional condition (NX/XX/GT/LT). */
  def pExpire(key: I, milliseconds: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean]

  /** PEXPIREAT with optional condition (NX/XX/GT/LT). */
  def pExpireAt(key: I, timestamp: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean]

  /** Expiry as a Unix timestamp in milliseconds; -1 when the key has no expiry, -2 when it is missing. */
  def pExpireTime(key: I): F[Long]

  /** Time to live in milliseconds; -1 when the key has no expiry, -2 when it is missing. */
  def pTtl(key: I): F[Long]

  /** Routes by the source key; in cluster mode both keys must hash to the same slot. */
  def rename(key: I, newKey: I): F[Boolean]

  /** Routes by the source key; in cluster mode both keys must hash to the same slot. */
  def renameNx(key: I, newKey: I): F[Boolean]

  def touch(key: I): F[Long]

  /**
   * TOUCH with multiple keys. In cluster mode, all keys must hash to the same slot.
   * Routes by the first key.
   */
  def touchMany(keys: NonEmptyList[I]): F[Long]

  /** Time to live in seconds; -1 when the key has no expiry, -2 when it is missing. */
  def ttl(key: I): F[Long]

  def unlink(key: I): F[Long]

  /**
   * UNLINK with multiple keys. In cluster mode, all keys must hash to the same slot.
   * Routes by the first key.
   */
  def unlinkMany(keys: NonEmptyList[I]): F[Long]
}

/**
 * Internal escape hatch for sending raw RESP commands. Not part of the
 * public API — exposed as `private[scadis]` for testing and internal use.
 */
private[scadis] trait RawCommands[F[_]] {
  def raw(arguments: NonEmptyList[Value.RBulkString]): F[Value]
}

/**
 * Abstraction over "where does this command go?"
 *
 * Single-node: always the one connection, key is ignored.
 * Cluster: routes by key slot when a key is present, falls back to
 *          the main address otherwise. Handles MOVED/ASK redirects.
 */
private[scadis] trait Router[F[_]] {
  def send(args: NonEmptyList[Value.RBulkString], key: Option[Value.RBulkString]): F[Value]

  /**
   * Send functions for each node that should be scanned in a full
   * keyspace SCAN. Single node returns one; cluster returns one per
   * master so the caller can fan out and concatenate results.
   */
  def scanSends: F[List[NonEmptyList[Value.RBulkString] => F[Value]]]
}

/** Routes everything to a single connection, ignoring the key. */
private[scadis] class SingleNodeRouter[F[_]: Sync](conn: Connection[F]) extends Router[F] {
  override def send(
      args: NonEmptyList[Value.RBulkString],
      key: Option[Value.RBulkString]
  ): F[Value] = conn.send(args)

  override def scanSends: F[List[NonEmptyList[Value.RBulkString] => F[Value]]] =
    Sync[F].pure(List(conn.send))
}

/**
 * Shared implementation of all typed commands, parameterized by a Router.
 * The only difference between single-node and cluster backends is the
 * Router instance — everything else is defined here once.
 */
private[scadis] class RedisClientImpl[F[_]: Sync, I, O](
    router: Router[F],
    encoder: Encoder[I],
    decoder: Decoder[O]
) extends RedisClient[F, I, O]
    with RawCommands[F] {

  private def encode(input: I): Value.RBulkString = encoder.encode(input)

  /** Encodes a Double as its string representation (Redis accepts this for scores/increments). */
  private def encodeDouble(d: Double): Value.RBulkString = toBS(d.toString)

  /** Decodes a bulk string reply as a Double. */
  private def decodeDouble(result: Value.RBulkString): Option[Double] =
    scala.util.Try(new String(result.value, "US-ASCII").toDouble).toOption

  /**
   * Decodes every bulk string of an array reply. Elements that fail to decode
   * are dropped — the same trade-off `get` makes with `.toOption`.
   */
  private def decodeList(items: List[Value]): List[O] =
    items
      .collect { case result: Value.RBulkString => result }
      .flatMap(result => decoder.decode(result).toOption)

  /** Decodes a mandatory single-bulk-string reply, raising decode failures through `F`. */
  private def decodeOrRaise(result: Value.RBulkString): F[O] =
    decoder.decode(result).fold(e => Sync[F].raiseError[O](e), value => Sync[F].pure(value))

  /** Expects a single bulk-string reply and decodes it to `O`. */
  private def expectDecoded(action: F[Value]): F[O] = {
    val bulkString: PartialFunction[Value, Value.RBulkString] = { case result: Value.RBulkString => result }
    Sync[F].flatMap(expect(action, bulkString))(decodeOrRaise)
  }

  /** Expects a single bulk-string reply and decodes it as a Double. */
  private def expectDouble(action: F[Value]): F[Double] = {
    val bulkString: PartialFunction[Value, Value.RBulkString] = { case result: Value.RBulkString => result }
    Sync[F].flatMap(expect(action, bulkString)) { result =>
      decodeDouble(result) match {
        case Some(d) => Sync[F].pure(d)
        case None    => Sync[F].raiseError(new DecodingException(s"Cannot parse response as double: $result"))
      }
    }
  }

  /**
   * Parses a flat array of alternating member/score bulk strings into (O, Double) pairs.
   * Used by ZRANGE/ZREVRANGE WITHSCORES. Scores are parsed from their string representation.
   */
  private def decodeScorePairs(items: List[Value]): List[(O, Double)] = {
    val bulkStrings = items.collect { case result: Value.RBulkString => result }
    bulkStrings.grouped(2).toList.flatMap {
      case List(member, score) =>
        val memberOpt = decoder.decode(member).toOption
        val scoreOpt = scala.util.Try(new String(score.value, "US-ASCII").toDouble).toOption
        (memberOpt, scoreOpt) match {
          case (Some(m), Some(s)) => Some((m, s))
          case _                  => None
        }
      case _ => None
    }
  }

  override def raw(arguments: NonEmptyList[Value.RBulkString]): F[Value] =
    router.send(arguments, None)

  override def get(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("GET"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def set(key: I, value: I, opts: SetOptions = SetOptions()): F[Boolean] = {
    val encodedKey = encode(key)
    val base = NonEmptyList.of(toBS("SET"), encodedKey, encode(value))
    val withCondition = opts.condition.fold(base)(c => base :+ toBS(setConditionStr(c)))
    val args = opts.ttl.fold(withCondition)(t => withCondition ++ setTtlArgs(t))
    expect(
      router.send(args, Some(encodedKey)),
      {
        case simple: Value.RString => simple.value == "OK"
        case Value.RNull           => false
      }
    )
  }

  override def setGet(key: I, value: I, opts: SetOptions = SetOptions()): F[Option[O]] = {
    val encodedKey = encode(key)
    val base = NonEmptyList.of(toBS("SET"), encodedKey, encode(value))
    val withCondition = opts.condition.fold(base)(c => base :+ toBS(setConditionStr(c)))
    val withGet = withCondition :+ toBS("GET")
    val args = opts.ttl.fold(withGet)(t => withGet ++ setTtlArgs(t))
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  private def setConditionStr(c: SetCondition): String = c match {
    case SetCondition.NX => "NX"
    case SetCondition.XX => "XX"
  }

  private def setTtlArgs(ttl: SetTTL): List[Value.RBulkString] = ttl match {
    case SetTTL.EX(seconds)      => List(toBS("EX"), toBS(seconds.toString))
    case SetTTL.PX(millis)       => List(toBS("PX"), toBS(millis.toString))
    case SetTTL.EXAT(unixSec)    => List(toBS("EXAT"), toBS(unixSec.toString))
    case SetTTL.PXAT(unixMillis) => List(toBS("PXAT"), toBS(unixMillis.toString))
    case SetTTL.KEEPTTL          => List(toBS("KEEPTTL"))
  }

  override def ping(): F[String] = {
    expect(
      router.send(NonEmptyList.of(toBS("PING")), None),
      {
        case simple: Value.RString => simple.value
      }
    )
  }

  override def clientId(): F[Long] = {
    expect(
      router.send(NonEmptyList.of(toBS("CLIENT"), toBS("ID")), None),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def killClient(filters: NonEmptyList[KillClientFilter], killMe: Boolean): F[Long] = {
    val encodedFilters = filters.map {
      case KillClientFilter.Id(value) => toBS(value.toString())
    }
    expect(
      router.send(
        NonEmptyList.of(toBS("CLIENT"), toBS("KILL"), toBS("ID")) ++ encodedFilters.toList ++ List(
          toBS("SKIPME"),
          toBS(if (killMe) "yes" else "no")
        ),
        None
      ),
      {
        case simple: Value.RString => if (simple.value == "OK") 1 else 0
        case number: Value.RLong   => number.value
      }
    )
  }

  // --- String commands ---

  override def append(key: I, value: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("APPEND"), encodedKey, encode(value)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def decr(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("DECR"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def decrBy(key: I, decrement: Long): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("DECRBY"), encodedKey, toBS(decrement.toString)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def getDel(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("GETDEL"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def getEx(key: I, opts: GetExOptions = GetExOptions()): F[Option[O]] = {
    val encodedKey = encode(key)
    val base = NonEmptyList.of(toBS("GETEX"), encodedKey)
    val args = opts.expiry.fold(base)(e => base ++ getExExpiryArgs(e))
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  private def getExExpiryArgs(expiry: GetExExpiry): List[Value.RBulkString] = expiry match {
    case GetExExpiry.EX(seconds)      => List(toBS("EX"), toBS(seconds.toString))
    case GetExExpiry.PX(millis)       => List(toBS("PX"), toBS(millis.toString))
    case GetExExpiry.EXAT(unixSec)    => List(toBS("EXAT"), toBS(unixSec.toString))
    case GetExExpiry.PXAT(unixMillis) => List(toBS("PXAT"), toBS(unixMillis.toString))
    case GetExExpiry.PERSIST          => List(toBS("PERSIST"))
  }

  override def getRange(key: I, start: Long, end: Long): F[O] = {
    val encodedKey = encode(key)
    expectDecoded(
      router.send(
        NonEmptyList.of(toBS("GETRANGE"), encodedKey, toBS(start.toString), toBS(end.toString)),
        Some(encodedKey)
      )
    )
  }

  override def getSet(key: I, value: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("GETSET"), encodedKey, encode(value)), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def incr(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("INCR"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def incrBy(key: I, increment: Long): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("INCRBY"), encodedKey, toBS(increment.toString)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def incrByFloat(key: I, increment: Double): F[Double] = {
    val encodedKey = encode(key)
    expectDouble(
      router.send(NonEmptyList.of(toBS("INCRBYFLOAT"), encodedKey, encodeDouble(increment)), Some(encodedKey))
    )
  }

  override def pSetEx(key: I, milliseconds: Long, value: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("PSETEX"), encodedKey, toBS(milliseconds.toString), encode(value)),
        Some(encodedKey)
      ),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def setEx(key: I, seconds: Long, value: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("SETEX"), encodedKey, toBS(seconds.toString), encode(value)),
        Some(encodedKey)
      ),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def setNx(key: I, value: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SETNX"), encodedKey, encode(value)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def setRange(key: I, offset: Long, value: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("SETRANGE"), encodedKey, toBS(offset.toString), encode(value)),
        Some(encodedKey)
      ),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def strLen(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("STRLEN"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def mget(keys: NonEmptyList[I]): F[List[Option[O]]] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("MGET"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case Value.RArray(items) =>
          items.map {
            case Value.RNull               => Option.empty
            case result: Value.RBulkString => decoder.decode(result).toOption
            case _                         => Option.empty
          }
      }
    )
  }

  override def mset(pairs: NonEmptyList[(I, I)]): F[Boolean] = {
    val encodedPairs = pairs.map { case (k, v) => (encode(k), encode(v)) }
    val firstKey = encodedPairs.head._1
    val args = NonEmptyList(
      toBS("MSET"),
      encodedPairs.toList.flatMap { case (k, v) => List(k, v) }
    )
    expect(
      router.send(args, Some(firstKey)),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  // --- Hash commands ---

  override def hDel(key: I, field: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HDEL"), encodedKey, encode(field)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hDelMany(key: I, fields: NonEmptyList[I]): F[Long] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("HDEL"), encodedKey :: fields.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hExists(key: I, field: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HEXISTS"), encodedKey, encode(field)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def hGet(key: I, field: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HGET"), encodedKey, encode(field)), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def hMget(key: I, fields: NonEmptyList[I]): F[List[Option[O]]] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("HMGET"), encodedKey :: fields.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RArray(items) =>
          items.map {
            case Value.RNull               => Option.empty
            case result: Value.RBulkString => decoder.decode(result).toOption
            case _                         => Option.empty
          }
      }
    )
  }

  override def hGetAll(key: I): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HGETALL"), encodedKey), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def hIncrBy(key: I, field: I, increment: Long): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("HINCRBY"), encodedKey, encode(field), toBS(increment.toString)),
        Some(encodedKey)
      ),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hIncrByFloat(key: I, field: I, increment: Double): F[Double] = {
    val encodedKey = encode(key)
    expectDouble(
      router.send(
        NonEmptyList.of(toBS("HINCRBYFLOAT"), encodedKey, encode(field), encodeDouble(increment)),
        Some(encodedKey)
      )
    )
  }

  override def hKeys(key: I): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HKEYS"), encodedKey), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def hLen(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HLEN"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hSet(key: I, field: I, value: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HSET"), encodedKey, encode(field), encode(value)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hSetMany(key: I, pairs: NonEmptyList[(I, I)]): F[Long] = {
    val encodedKey = encode(key)
    val encodedPairs = pairs.toList.flatMap { case (f, v) => List(encode(f), encode(v)) }
    val args = NonEmptyList(toBS("HSET"), encodedKey :: encodedPairs)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hSetNx(key: I, field: I, value: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HSETNX"), encodedKey, encode(field), encode(value)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def hStrLen(key: I, field: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HSTRLEN"), encodedKey, encode(field)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hVals(key: I): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HVALS"), encodedKey), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  // --- List commands ---

  override def lIndex(key: I, index: Long): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("LINDEX"), encodedKey, toBS(index.toString)), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def lLen(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("LLEN"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def lPop(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("LPOP"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def lPopCount(key: I, count: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("LPOP"), encodedKey, toBS(count.toString)), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
        case Value.RNull         => List.empty
      }
    )
  }

  override def lPush(key: I, element: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("LPUSH"), encodedKey, encode(element)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def lPushMany(key: I, elements: NonEmptyList[I]): F[Long] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("LPUSH"), encodedKey :: elements.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def lPushX(key: I, element: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("LPUSHX"), encodedKey, encode(element)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def lRange(key: I, start: Long, stop: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("LRANGE"), encodedKey, toBS(start.toString), toBS(stop.toString)),
        Some(encodedKey)
      ),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def lRem(key: I, count: Long, element: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("LREM"), encodedKey, toBS(count.toString), encode(element)),
        Some(encodedKey)
      ),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def lSet(key: I, index: Long, element: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("LSET"), encodedKey, toBS(index.toString), encode(element)),
        Some(encodedKey)
      ),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def lTrim(key: I, start: Long, stop: Long): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("LTRIM"), encodedKey, toBS(start.toString), toBS(stop.toString)),
        Some(encodedKey)
      ),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def rPop(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("RPOP"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def rPopCount(key: I, count: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("RPOP"), encodedKey, toBS(count.toString)), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
        case Value.RNull         => List.empty
      }
    )
  }

  override def rPush(key: I, element: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("RPUSH"), encodedKey, encode(element)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def rPushMany(key: I, elements: NonEmptyList[I]): F[Long] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("RPUSH"), encodedKey :: elements.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def rPushX(key: I, element: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("RPUSHX"), encodedKey, encode(element)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Set commands ---

  override def sAdd(key: I, member: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SADD"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def sAddMany(key: I, members: NonEmptyList[I]): F[Long] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("SADD"), encodedKey :: members.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def sCard(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SCARD"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def sIsMember(key: I, member: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SISMEMBER"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def sMembers(key: I): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SMEMBERS"), encodedKey), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def sPop(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SPOP"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def sPopCount(key: I, count: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SPOP"), encodedKey, toBS(count.toString)), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
        case Value.RNull         => List.empty
      }
    )
  }

  override def sRandMember(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SRANDMEMBER"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def sRandMemberCount(key: I, count: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SRANDMEMBER"), encodedKey, toBS(count.toString)), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
        case Value.RNull         => List.empty
      }
    )
  }

  override def sRem(key: I, member: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SREM"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def sRemMany(key: I, members: NonEmptyList[I]): F[Long] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("SREM"), encodedKey :: members.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def sDiff(keys: NonEmptyList[I]): F[List[O]] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("SDIFF"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def sInter(keys: NonEmptyList[I]): F[List[O]] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("SINTER"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def sUnion(keys: NonEmptyList[I]): F[List[O]] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("SUNION"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  // --- Sorted set commands ---

  override def zAdd(key: I, score: Double, member: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("ZADD"), encodedKey, encodeDouble(score), encode(member)),
        Some(encodedKey)
      ),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def zCard(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZCARD"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def zRange(key: I, start: Long, stop: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("ZRANGE"), encodedKey, toBS(start.toString), toBS(stop.toString)),
        Some(encodedKey)
      ),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def zRangeWithScores(key: I, start: Long, stop: Long): F[List[(O, Double)]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("ZRANGE"), encodedKey, toBS(start.toString), toBS(stop.toString), toBS("WITHSCORES")),
        Some(encodedKey)
      ),
      {
        case Value.RArray(items) => decodeScorePairs(items)
      }
    )
  }

  override def zRank(key: I, member: I): F[Option[Long]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZRANK"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case Value.RNull         => Option.empty
        case number: Value.RLong => Some(number.value)
      }
    )
  }

  override def zRankWithScore(key: I, member: I): F[Option[(Long, Double)]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZRANK"), encodedKey, encode(member), toBS("WITHSCORE")), Some(encodedKey)),
      {
        case Value.RNull => Option.empty
        case Value.RArray(List(Value.RLong(rank), score: Value.RBulkString)) =>
          decodeDouble(score).map(s => (rank, s))
      }
    )
  }

  override def zRem(key: I, member: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZREM"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def zRemMany(key: I, members: NonEmptyList[I]): F[Long] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("ZREM"), encodedKey :: members.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def zRemRangeByRank(key: I, start: Long, stop: Long): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("ZREMRANGEBYRANK"), encodedKey, toBS(start.toString), toBS(stop.toString)),
        Some(encodedKey)
      ),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def zRevRange(key: I, start: Long, stop: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("ZREVRANGE"), encodedKey, toBS(start.toString), toBS(stop.toString)),
        Some(encodedKey)
      ),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def zRevRangeWithScores(key: I, start: Long, stop: Long): F[List[(O, Double)]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("ZREVRANGE"), encodedKey, toBS(start.toString), toBS(stop.toString), toBS("WITHSCORES")),
        Some(encodedKey)
      ),
      {
        case Value.RArray(items) => decodeScorePairs(items)
      }
    )
  }

  override def zRevRank(key: I, member: I): F[Option[Long]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZREVRANK"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case Value.RNull         => Option.empty
        case number: Value.RLong => Some(number.value)
      }
    )
  }

  override def zRevRankWithScore(key: I, member: I): F[Option[(Long, Double)]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZREVRANK"), encodedKey, encode(member), toBS("WITHSCORE")), Some(encodedKey)),
      {
        case Value.RNull => Option.empty
        case Value.RArray(List(Value.RLong(rank), score: Value.RBulkString)) =>
          decodeDouble(score).map(s => (rank, s))
      }
    )
  }

  override def zScore(key: I, member: I): F[Option[Double]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZSCORE"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decodeDouble(result)
      }
    )
  }

  override def zIncrBy(key: I, increment: Double, member: I): F[Double] = {
    val encodedKey = encode(key)
    expectDouble(
      router.send(
        NonEmptyList.of(toBS("ZINCRBY"), encodedKey, encodeDouble(increment), encode(member)),
        Some(encodedKey)
      )
    )
  }

  // --- Bitmap commands ---

  override def bitCount(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("BITCOUNT"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def bitPos(key: I, bit: Boolean): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("BITPOS"), encodedKey, toBS(if (bit) "1" else "0")), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def getBit(key: I, offset: Long): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("GETBIT"), encodedKey, toBS(offset.toString)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def setBit(key: I, offset: Long, value: Boolean): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("SETBIT"), encodedKey, toBS(offset.toString), toBS(if (value) "1" else "0")),
        Some(encodedKey)
      ),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  // --- HyperLogLog commands ---

  override def pfAdd(key: I, element: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PFADD"), encodedKey, encode(element)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def pfAddMany(key: I, elements: NonEmptyList[I]): F[Boolean] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("PFADD"), encodedKey :: elements.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def pfCount(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PFCOUNT"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Geospatial commands ---

  override def geoAdd(key: I, longitude: Double, latitude: Double, member: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(
          toBS("GEOADD"),
          encodedKey,
          encodeDouble(longitude),
          encodeDouble(latitude),
          encode(member)
        ),
        Some(encodedKey)
      ),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def geoAddMany(key: I, entries: NonEmptyList[(Double, Double, I)]): F[Long] = {
    val encodedKey = encode(key)
    val encodedEntries = entries.toList.flatMap { case (lon, lat, member) =>
      List(encodeDouble(lon), encodeDouble(lat), encode(member))
    }
    val args = NonEmptyList(toBS("GEOADD"), encodedKey :: encodedEntries)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def geoDist(key: I, member1: I, member2: I, unit: GeoUnit): F[Option[Double]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(
          toBS("GEODIST"),
          encodedKey,
          encode(member1),
          encode(member2),
          toBS(unit.wireName)
        ),
        Some(encodedKey)
      ),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decodeDouble(result)
      }
    )
  }

  override def geoHash(key: I, members: NonEmptyList[I]): F[List[Option[String]]] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("GEOHASH"), encodedKey :: members.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RArray(items) =>
          items.map {
            case Value.RNull               => Option.empty
            case result: Value.RBulkString =>
              scala.util.Try(new String(result.value, "US-ASCII")).toOption
            case _ => Option.empty
          }
      }
    )
  }

  override def geoPos(key: I, members: NonEmptyList[I]): F[List[Option[(Double, Double)]]] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("GEOPOS"), encodedKey :: members.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RArray(items) =>
          items.map {
            case Value.RNull => Option.empty
            case Value.RArray(List(lon: Value.RBulkString, lat: Value.RBulkString)) =>
              (decodeDouble(lon), decodeDouble(lat)) match {
                case (Some(lo), Some(la)) => Some((lo, la))
                case _                    => None
              }
            case _ => Option.empty
          }
      }
    )
  }

  // --- Sort commands ---

  private def sortArgs(key: Value.RBulkString, opts: SortOptions[I]): NonEmptyList[Value.RBulkString] = {
    val base = NonEmptyList.of(toBS("SORT"), key)
    val withBy = opts.by.fold(base)(b => base :+ toBS("BY") :+ encode(b))
    val withLimit = opts.limit.fold(withBy) { case (offset, count) =>
      withBy :+ toBS("LIMIT") :+ toBS(offset.toString) :+ toBS(count.toString)
    }
    val withGet = opts.get.foldLeft(withLimit)((acc, g) => acc :+ toBS("GET") :+ encode(g))
    val withOrder = withGet :+ toBS(opts.order.wireName)
    if (opts.alpha) withOrder :+ toBS("ALPHA") else withOrder
  }

  override def sort(key: I, opts: SortOptions[I] = SortOptions()): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(sortArgs(encodedKey, opts), Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def sortStore(key: I, dest: I, opts: SortOptions[I] = SortOptions()): F[Long] = {
    val encodedKey  = encode(key)
    val encodedDest = encode(dest)
    val args = sortArgs(encodedKey, opts) :+ toBS("STORE") :+ encodedDest
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Scan commands ---

  private def scanArgs(
      command: String,
      key: Option[Value.RBulkString],
      cursor: Long,
      opts: ScanOptions[I]
  ): NonEmptyList[Value.RBulkString] = {
    val base = key match {
      case Some(k) => NonEmptyList.of(toBS(command), k, toBS(cursor.toString))
      case None    => NonEmptyList.of(toBS(command), toBS(cursor.toString))
    }
    val withMatch = opts.matchPattern.fold(base)(m => base :+ toBS("MATCH") :+ encode(m))
    val withCount = opts.count.fold(withMatch)(c => withMatch :+ toBS("COUNT") :+ toBS(c.toString))
    opts.keyType.fold(withCount)(t => withCount :+ toBS("TYPE") :+ toBS(t))
  }

  /**
   * Unfolds a cursor-based scan into a stream. The cursor starts at 0;
   * each step sends one SCAN command via `send` and emits the returned batch.
   * When Redis returns cursor 0, the current batch is emitted and the
   * stream terminates on the next step.
   */
  private def scanStream[A](
      send: NonEmptyList[Value.RBulkString] => F[Value],
      command: String,
      key: Option[Value.RBulkString],
      opts: ScanOptions[I],
      decode: List[Value] => List[A]
  ): Stream[F, A] = {
    Stream
      .unfoldEval(Option(0L)) {
        case None => Sync[F].pure(None)
        case Some(cursor) =>
          expect(
            send(scanArgs(command, key, cursor, opts)),
            { case Value.RArray(List(nextCursor: Value.RBulkString, Value.RArray(items))) =>
              val next = new String(nextCursor.value, "US-ASCII").toLong
              (next, decode(items))
            }
          ).map { case (nextCursor, items) =>
            val nextState = if (nextCursor == 0) None else Some(nextCursor)
            Some((items, nextState))
          }
      }
      .flatMap(Stream.emits)
  }

  /**
   * SCAN fans out to all master nodes in cluster mode. Each node runs
   * an independent cursor loop; the resulting streams are concatenated.
   */
  override def scan(opts: ScanOptions[I] = ScanOptions()): Stream[F, O] =
    Stream.eval(router.scanSends).flatMap { sends =>
      Stream.emits(sends).flatMap { send =>
        scanStream(send, "SCAN", None, opts, decodeList)
      }
    }

  override def hScan(key: I, opts: ScanOptions[I] = ScanOptions()): Stream[F, (O, O)] = {
    val encodedKey = encode(key)
    scanStream(args => router.send(args, Some(encodedKey)), "HSCAN", Some(encodedKey), opts, { items =>
      val bulkStrings = items.collect { case result: Value.RBulkString => result }
      bulkStrings.grouped(2).toList.flatMap {
        case List(field, value) =>
          (decoder.decode(field).toOption, decoder.decode(value).toOption) match {
            case (Some(f), Some(v)) => Some((f, v))
            case _                  => None
          }
        case _ => None
      }
    })
  }

  override def sScan(key: I, opts: ScanOptions[I] = ScanOptions()): Stream[F, O] = {
    val encodedKey = encode(key)
    scanStream(args => router.send(args, Some(encodedKey)), "SSCAN", Some(encodedKey), opts, decodeList)
  }

  override def zScan(key: I, opts: ScanOptions[I] = ScanOptions()): Stream[F, (O, Double)] = {
    val encodedKey = encode(key)
    scanStream(args => router.send(args, Some(encodedKey)), "ZSCAN", Some(encodedKey), opts, decodeScorePairs)
  }

  // --- Additional quick-win commands ---

  override def sortRo(key: I, opts: SortOptions[I] = SortOptions()): F[List[O]] = {
    val encodedKey = encode(key)
    val args = {
      val base = NonEmptyList.of(toBS("SORT_RO"), encodedKey)
      val withBy = opts.by.fold(base)(b => base :+ toBS("BY") :+ encode(b))
      val withLimit = opts.limit.fold(withBy) { case (offset, count) =>
        withBy :+ toBS("LIMIT") :+ toBS(offset.toString) :+ toBS(count.toString)
      }
      val withGet = opts.get.foldLeft(withLimit)((acc, g) => acc :+ toBS("GET") :+ encode(g))
      val withOrder = withGet :+ toBS(opts.order.wireName)
      if (opts.alpha) withOrder :+ toBS("ALPHA") else withOrder
    }
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def time(): F[(Long, Long)] = {
    expect(
      router.send(NonEmptyList.of(toBS("TIME")), None),
      {
        case Value.RArray(List(sec: Value.RBulkString, micro: Value.RBulkString)) =>
          val s = new String(sec.value, "US-ASCII").toLong
          val m = new String(micro.value, "US-ASCII").toLong
          (s, m)
      }
    )
  }

  override def info(section: Option[String] = None): F[O] = {
    val args = section match {
      case Some(s) => NonEmptyList.of(toBS("INFO"), toBS(s))
      case None    => NonEmptyList.of(toBS("INFO"))
    }
    expectDecoded(router.send(args, None))
  }

  override def zmScore(key: I, members: NonEmptyList[I]): F[List[Option[Double]]] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(toBS("ZMSCORE"), encodedKey :: members.map(encode).toList)
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RArray(items) =>
          items.map {
            case Value.RNull               => Option.empty
            case result: Value.RBulkString => decodeDouble(result)
            case _                         => Option.empty
          }
      }
    )
  }

  override def pfMerge(dest: I, sources: NonEmptyList[I]): F[Boolean] = {
    val encodedDest = encode(dest)
    val encodedSources = sources.map(encode)
    val args = NonEmptyList(toBS("PFMERGE"), encodedDest :: encodedSources.toList)
    expect(
      router.send(args, Some(encodedDest)),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def mSetNx(pairs: NonEmptyList[(I, I)]): F[Boolean] = {
    val encodedPairs = pairs.map { case (k, v) => (encode(k), encode(v)) }
    val firstKey = encodedPairs.head._1
    val args = NonEmptyList(
      toBS("MSETNX"),
      encodedPairs.toList.flatMap { case (k, v) => List(k, v) }
    )
    expect(
      router.send(args, Some(firstKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  private def setCardArgs(command: String, keys: NonEmptyList[I], limit: Option[Long]): (NonEmptyList[Value.RBulkString], Value.RBulkString) = {
    val encodedKeys = keys.map(encode)
    val base = NonEmptyList(
      toBS(command),
      toBS(keys.length.toString) :: encodedKeys.toList
    )
    val args = limit.fold(base)(l => base :+ toBS("LIMIT") :+ toBS(l.toString))
    (args, encodedKeys.head)
  }

  override def sInterCard(keys: NonEmptyList[I], limit: Option[Long] = None): F[Long] = {
    val (args, firstKey) = setCardArgs("SINTERCARD", keys, limit)
    expect(
      router.send(args, Some(firstKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def hRandField(key: I): F[Option[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("HRANDFIELD"), encodedKey), Some(encodedKey)),
      {
        case Value.RNull               => Option.empty
        case result: Value.RBulkString => decoder.decode(result).toOption
      }
    )
  }

  override def hRandFieldCount(key: I, count: Long): F[List[O]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("HRANDFIELD"), encodedKey, toBS(count.toString)),
        Some(encodedKey)
      ),
      {
        case Value.RArray(items) => decodeList(items)
        case Value.RNull         => List.empty
      }
    )
  }

  override def hRandFieldCountWithValues(key: I, count: Long): F[List[(O, O)]] = {
    val encodedKey = encode(key)
    expect(
      router.send(
        NonEmptyList.of(toBS("HRANDFIELD"), encodedKey, toBS(count.toString), toBS("WITHVALUES")),
        Some(encodedKey)
      ),
      {
        case Value.RArray(items) =>
          val bulkStrings = items.collect { case result: Value.RBulkString => result }
          bulkStrings.grouped(2).toList.flatMap {
            case List(field, value) =>
              (decoder.decode(field).toOption, decoder.decode(value).toOption) match {
                case (Some(f), Some(v)) => Some((f, v))
                case _                  => None
              }
            case _ => None
          }
      }
    )
  }

  override def copy(source: I, dest: I, opts: CopyOptions = CopyOptions()): F[Boolean] = {
    val encodedSource = encode(source)
    val encodedDest = encode(dest)
    val base = NonEmptyList.of(toBS("COPY"), encodedSource, encodedDest)
    val withDb = opts.db.fold(base)(db => base :+ toBS("DB") :+ toBS(db.toString))
    val args = if (opts.replace) withDb :+ toBS("REPLACE") else withDb
    expect(
      router.send(args, Some(encodedSource)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def scriptLoad(script: I): F[String] = {
    expect(
      router.send(NonEmptyList.of(toBS("SCRIPT"), toBS("LOAD"), encode(script)), None),
      {
        case result: Value.RBulkString => new String(result.value, "US-ASCII")
      }
    )
  }

  override def lcs(key1: I, key2: I): F[O] = {
    val encodedKey1 = encode(key1)
    expectDecoded(
      router.send(NonEmptyList.of(toBS("LCS"), encodedKey1, encode(key2)), Some(encodedKey1))
    )
  }

  override def lcsLen(key1: I, key2: I): F[Long] = {
    val encodedKey1 = encode(key1)
    expect(
      router.send(NonEmptyList.of(toBS("LCS"), encodedKey1, encode(key2), toBS("LEN")), Some(encodedKey1)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Geospatial search ---

  private def geoSearchOriginArgs(origin: GeoSearchOrigin[I]): List[Value.RBulkString] = origin match {
    case GeoSearchOrigin.FromMember(member) => List(toBS("FROMMEMBER"), encode(member))
    case GeoSearchOrigin.FromLonLat(lon, lat) =>
      List(toBS("FROMLONLAT"), encodeDouble(lon), encodeDouble(lat))
  }

  private def geoSearchShapeArgs(shape: GeoSearchShape): List[Value.RBulkString] = shape match {
    case GeoSearchShape.ByRadius(radius, unit) =>
      List(toBS("BYRADIUS"), encodeDouble(radius), toBS(unit.wireName))
    case GeoSearchShape.ByBox(width, height, unit) =>
      List(toBS("BYBOX"), encodeDouble(width), encodeDouble(height), toBS(unit.wireName))
  }

  private def geoSearchOptionsArgs(opts: GeoSearchOptions): List[Value.RBulkString] = {
    val orderArgs = opts.order.toList.map(o => toBS(o.wireName))
    val countArgs = opts.count.toList.flatMap { c =>
      val base = List(toBS("COUNT"), toBS(c.toString))
      if (opts.countAny) base :+ toBS("ANY") else base
    }
    val withArgs = List(
      if (opts.withCoord) Some(toBS("WITHCOORD")) else None,
      if (opts.withDist) Some(toBS("WITHDIST")) else None,
      if (opts.withHash) Some(toBS("WITHHASH")) else None
    ).flatten
    orderArgs ++ countArgs ++ withArgs
  }

  /**
   * Parses a GEOSEARCH response item. Each item is either:
   * - A bulk string (member name only, no WITH flags)
   * - An array: [member, (coords)?, (dist)?, (hash)?] depending on flags
   */
  private def parseGeoSearchResult(item: Value, opts: GeoSearchOptions): Option[GeoSearchResult[O]] = {
    item match {
      case member: Value.RBulkString =>
        decoder.decode(member).toOption.map(m => GeoSearchResult(m))
      case Value.RArray(elements) =>
        elements match {
          case (member: Value.RBulkString) :: rest =>
            decoder.decode(member).toOption.flatMap { m =>
              var coords: Option[(Double, Double)] = None
              var dist: Option[Double] = None
              var hash: Option[Long] = None
              var remaining = rest

              if (opts.withCoord) {
                remaining match {
                  case Value.RArray(List(lon: Value.RBulkString, lat: Value.RBulkString)) :: tail =>
                    coords = (decodeDouble(lon), decodeDouble(lat)) match {
                      case (Some(lo), Some(la)) => Some((lo, la))
                      case _ => None
                    }
                    remaining = tail
                  case _ =>
                }
              }
              if (opts.withDist) {
                remaining match {
                  case (d: Value.RBulkString) :: tail =>
                    dist = decodeDouble(d)
                    remaining = tail
                  case _ =>
                }
              }
              if (opts.withHash) {
                remaining match {
                  case Value.RLong(h) :: tail =>
                    hash = Some(h)
                    remaining = tail
                  case _ =>
                }
              }
              Some(GeoSearchResult(m, coords, dist, hash))
            }
          case _ => None
        }
      case _ => None
    }
  }

  override def geoSearch(
      key: I,
      origin: GeoSearchOrigin[I],
      shape: GeoSearchShape,
      opts: GeoSearchOptions = GeoSearchOptions()
  ): F[List[GeoSearchResult[O]]] = {
    val encodedKey = encode(key)
    val args = NonEmptyList(
      toBS("GEOSEARCH"),
      encodedKey :: (geoSearchOriginArgs(origin) ++ geoSearchShapeArgs(shape) ++ geoSearchOptionsArgs(opts))
    )
    expect(
      router.send(args, Some(encodedKey)),
      {
        case Value.RArray(items) => items.mapFilter(parseGeoSearchResult(_, opts))
      }
    )
  }

  override def geoSearchStore(
      dest: I,
      source: I,
      origin: GeoSearchOrigin[I],
      shape: GeoSearchShape,
      opts: GeoSearchOptions = GeoSearchOptions(),
      storeDist: Boolean = false
  ): F[Long] = {
    val encodedDest = encode(dest)
    val encodedSource = encode(source)
    val storeDistArg = if (storeDist) List(toBS("STOREDIST")) else List.empty
    val args = NonEmptyList(
      toBS("GEOSEARCHSTORE"),
      encodedDest :: encodedSource :: (geoSearchOriginArgs(origin) ++ geoSearchShapeArgs(shape) ++
        geoSearchOptionsArgs(opts.copy(withCoord = false, withDist = false, withHash = false)) ++ storeDistArg)
    )
    expect(
      router.send(args, Some(encodedSource)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Sorted set aggregate operations ---

  private def zAggregateArgs(command: String, keys: NonEmptyList[I], opts: ZAggregateOptions, withScores: Boolean): (NonEmptyList[Value.RBulkString], Value.RBulkString) = {
    val encodedKeys = keys.map(encode)
    val base = NonEmptyList(
      toBS(command),
      toBS(keys.length.toString) :: encodedKeys.toList
    )
    val withWeights = opts.weights.fold(base) { ws =>
      val weightArgs = toBS("WEIGHTS") :: ws.map(w => toBS(w.toString))
      NonEmptyList(base.head, base.tail ++ weightArgs)
    }
    val withAggregate = opts.aggregate.fold(withWeights)(a => withWeights :+ toBS("AGGREGATE") :+ toBS(a.wireName))
    val args = if (withScores) withAggregate :+ toBS("WITHSCORES") else withAggregate
    (args, encodedKeys.head)
  }

  override def zInter(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[O]] = {
    val (args, firstKey) = zAggregateArgs("ZINTER", keys, opts, withScores = false)
    expect(
      router.send(args, Some(firstKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def zInterWithScores(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[(O, Double)]] = {
    val (args, firstKey) = zAggregateArgs("ZINTER", keys, opts, withScores = true)
    expect(
      router.send(args, Some(firstKey)),
      {
        case Value.RArray(items) => decodeScorePairs(items)
      }
    )
  }

  override def zUnion(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[O]] = {
    val (args, firstKey) = zAggregateArgs("ZUNION", keys, opts, withScores = false)
    expect(
      router.send(args, Some(firstKey)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def zUnionWithScores(keys: NonEmptyList[I], opts: ZAggregateOptions = ZAggregateOptions()): F[List[(O, Double)]] = {
    val (args, firstKey) = zAggregateArgs("ZUNION", keys, opts, withScores = true)
    expect(
      router.send(args, Some(firstKey)),
      {
        case Value.RArray(items) => decodeScorePairs(items)
      }
    )
  }

  override def zDiff(keys: NonEmptyList[I]): F[List[O]] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("ZDIFF"), toBS(keys.length.toString) :: encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case Value.RArray(items) => decodeList(items)
      }
    )
  }

  override def zDiffWithScores(keys: NonEmptyList[I]): F[List[(O, Double)]] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("ZDIFF"), (toBS(keys.length.toString) :: encodedKeys.toList) :+ toBS("WITHSCORES"))
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case Value.RArray(items) => decodeScorePairs(items)
      }
    )
  }

  override def zRangeStore(dest: I, source: I, min: Long, max: Long): F[Long] = {
    val encodedDest = encode(dest)
    val encodedSource = encode(source)
    expect(
      router.send(
        NonEmptyList.of(
          toBS("ZRANGESTORE"),
          encodedDest,
          encodedSource,
          toBS(min.toString),
          toBS(max.toString)
        ),
        Some(encodedSource)
      ),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Config commands ---

  override def configGet(parameters: NonEmptyList[String]): F[List[(String, String)]] = {
    val args = NonEmptyList(toBS("CONFIG"), toBS("GET") :: parameters.map(toBS).toList)
    expect(
      router.send(args, None),
      {
        case Value.RArray(items) =>
          val bulkStrings = items.collect { case result: Value.RBulkString =>
            new String(result.value, "US-ASCII")
          }
          bulkStrings.grouped(2).toList.flatMap {
            case List(param, value) => Some((param, value))
            case _                  => None
          }
      }
    )
  }

  override def configSet(pairs: NonEmptyList[(String, String)]): F[Boolean] = {
    val encodedPairs = pairs.toList.flatMap { case (k, v) => List(toBS(k), toBS(v)) }
    val args = NonEmptyList(toBS("CONFIG"), toBS("SET") :: encodedPairs)
    expect(
      router.send(args, None),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  // --- Connection commands ---

  override def echo(message: I): F[O] = {
    expectDecoded(router.send(NonEmptyList.of(toBS("ECHO"), encode(message)), None))
  }

  override def select(index: Long): F[Boolean] = {
    expect(
      router.send(NonEmptyList.of(toBS("SELECT"), toBS(index.toString)), None),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def publish(channel: I, message: I): F[Long] = {
    expect(
      router.send(NonEmptyList.of(toBS("PUBLISH"), encode(channel), encode(message)), None),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Server commands ---

  override def dbSize(): F[Long] = {
    expect(
      router.send(NonEmptyList.of(toBS("DBSIZE")), None),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def flushDb(): F[Boolean] = {
    expect(
      router.send(NonEmptyList.of(toBS("FLUSHDB")), None),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def flushAll(): F[Boolean] = {
    expect(
      router.send(NonEmptyList.of(toBS("FLUSHALL")), None),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def lastSave(): F[Long] = {
    expect(
      router.send(NonEmptyList.of(toBS("LASTSAVE")), None),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Generic (key) commands ---

  override def del(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("DEL"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def delMany(keys: NonEmptyList[I]): F[Long] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("DEL"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def exists(key: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("EXISTS"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def existsMany(keys: NonEmptyList[I]): F[Long] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("EXISTS"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def expire(key: I, seconds: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean] = {
    val encodedKey = encode(key)
    val base = NonEmptyList.of(toBS("EXPIRE"), encodedKey, toBS(seconds.toString))
    val args = opts.condition.fold(base)(c => base :+ toBS(expireConditionStr(c)))
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def expireAt(key: I, timestamp: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean] = {
    val encodedKey = encode(key)
    val base = NonEmptyList.of(toBS("EXPIREAT"), encodedKey, toBS(timestamp.toString))
    val args = opts.condition.fold(base)(c => base :+ toBS(expireConditionStr(c)))
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def expireTime(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("EXPIRETIME"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def keyType(key: I): F[String] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("TYPE"), encodedKey), Some(encodedKey)),
      {
        case simple: Value.RString => simple.value
      }
    )
  }

  override def persist(key: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PERSIST"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def pExpire(key: I, milliseconds: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean] = {
    val encodedKey = encode(key)
    val base = NonEmptyList.of(toBS("PEXPIRE"), encodedKey, toBS(milliseconds.toString))
    val args = opts.condition.fold(base)(c => base :+ toBS(expireConditionStr(c)))
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def pExpireAt(key: I, timestamp: Long, opts: ExpireOptions = ExpireOptions()): F[Boolean] = {
    val encodedKey = encode(key)
    val base = NonEmptyList.of(toBS("PEXPIREAT"), encodedKey, toBS(timestamp.toString))
    val args = opts.condition.fold(base)(c => base :+ toBS(expireConditionStr(c)))
    expect(
      router.send(args, Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  private def expireConditionStr(c: ExpireCondition): String = c match {
    case ExpireCondition.NX => "NX"
    case ExpireCondition.XX => "XX"
    case ExpireCondition.GT => "GT"
    case ExpireCondition.LT => "LT"
  }

  override def pExpireTime(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PEXPIRETIME"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def pTtl(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PTTL"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def rename(key: I, newKey: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("RENAME"), encodedKey, encode(newKey)), Some(encodedKey)),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
  }

  override def renameNx(key: I, newKey: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("RENAMENX"), encodedKey, encode(newKey)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def touch(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("TOUCH"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def touchMany(keys: NonEmptyList[I]): F[Long] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("TOUCH"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def ttl(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("TTL"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def unlink(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("UNLINK"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  override def unlinkMany(keys: NonEmptyList[I]): F[Long] = {
    val encodedKeys = keys.map(encode)
    val args = NonEmptyList(toBS("UNLINK"), encodedKeys.toList)
    expect(
      router.send(args, Some(encodedKeys.head)),
      {
        case number: Value.RLong => number.value
      }
    )
  }
}
