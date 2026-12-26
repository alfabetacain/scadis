package dk.alfabetacain.scadis

import cats.data.NonEmptyList
import cats.effect.kernel.Sync
import dk.alfabetacain.scadis.Client.KillClientFilter
import dk.alfabetacain.scadis.Util.expect
import dk.alfabetacain.scadis.Util.toBS
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import dk.alfabetacain.scadis.parser.Value

/**
 * User-facing Redis client. Typed commands over an encoder/decoder pair.
 *
 * The same trait is implemented by both single-node and cluster backends —
 * the routing strategy is an infrastructure concern, invisible to callers.
 *
 * Only simple command forms are modeled: single-key commands with few or no
 * optional flags and straightforward replies. Flag-heavy variants, subcommand
 * families, blocking commands and multi-key commands are deliberately omitted.
 */
trait RedisClient[F[_], I, O] {
  def get(key: I): F[Option[O]]
  def set(key: I, value: I): F[Boolean]
  def ping(): F[String]
  def clientId(): F[Long]
  def killClient(filters: NonEmptyList[KillClientFilter], killMe: Boolean): F[Long]

  // --- String commands ---

  def append(key: I, value: I): F[Long]
  def decr(key: I): F[Long]
  def decrBy(key: I, decrement: Long): F[Long]
  def getDel(key: I): F[Option[O]]

  /** Substring between `start` and `end`. The reply is always a (possibly empty) string, never null. */
  def getRange(key: I, start: Long, end: Long): F[O]

  def getSet(key: I, value: I): F[Option[O]]
  def incr(key: I): F[Long]
  def incrBy(key: I, increment: Long): F[Long]
  def pSetEx(key: I, milliseconds: Long, value: I): F[Boolean]
  def setEx(key: I, seconds: Long, value: I): F[Boolean]
  def setNx(key: I, value: I): F[Boolean]
  def setRange(key: I, offset: Long, value: I): F[Long]
  def strLen(key: I): F[Long]

  // --- Hash commands ---

  def hDel(key: I, field: I): F[Long]
  def hExists(key: I, field: I): F[Boolean]
  def hGet(key: I, field: I): F[Option[O]]

  /** All fields and values as one flat, alternating list: field, value, field, value, ... */
  def hGetAll(key: I): F[List[O]]

  def hIncrBy(key: I, field: I, increment: Long): F[Long]
  def hKeys(key: I): F[List[O]]
  def hLen(key: I): F[Long]
  def hSet(key: I, field: I, value: I): F[Long]
  def hSetNx(key: I, field: I, value: I): F[Boolean]
  def hStrLen(key: I, field: I): F[Long]
  def hVals(key: I): F[List[O]]

  // --- List commands ---

  def lIndex(key: I, index: Long): F[Option[O]]
  def lLen(key: I): F[Long]

  /** Basic LPOP without the optional count — pops a single element. */
  def lPop(key: I): F[Option[O]]

  def lPush(key: I, element: I): F[Long]
  def lPushX(key: I, element: I): F[Long]
  def lRange(key: I, start: Long, stop: Long): F[List[O]]
  def lRem(key: I, count: Long, element: I): F[Long]
  def lSet(key: I, index: Long, element: I): F[Boolean]
  def lTrim(key: I, start: Long, stop: Long): F[Boolean]

  /** Basic RPOP without the optional count — pops a single element. */
  def rPop(key: I): F[Option[O]]

  def rPush(key: I, element: I): F[Long]
  def rPushX(key: I, element: I): F[Long]

  // --- Set commands ---

  def sAdd(key: I, member: I): F[Long]
  def sCard(key: I): F[Long]
  def sIsMember(key: I, member: I): F[Boolean]
  def sMembers(key: I): F[List[O]]

  /** Basic SPOP without the optional count — pops a single member. */
  def sPop(key: I): F[Option[O]]

  /** Basic SRANDMEMBER without the optional count — returns a single member. */
  def sRandMember(key: I): F[Option[O]]

  def sRem(key: I, member: I): F[Long]

  // --- Sorted set commands ---

  def zCard(key: I): F[Long]

  /** Basic ZRANGE by rank; the BYSCORE/BYLEX/REV/LIMIT/WITHSCORES variants are not modeled. */
  def zRange(key: I, start: Long, stop: Long): F[List[O]]

  /** Basic ZRANK without WITHSCORE. None when the member is absent. */
  def zRank(key: I, member: I): F[Option[Long]]

  def zRem(key: I, member: I): F[Long]
  def zRemRangeByRank(key: I, start: Long, stop: Long): F[Long]

  /** Basic ZREVRANGE by rank; the WITHSCORES variant is not modeled. */
  def zRevRange(key: I, start: Long, stop: Long): F[List[O]]

  /** Basic ZREVRANK without WITHSCORE. None when the member is absent. */
  def zRevRank(key: I, member: I): F[Option[Long]]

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

  def pfCount(key: I): F[Long]

  // --- Connection commands ---

  def echo(message: I): F[O]
  def select(index: Long): F[Boolean]

  // --- Server commands ---

  def dbSize(): F[Long]

  /** Basic FLUSHDB without the ASYNC/SYNC flag. */
  def flushDb(): F[Boolean]

  /** Basic FLUSHALL without the ASYNC/SYNC flag. */
  def flushAll(): F[Boolean]

  def lastSave(): F[Long]

  // --- Generic (key) commands ---

  def del(key: I): F[Long]
  def exists(key: I): F[Boolean]

  /** Basic EXPIRE without the NX/XX/GT/LT flags. False when the key is missing. */
  def expire(key: I, seconds: Long): F[Boolean]

  /** Basic EXPIREAT without the NX/XX/GT/LT flags. */
  def expireAt(key: I, timestamp: Long): F[Boolean]

  /** Expiry as a Unix timestamp in seconds; -1 when the key has no expiry, -2 when it is missing. */
  def expireTime(key: I): F[Long]

  /**
   * Named `keyType` because `type` is a reserved word.
   * One of "string", "list", "set", "zset", "hash", "stream", "none".
   */
  def keyType(key: I): F[String]

  def persist(key: I): F[Boolean]

  /** Basic PEXPIRE without the NX/XX/GT/LT flags. */
  def pExpire(key: I, milliseconds: Long): F[Boolean]

  /** Basic PEXPIREAT without the NX/XX/GT/LT flags. */
  def pExpireAt(key: I, timestamp: Long): F[Boolean]

  /** Expiry as a Unix timestamp in milliseconds; -1 when the key has no expiry, -2 when it is missing. */
  def pExpireTime(key: I): F[Long]

  /** Time to live in milliseconds; -1 when the key has no expiry, -2 when it is missing. */
  def pTtl(key: I): F[Long]

  /** Routes by the source key; in cluster mode both keys must hash to the same slot. */
  def rename(key: I, newKey: I): F[Boolean]

  /** Routes by the source key; in cluster mode both keys must hash to the same slot. */
  def renameNx(key: I, newKey: I): F[Boolean]

  def touch(key: I): F[Long]

  /** Time to live in seconds; -1 when the key has no expiry, -2 when it is missing. */
  def ttl(key: I): F[Long]

  def unlink(key: I): F[Long]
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
}

/** Routes everything to a single connection, ignoring the key. */
private[scadis] class SingleNodeRouter[F[_]](conn: Connection[F]) extends Router[F] {
  override def send(
      args: NonEmptyList[Value.RBulkString],
      key: Option[Value.RBulkString]
  ): F[Value] = conn.send(args)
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

  override def set(key: I, value: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SET"), encodedKey, encode(value)), Some(encodedKey)),
      {
        case simple: Value.RString => simple.value == "OK"
      }
    )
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

  override def lPush(key: I, element: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("LPUSH"), encodedKey, encode(element)), Some(encodedKey)),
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

  override def rPush(key: I, element: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("RPUSH"), encodedKey, encode(element)), Some(encodedKey)),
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

  override def sRem(key: I, member: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("SREM"), encodedKey, encode(member)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
      }
    )
  }

  // --- Sorted set commands ---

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

  override def zRem(key: I, member: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("ZREM"), encodedKey, encode(member)), Some(encodedKey)),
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

  override def pfCount(key: I): F[Long] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PFCOUNT"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value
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

  override def exists(key: I): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("EXISTS"), encodedKey), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def expire(key: I, seconds: Long): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("EXPIRE"), encodedKey, toBS(seconds.toString)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def expireAt(key: I, timestamp: Long): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("EXPIREAT"), encodedKey, toBS(timestamp.toString)), Some(encodedKey)),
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

  override def pExpire(key: I, milliseconds: Long): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PEXPIRE"), encodedKey, toBS(milliseconds.toString)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
  }

  override def pExpireAt(key: I, timestamp: Long): F[Boolean] = {
    val encodedKey = encode(key)
    expect(
      router.send(NonEmptyList.of(toBS("PEXPIREAT"), encodedKey, toBS(timestamp.toString)), Some(encodedKey)),
      {
        case number: Value.RLong => number.value != 0
      }
    )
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
}
