# Redis Command Coverage

Last updated: after Category 1-5 implementation + typed exceptions + ip4s refactor.

## Summary

- **Total Redis 8.12 commands:** 487
- **Implemented:** 125 public methods on `RedisClient` trait
- **Remaining:** ~362 commands (many are subcommand variants of already-implemented commands)

## Implemented commands by category

### String (20 methods)
`get`, `set` (with `SetOptions`: NX/XX, EX/PX/EXAT/PXAT/KEEPTTL), `setGet`, `append`, `decr`, `decrBy`, `getDel`, `getEx` (with `GetExOptions`), `getRange`, `getSet`, `incr`, `incrBy`, `incrByFloat`, `pSetEx`, `setEx`, `setNx`, `setRange`, `strLen`, `mget`, `mset`

### Hash (15 methods)
`hDel`, `hDelMany`, `hExists`, `hGet`, `hMget`, `hGetAll`, `hIncrBy`, `hIncrByFloat`, `hKeys`, `hLen`, `hSet`, `hSetMany`, `hSetNx`, `hStrLen`, `hVals`

### List (16 methods)
`lIndex`, `lLen`, `lPop`, `lPopCount`, `lPush`, `lPushMany`, `lPushX`, `lRange`, `lRem`, `lSet`, `lTrim`, `rPop`, `rPopCount`, `rPush`, `rPushMany`, `rPushX`

### Set (14 methods)
`sAdd`, `sAddMany`, `sCard`, `sIsMember`, `sMembers`, `sPop`, `sPopCount`, `sRandMember`, `sRandMemberCount`, `sRem`, `sRemMany`, `sDiff`, `sInter`, `sUnion`

### Sorted Set (16 methods)
`zAdd`, `zCard`, `zRange`, `zRangeWithScores`, `zRank`, `zRankWithScore`, `zRem`, `zRemMany`, `zRemRangeByRank`, `zRevRange`, `zRevRangeWithScores`, `zRevRank`, `zRevRankWithScore`, `zScore`, `zIncrBy`

### Bitmap (4 methods)
`bitCount`, `bitPos`, `getBit`, `setBit`

### HyperLogLog (3 methods)
`pfAdd`, `pfAddMany`, `pfCount`

### Geospatial (5 methods)
`geoAdd`, `geoAddMany`, `geoDist` (with `GeoUnit`: M/KM/FT/MI), `geoHash`, `geoPos`

### Sort (2 methods)
`sort` (with `SortOptions`: BY/LIMIT/GET/ASC/DESC/ALPHA), `sortStore`

### Connection (4 methods)
`ping`, `echo`, `select`, `clientId`, `killClient`

### Server (4 methods)
`dbSize`, `flushDb`, `flushAll`, `lastSave`

### Generic/Key (20 methods)
`del`, `delMany`, `exists`, `existsMany`, `expire` (with `ExpireOptions`: NX/XX/GT/LT), `expireAt`, `expireTime`, `keyType`, `persist`, `pExpire`, `pExpireAt`, `pExpireTime`, `pTtl`, `rename`, `renameNx`, `touch`, `touchMany`, `ttl`, `unlink`, `unlinkMany`

## Still outstanding

### Subcommand families
| Family | Commands | Reason |
|--------|----------|--------|
| CLUSTER | 30+ subcommands (SLOTS, NODES, SETSLOT, MEET, FORGET, etc.) | Nested subcommand structure; some already used internally |
| CONFIG | GET, SET, REWRITE, RESETSTAT | Subcommand structure |
| OBJECT | ENCODING, FREQ, IDLETIME, REFCOUNT | Subcommand structure |
| SCRIPT | LOAD, EXISTS, FLUSH, KILL | Subcommand structure |
| FUNCTION | LOAD, DELETE, FLUSH, LIST, STATS | Subcommand structure |
| ACL | 15+ subcommands | Subcommand structure; auth concerns |
| XGROUP | CREATE, CREATECONSUMER, DELCONSUMER, DESTROY, SETID | Part of Streams family |
| HIMPORT | PREPARE, SET, DISCARD, DISCARDALL | New in 8.12; complex workflow |
| CLIENT | LIST, INFO, GETNAME, SETNAME, PAUSE, UNPAUSE, etc. | Subcommand structure; some used internally |
| LATENCY | LATEST, HISTORY, RESET, GRAPH | Subcommand structure |
| MEMORY | USAGE, STATS, PURGE, DOCTOR | Subcommand structure |
| SLOWLOG | GET, LEN, RESET | Subcommand structure |
| COMMAND | COUNT, INFO, GETKEYS, DOCS | Subcommand structure; introspection |

### Streams (26 commands)
`XADD`, `XREAD`, `XREADGROUP`, `XRANGE`, `XREVRANGE`, `XLEN`, `XDEL`, `XTRIM`, `XACK`, `XCLAIM`, `XAUTOCLAIM`, `XPENDING`, `XINFO`, `XGROUP`, `XSETID`, etc.

**Reason:** Complex argument structures (ID ranges, consumer groups, blocking options) and nested array replies. Requires significant design work for type-safe API.

### Blocking commands
`BLPOP`, `BRPOP`, `BRPOPLPUSH`, `BLMOVE`, `BLMPOP`, `BZPOPMIN`, `BZPOPMAX`, `BZMPOP`, `XREAD BLOCK`, `WAIT`, `WAITAOF`

**Reason:** Different execution model — block the connection until data arrives or timeout. Need dedicated connection handling (not shared pipelined connection).

### Pub/Sub
`SUBSCRIBE`, `PSUBSCRIBE`, `UNSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, `PUBSUB`, `SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH`

**Reason:** Push-based messaging model, not request-response. Requires dedicated connection with message callback handling.

### Transactions
`MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`

**Reason:** Stateful connection mode. Commands between MULTI and EXEC are queued, not executed immediately. Requires connection-level state machine.

### Geospatial (remaining)
`GEORADIUS`, `GEORADIUSBYMEMBER`, `GEOSEARCH`, `GEOSEARCHSTORE`

**Reason:** `GEOSEARCH` has complex argument structures (FROMMEMBER/FROMLONLAT, BYRADIUS/BYBOX, WITHCOORD/WITHDIST/WITHHASH). `GEORADIUS`/`GEORADIUSBYMEMBER` are deprecated in favor of `GEOSEARCH`.

### Scripting
`EVAL`, `EVALSHA`, `SCRIPT LOAD`, `SCRIPT EXISTS`, `SCRIPT FLUSH`

**Reason:** Script text as argument, SHA1 digest handling. Moderate complexity.

### Scan family
`SCAN`, `HSCAN`, `SSCAN`, `ZSCAN`

**Reason:** Cursor-based iteration. Returns (cursor, elements) tuple. Need to design iteration API (streaming vs manual cursor).

### Sort (remaining)
`SORT_RO`

**Reason:** Read-only variant of SORT (no STORE). Could be added as an alias.

### Bitmap complex
`BITFIELD`, `BITFIELD_RO`, `BITOP`

**Reason:** BITFIELD has sub-command structure (GET/SET/OVERFLOW/INCRBY). BITOP has multiple operation types.

### HyperLogLog remaining
`PFMERGE`, `PFDEBUG`, `PFSELFTEST`

**Reason:** PFMERGE is multi-key (cross-slot). PFDEBUG/PFSELFTEST are debug commands.

### Server admin
`SHUTDOWN`, `CONFIG SET`, `CONFIG REWRITE`, `MODULE LOAD`, `MODULE UNLOAD`, `MODULE LIST`, `REPLICAOF`, `SLAVEOF`, `FAILOVER`, `SWAPDB`, `BGSAVE`, `BGREWRITEAOF`, `SAVE`, `INFO`, `ROLE`, `TIME`, `DEBUG`

**Reason:** Dangerous/admin operations. Some (INFO, TIME, ROLE) could be added as simple commands.

### Connection lifecycle
`AUTH`, `HELLO`, `QUIT`, `RESET`

**Reason:** Connection-level state changes. AUTH/HELLO affect connection handshake. QUIT/RESET affect connection lifecycle.

### Binary payload commands
`DUMP`, `RESTORE`, `MIGRATE`, `COPY`, `MOVE`

**Reason:** DUMP/RESTORE use binary serialized format. MIGRATE/COPY/MOVE have complex flag sets.

### New Redis 8.12 data types
| Type | Commands | Reason |
|------|----------|--------|
| Arrays (AR*) | 18 commands (ARCOUNT, ARDEL, ARGET, ARINSERT, etc.) | New data type; no existing Value type support |
| Vector sets (V*) | VADD, VCARD, VDIM, VEMB, etc. | New data type; requires float vector encoding |
| Hash field expiry | HEXPIRE, HPEXPIRE, HTTL, HPTTL, etc. | New in 8.x; FIELDS numfields syntax |

### Module families
| Module | Commands | Reason |
|--------|----------|--------|
| JSON | 26 commands (JSON.GET, JSON.SET, JSON.ARRAPPEND, etc.) | Requires RedisJSON module |
| Search | 26 commands (FT.CREATE, FT.SEARCH, FT.AGGREGATE, etc.) | Requires RediSearch module |
| Time Series | 21 commands (TS.ADD, TS.RANGE, TS.MGET, etc.) | Requires RedisTimeSeries module |

### Miscellaneous
| Command | Reason |
|---------|--------|
| `LCS` | Multiple optional flags (LEN/IDX/MINMATCHLEN/WITHMATCHLEN); complex nested reply for IDX |
| `DELEX` | New in 8.4; conditional delete with value/digest comparison |
| `DIGEST` | New in 8.4; returns hex digest string |
| `INCREX` | New in 8.x; many flags (BYFLOAT/BYINT, LBOUND/UBOUND, SATURATE, expiry) |
| `MSETEX` | Multi-key + expiry flags |
| `MSETNX` | Multi-key (could be added with same-slot requirement) |
| `GETEX` variant flags | Already implemented with GetExOptions |
| `SUBSTR` | Deprecated in favor of GETRANGE (implemented as `getRange`) |
| `HMSET` | Deprecated in favor of HSET (implemented as `hSet`/`hSetMany`) |
| `RPOPLPUSH` | Deprecated in favor of LMOVE |
| `ZINTER`/`ZUNION` | Multi-key sorted set operations with WEIGHTS/AGGREGATE flags |
| `ZDIFF` | Multi-key sorted set operation |
| `ZMSCORE` | Multi-member score lookup (variadic same-key — could be added) |
| `ZRANGESTORE` | Copy sorted set range to another key |
| `SINTERCARD`/`SUNIONCARD`/`SDIFFCARD` | Set cardinality operations with LIMIT flag |
| `HRANDFIELD` | Random field from hash with COUNT/WITHVALUES flags |
| `COPY` | Copy key to another key with DB/REPLACE flags |
| `RANDOMKEY` | Return random key — cluster-unsafe |
| `KEYS` | Return all matching keys — cluster-unsafe (use SCAN instead) |
| `TOUCH` variant | Already implemented |
| `EXPIRETIME`/`PEXPIRETIME` | Already implemented |

## Design patterns established

These patterns can be applied to remaining commands:

1. **Options case class** for flag-heavy same-shape commands (`SetOptions`, `ExpireOptions`, `GetExOptions`)
2. **Separate methods** for response-shape variants (`lPop`/`lPopCount`, `zRange`/`zRangeWithScores`)
3. **`NonEmptyList`** for variadic same-key commands (`hDelMany`, `sAddMany`)
4. **`NonEmptyList`** for multi-key commands with first-key routing (`mget`, `delMany`)
5. **Double encoding** via string representation (`encodeDouble`/`decodeDouble`)
6. **Typed exceptions** (`CrossSlotException`, `ClusterDownException`, etc.)
