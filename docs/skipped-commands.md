# Skipped Redis commands

Generated while extending `RedisClient.scala` (scadis) from the Redis 8.12 command list
(`/tmp/redis-commands-for-agent.json`, 487 commands).

- **Added:** 78 new simple commands (plus 5 pre-existing: GET, SET, PING, CLIENT ID, CLIENT KILL)
- **Skipped:** 404 commands — each listed below with a reason

Selection rules used: at most 0-2 optional params, straightforward return types
(Long/Boolean/String/Option/List mappable from the existing `Value` types), no new
encoding support (no doubles/floats, no binary payloads), single-key routing only,
no subcommand families, no blocking commands, no Pub/Sub, no transactions.

## Partially implemented commands

These commands were **added in a basic form only**; the listed variants were deliberately left out:

| Command(s) | What was left out |
|---|---|
| DEL, EXISTS, TOUCH, UNLINK | Single-key form added; the multi-key form was skipped (cross-slot routing ambiguity in cluster mode) |
| PFCOUNT | Single-key form added; the multi-key form was skipped (cross-slot routing ambiguity) |
| HDEL, HSET, LPUSH, LPUSHX, RPUSH, RPUSHX, SADD, SREM, ZREM, PFADD | Single field/element/member form added; variadic forms deferred to keep the API fixed-arity |
| LPOP, RPOP, SPOP, SRANDMEMBER | Basic form (no count) added; the count variant was skipped because it changes the reply shape |
| ZRANK, ZREVRANK | Basic form added; the WITHSCORE variant was skipped (double score in the reply) |
| ZRANGE, ZREVRANGE | Basic rank-range form added; BYSCORE/BYLEX/REV/LIMIT/WITHSCORES variants skipped |
| BITCOUNT, BITPOS | Basic form added; start/end/BYTE/BIT variants skipped |
| EXPIRE, EXPIREAT, PEXPIRE, PEXPIREAT | Basic form added; NX/XX/GT/LT flags skipped |
| FLUSHDB, FLUSHALL | Basic form added; ASYNC/SYNC flag skipped |
| SET (pre-existing) | Basic form only; NX/XX/GET/EX/PX/EXAT/PXAT/KEEPTTL/IFEQ/IFNE/IFDEQ/IFDNE flags not modeled |
| PING (pre-existing) | No-arg form only; the PING message variant not added |
| CLIENT KILL (pre-existing) | ID + SKIPME form only; TYPE/USER/ADDR/LADDR/MAXAGE filters not modeled |

## Skipped commands by section


### String commands

| Command | Reason for skipping |
|---|---|
| DELEX | Optional conditional flags (IFEQ/IFNE/IFDEQ/IFDNE) — four alternative comparison modes; new Redis 8.12 command with digest-comparison semantics |
| DIGEST | New Redis 8.12 command returning a server-computed hex digest; null/error semantics for missing keys unverified and no digest type exists in the API |
| GETEX | Five alternative optional flags (EX/PX/EXAT/PXAT/PERSIST) — beyond the 2-optional-param limit |
| INCRBYFLOAT | Requires double/float encoding or decoding — no float support in the existing Encoder/Decoder (increment arg and reply) |
| INCREX | Many optional flags (BYFLOAT/BYINT, LBOUND/UBOUND, SATURATE, EX/PX/EXAT/PXAT/PERSIST, ENX) |
| LCS | Multiple optional flags (LEN/IDX/MINMATCHLEN/WITHMATCHLEN); IDX mode returns a complex nested structure |
| MGET | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) |
| MSET | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) |
| MSETEX | Multi-key plus many optional flags (NX/XX, EX/PX/EXAT/PXAT/KEEPTTL) |
| MSETNX | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) |
| SUBSTR | Deprecated in favor of GETRANGE (added as getRange) |

### Hash commands

| Command | Reason for skipping |
|---|---|
| HEXPIRE | FIELDS numfields syntax plus NX/XX/GT/LT flags; hash-field expiry family is complex |
| HEXPIREAT | FIELDS numfields syntax plus NX/XX/GT/LT flags |
| HEXPIRETIME | FIELDS numfields syntax; returns an array of per-field expiry times |
| HGETDEL | FIELDS numfields syntax; new Redis 8.12 command |
| HGETEX | Expiry flags (EX/PX/EXAT/PXAT/PERSIST) plus FIELDS numfields syntax |
| HIMPORT | Subcommand family (PREPARE/SET/DISCARD/DISCARDALL) |
| HIMPORT DISCARD | HIMPORT subcommand family |
| HIMPORT DISCARDALL | HIMPORT subcommand family |
| HIMPORT PREPARE | HIMPORT subcommand family |
| HIMPORT SET | HIMPORT subcommand family |
| HINCRBYFLOAT | Requires double/float encoding or decoding — no float support in the existing Encoder/Decoder (increment arg and reply) |
| HMGET | Only useful in variadic form; the single-field form duplicates hGet — variadic forms deferred to keep the API fixed-arity |
| HMSET | Deprecated in favor of HSET (added as hSet) |
| HPERSIST | FIELDS numfields syntax |
| HPEXPIRE | FIELDS numfields syntax plus NX/XX/GT/LT flags |
| HPEXPIREAT | FIELDS numfields syntax plus NX/XX/GT/LT flags |
| HPEXPIRETIME | FIELDS numfields syntax; returns an array of per-field expiry times |
| HPTTL | FIELDS numfields syntax; returns an array of per-field TTLs |
| HRANDFIELD | Return shape depends on the optional count/WITHVALUES flags (single value vs array vs flat field/value pairs) |
| HSCAN | Cursor-based iteration with MATCH/COUNT/NOVALUES flags; nested array reply (cursor + elements) |
| HSETEX | FNX/FXX flags plus expiry flags plus FIELDS numfields syntax |
| HTTL | FIELDS numfields syntax; returns an array of per-field TTLs |

### List commands

| Command | Reason for skipping |
|---|---|
| BLMOVE | Blocking command — explicit skip category; also two keys plus LEFT/RIGHT enum args |
| BLMOVEM | Blocking command — explicit skip category; two keys plus LEFT/RIGHT enums plus COUNT/EXACTLY/OBO/BULK flags |
| BLMPOP | Blocking command — explicit skip category; multi-key plus LEFT/RIGHT enum plus COUNT flag |
| BLPOP | Blocking command — explicit skip category |
| BRPOP | Blocking command — explicit skip category |
| BRPOPLPUSH | Blocking command — explicit skip category; also two keys (cross-slot) |
| LINSERT | Requires a BEFORE/AFTER enum argument — new API surface (sealed trait) not justified for a single command |
| LMOVE | Two keys (cross-slot routing) plus LEFT/RIGHT enum args |
| LMOVEM | Two keys plus LEFT/RIGHT enums plus COUNT/EXACTLY/OBO/BULK flags |
| LMPOP | Multi-key plus LEFT/RIGHT enum plus COUNT flag; complex nested reply |
| LPOS | Three optional flags (RANK/COUNT/MAXLEN); return shape varies between a single index and an array |
| RPOPLPUSH | Two keys (cross-slot routing); deprecated in favor of LMOVE |

### Set commands

| Command | Reason for skipping |
|---|---|
| SDIFF | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) |
| SDIFFCARD | Multi-key plus optional LIMIT flag |
| SDIFFSTORE | Multi-key (destination plus source keys) |
| SINTER | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) |
| SINTERCARD | Multi-key plus optional LIMIT flag |
| SINTERSTORE | Multi-key (destination plus source keys) |
| SMISMEMBER | Only useful in variadic form; the single-member form duplicates sIsMember — variadic forms deferred to keep the API fixed-arity |
| SMOVE | Two keys (cross-slot routing) |
| SSCAN | Cursor-based iteration with MATCH/COUNT flags; nested array reply (cursor + members) |
| SUNION | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) |
| SUNIONCARD | Multi-key plus APPROX/LIMIT flags |
| SUNIONSTORE | Multi-key (destination plus source keys) |

### Sorted set commands

| Command | Reason for skipping |
|---|---|
| BZMPOP | Blocking command — explicit skip category; multi-key plus MIN/MAX enum plus COUNT flag |
| BZPOPMAX | Blocking command — explicit skip category; multi-key |
| BZPOPMIN | Blocking command — explicit skip category; multi-key |
| ZADD | Requires double score encoding — no float support in the existing Encoder; the full form also carries NX/XX/GT/LT/CH/INCR flags |
| ZCOUNT | min/max are double scores with inf and exclusive '('-prefix syntax — stringly-typed range args |
| ZDIFF | Multi-key plus WITHSCORES flag |
| ZDIFFSTORE | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) |
| ZINCRBY | Requires double/float encoding or decoding — no float support in the existing Encoder/Decoder (increment arg and score reply) |
| ZINTER | Multi-key plus WEIGHTS/AGGREGATE/WITHSCORES flags |
| ZINTERCARD | Multi-key plus LIMIT flag |
| ZINTERSTORE | Multi-key plus WEIGHTS/AGGREGATE flags |
| ZLEXCOUNT | min/max use the special lex range syntax (-, +, [member, (member) — error-prone string construction |
| ZMPOP | Multi-key plus MIN/MAX enum plus COUNT flag; complex nested reply |
| ZMSCORE | Returns double scores as bulk strings — no double decoding support |
| ZPOPMAX | Returns alternating member/score pairs (double scores); optional count changes the reply shape |
| ZPOPMIN | Returns alternating member/score pairs (double scores); optional count changes the reply shape |
| ZRANDMEMBER | Return shape depends on the optional count/WITHSCORES flags |
| ZRANGEBYLEX | Lex range syntax plus LIMIT flag |
| ZRANGEBYSCORE | Double score args plus WITHSCORES/LIMIT flags |
| ZRANGESTORE | Two keys (destination + source) plus BYSCORE/BYLEX/REV/LIMIT flags |
| ZREMRANGEBYLEX | Lex range syntax |
| ZREMRANGEBYSCORE | Double score args |
| ZREVRANGEBYLEX | Lex range syntax plus LIMIT flag |
| ZREVRANGEBYSCORE | Double score args plus WITHSCORES/LIMIT flags |
| ZSCAN | Cursor-based iteration with MATCH/COUNT flags; nested array reply (cursor + members/scores) |
| ZSCORE | Returns a double score as a bulk string — no double decoding support |
| ZUNION | Multi-key plus WEIGHTS/AGGREGATE/WITHSCORES flags |
| ZUNIONSTORE | Multi-key plus WEIGHTS/AGGREGATE flags |

### Stream commands

| Command | Reason for skipping |
|---|---|
| XACK | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model (entry IDs and group names as args; variadic IDs) |
| XACKDEL | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model (KEEPREF/DELREF/ACKED flags plus IDS numids syntax) |
| XADD | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model; many optional flags (NOMKSTREAM/KEEPREF/IDMP/MAXLEN/MINID/LIMIT) plus field/value pairs |
| XAUTOCLAIM | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model; COUNT/JUSTID flags; complex nested reply |
| XCFGSET | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model; IDMP-DURATION/IDMP-MAXSIZE flags (new 8.12 idempotency feature) |
| XCLAIM | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model; many flags (IDLE/TIME/RETRYCOUNT/FORCE/JUSTID/LASTID); complex reply |
| XDEL | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model (entry IDs as args) |
| XDELEX | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model (KEEPREF/DELREF/ACKED flags plus IDS numids syntax) |
| XGROUP CREATE | XGROUP subcommand family plus consumer-group semantics |
| XGROUP CREATECONSUMER | XGROUP subcommand family plus consumer-group semantics |
| XGROUP DELCONSUMER | XGROUP subcommand family plus consumer-group semantics |
| XGROUP DESTROY | XGROUP subcommand family plus consumer-group semantics |
| XGROUP SETID | XGROUP subcommand family plus consumer-group semantics |
| XIDMPRECORD | New 8.12 idempotency internals (producer-id/iid/stream-id args) |
| XINFO CONSUMERS | XINFO subcommand family; complex nested reply |
| XINFO GROUPS | XINFO subcommand family; complex nested reply |
| XINFO STREAM | XINFO subcommand family; FULL/COUNT flags; complex nested reply |
| XLEN | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model wholesale; adding only XLEN would imply stream support that does not exist |
| XNACK | New 8.12 command; group plus SILENT/FAIL/FATAL enum plus IDS numids syntax plus RETRYCOUNT/FORCE flags |
| XPENDING | Optional IDLE/start/end/count/consumer args; complex nested reply |
| XRANGE | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model (entry-ID args plus COUNT flag; nested entry arrays) |
| XREAD | BLOCK option (blocking) plus multi-key STREAMS plus stream IDs; complex nested reply |
| XREADGROUP | Consumer group plus BLOCK option (blocking) plus multi-key plus many flags |
| XREVRANGE | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model (entry-ID args plus COUNT flag; nested entry arrays) |
| XSETID | Stream family skipped — stream commands center on entry IDs and consumer groups that do not fit the I/O value model; ENTRIESADDED/MAXDELETEDID flags; server-state command |
| XTRIM | MAXLEN/MINID enum plus threshold syntax plus LIMIT/KEEPREF/DELREF/ACKED flags |

### Bitmap commands

| Command | Reason for skipping |
|---|---|
| BITFIELD | Sub-command style mini-language (GET/SET/INCRBY/OVERFLOW with encoding args) |
| BITFIELD_RO | Sub-command style mini-language (GET with encoding args) |
| BITOP | Operation enum (AND/OR/XOR/NOT/DIFF/DIFF1/ANDOR/ONE) plus multi-key (destination + sources) |

### Array commands

| Command | Reason for skipping |
|---|---|
| ARCOUNT | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client |
| ARDEL | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; variadic indexes |
| ARDELRANGE | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; variadic start/end pairs |
| ARGET | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client |
| ARGETRANGE | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client |
| ARGREP | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; EXACT/MATCH/GLOB/RE mode enum plus AND/OR/LIMIT/WITHVALUES/NOCASE flags |
| ARINFO | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; FULL flag; complex reply |
| ARINSERT | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; variadic values |
| ARLASTITEMS | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; REV flag |
| ARLEN | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client |
| ARMGET | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; variadic indexes |
| ARMSET | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; variadic index/value pairs |
| ARNEXT | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client |
| AROP | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; operation enum (SUM/MIN/MAX/AND/OR/XOR/MATCH/USED) |
| ARRING | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; fixed-size ring semantics plus variadic values |
| ARSCAN | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; range scan with LIMIT flag |
| ARSEEK | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client |
| ARSET | New Redis 8.12 array data type — family skipped wholesale; no array-type support in the client; variadic values |

### HyperLogLog commands

| Command | Reason for skipping |
|---|---|
| PFDEBUG | Debug/admin introspection command with subcommands |
| PFMERGE | Multi-key command — cross-slot routing is ambiguous in cluster mode (router.send takes a single routing key) (destination plus source keys) |
| PFSELFTEST | Debug/self-test admin command |

### Geospatial commands

| Command | Reason for skipping |
|---|---|
| GEOADD | Requires double longitude/latitude encoding — no float support; also NX/XX/CH flags |
| GEODIST | Returns a double distance; optional unit enum (M/KM/FT/MI) |
| GEOHASH | Variadic members; array reply contains nulls for missing members |
| GEOPOS | Nested array reply ([longitude, latitude] per member) — complex return type with double coords |
| GEORADIUS | Double coords plus unit enum plus many flags (WITHCOORD/WITHDIST/WITHHASH/COUNT/ASC/DESC/STORE) |
| GEORADIUSBYMEMBER | Double radius plus unit enum plus many flags; deprecated in favor of GEOSEARCH |
| GEORADIUSBYMEMBER_RO | Read-only variant of GEORADIUSBYMEMBER — same flags; deprecated in favor of GEOSEARCH |
| GEORADIUS_RO | Read-only variant of GEORADIUS — double coords plus many flags |
| GEOSEARCH | Double coords plus FROMMEMBER/FROMLONLAT and BYRADIUS/BYBOX mode enums plus many flags |
| GEOSEARCHSTORE | Two keys plus double coords plus mode enums plus flags |

### JSON commands

| Command | Reason for skipping |
|---|---|
| JSON.ARRAPPEND | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.ARRINDEX | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.ARRINSERT | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.ARRLEN | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.ARRPOP | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.ARRTRIM | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.CLEAR | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.DEBUG | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.DEBUG MEMORY | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.DEL | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.FORGET | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.GET | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.MERGE | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.MGET | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.MSET | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.NUMINCRBY | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.NUMMULTBY | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.NUMPOWBY | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.OBJKEYS | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.OBJLEN | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.RESP | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.SET | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.STRAPPEND | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.STRLEN | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.TOGGLE | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |
| JSON.TYPE | JSON.* module subcommand — explicit skip category; also needs JSON path/value handling |

### Search commands

| Command | Reason for skipping |
|---|---|
| FT.AGGREGATE | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.ALIASADD | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.ALIASDEL | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.ALIASLIST | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.ALIASUPDATE | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.ALTER | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.CONFIG GET | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.CONFIG SET | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.CREATE | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.CURSOR DEL | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.CURSOR READ | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.DICTADD | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.DICTDEL | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.DICTDUMP | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.DROPINDEX | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.EXPLAIN | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.EXPLAINCLI | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.HYBRID | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.INFO | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.PROFILE | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.SEARCH | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.SPELLCHECK | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.SYNDUMP | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.SYNUPDATE | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT.TAGVALS | FT.* module subcommand — explicit skip category; complex args and nested replies |
| FT._LIST | FT.* module subcommand — explicit skip category; complex args and nested replies |

### Time series commands

| Command | Reason for skipping |
|---|---|
| TS.ADD | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.ALTER | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.CREATE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.CREATERULE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.DECRBY | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.DEL | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.DELETERULE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.GET | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.INCRBY | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.INFO | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.MADD | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.MGET | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.MRANGE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.MREVRANGE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.NRANGE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.NREVRANGE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.QUERYINDEX | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.QUERYLABELS | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.RANGE | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.READ | TS.* module subcommand — explicit skip category; double values and complex replies |
| TS.REVRANGE | TS.* module subcommand — explicit skip category; double values and complex replies |

### Vector set commands

| Command | Reason for skipping |
|---|---|
| VADD | Requires double vector encoding (FP32/VALUES) plus REDUCE/CAS/NOQUANT/Q8/BIN/EF/SETATTR/M flags |
| VCARD | Vector-set family skipped wholesale — core commands (VADD/VSIM) need double vector encoding, so the family is left incomplete |
| VDIM | Vector-set family skipped wholesale — core commands (VADD/VSIM) need double vector encoding, so the family is left incomplete |
| VEMB | Returns a double vector (array of floats) — no double decoding support; vector-set family skipped |
| VGETATTR | Returns JSON attributes; vector-set family skipped |
| VINFO | Complex nested reply; vector-set family skipped |
| VISMEMBER | Vector-set family skipped wholesale — core commands (VADD/VSIM) need double vector encoding, so the family is left incomplete |
| VLINKS | Optional WITHSCORES flag (double scores); vector-set family skipped |
| VRANDMEMBER | Optional count changes the reply shape; vector-set family skipped |
| VRANGE | Optional count plus member/score replies; vector-set family skipped |
| VREM | Vector-set family skipped wholesale — core commands (VADD/VSIM) need double vector encoding, so the family is left incomplete |
| VSETATTR | Takes a raw JSON object string arg; vector-set family skipped |
| VSIM | Double vector encoding plus WITHSCORES/WITHATTRIBS/COUNT/EPSILON/EF/FILTER/FILTER-EF/TRUTH/NOTHREAD flags |

### Pub/Sub commands

| Command | Reason for skipping |
|---|---|
| PSUBSCRIBE | Pub/Sub requires a different interaction model (persistent subscribed connections) — out of scope for the request/response router |
| PUBLISH | Pub/Sub family — different interaction model; channel args do not fit key/value routing |
| PUBSUB CHANNELS | Pub/Sub subcommand family — different interaction model |
| PUBSUB NUMPAT | Pub/Sub subcommand family — different interaction model |
| PUBSUB NUMSUB | Pub/Sub subcommand family — different interaction model |
| PUBSUB SHARDCHANNELS | Pub/Sub subcommand family — different interaction model |
| PUBSUB SHARDNUMSUB | Pub/Sub subcommand family — different interaction model |
| PUNSUBSCRIBE | Pub/Sub requires a different interaction model (persistent subscribed connections) — out of scope for the request/response router |
| SPUBLISH | Pub/Sub family (sharded) — different interaction model; channel args do not fit key/value routing |
| SSUBSCRIBE | Pub/Sub requires a different interaction model (persistent subscribed connections) — out of scope for the request/response router |
| SUBSCRIBE | Pub/Sub requires a different interaction model (persistent subscribed connections) — out of scope for the request/response router |
| SUNSUBSCRIBE | Pub/Sub requires a different interaction model (persistent subscribed connections) — out of scope for the request/response router |
| UNSUBSCRIBE | Pub/Sub requires a different interaction model (persistent subscribed connections) — out of scope for the request/response router |

### Transaction commands

| Command | Reason for skipping |
|---|---|
| DISCARD | Transactions require connection-pinned state across commands — incompatible with the router/connection model |
| EXEC | Transactions require connection-pinned state across commands — incompatible with the router/connection model |
| MULTI | Transactions require connection-pinned state across commands — incompatible with the router/connection model |
| UNWATCH | Transactions require connection-pinned state across commands — incompatible with the router/connection model |
| WATCH | Transactions require connection-pinned state across commands — incompatible with the router/connection model |

### Scripting commands

| Command | Reason for skipping |
|---|---|
| EVAL | Multi-key (numkeys) plus script body and arg arrays — cross-slot routing ambiguous; complex arg structure |
| EVALSHA | Multi-key (numkeys) plus script body and arg arrays — cross-slot routing ambiguous; complex arg structure |
| EVALSHA_RO | Multi-key (numkeys) plus script body and arg arrays — cross-slot routing ambiguous; complex arg structure |
| EVAL_RO | Multi-key (numkeys) plus script body and arg arrays — cross-slot routing ambiguous; complex arg structure |
| FCALL | Multi-key (numkeys) plus function name and arg arrays — cross-slot routing ambiguous |
| FCALL_RO | Multi-key (numkeys) plus function name and arg arrays — cross-slot routing ambiguous |
| FUNCTION DELETE | FUNCTION subcommand family — explicit skip category |
| FUNCTION DUMP | FUNCTION subcommand family — explicit skip category |
| FUNCTION FLUSH | FUNCTION subcommand family — explicit skip category |
| FUNCTION KILL | FUNCTION subcommand family — explicit skip category |
| FUNCTION LIST | FUNCTION subcommand family — explicit skip category |
| FUNCTION LOAD | FUNCTION subcommand family — explicit skip category |
| FUNCTION RESTORE | FUNCTION subcommand family — explicit skip category |
| FUNCTION STATS | FUNCTION subcommand family — explicit skip category |
| SCRIPT DEBUG | SCRIPT subcommand family — explicit skip category |
| SCRIPT EXISTS | SCRIPT subcommand family — explicit skip category |
| SCRIPT FLUSH | SCRIPT subcommand family — explicit skip category |
| SCRIPT KILL | SCRIPT subcommand family — explicit skip category |
| SCRIPT LOAD | SCRIPT subcommand family — explicit skip category |

### Connection commands

| Command | Reason for skipping |
|---|---|
| AUTH | Connection-state command (credentials) — belongs to connection setup, not the per-command API |
| CLIENT CACHING | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled (YES/NO tracking-mode enum) |
| CLIENT GETNAME | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled |
| CLIENT GETREDIR | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled |
| CLIENT INFO | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; returns a large unstructured text blob |
| CLIENT LIST | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; TYPE/ID flags plus large unstructured text reply |
| CLIENT NO-EVICT | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled (ON/OFF connection-state enum) |
| CLIENT NO-TOUCH | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled (ON/OFF connection-state enum) |
| CLIENT PAUSE | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; admin (server-wide pause) plus WRITE/ALL flag |
| CLIENT REPLY | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; ON/OFF/SKIP reply-mode enum would break the request/response model |
| CLIENT SETINFO | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled (LIB-NAME/LIB-VER enum) |
| CLIENT SETNAME | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled (connection-state command) |
| CLIENT TRACKING | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; many flags (REDIRECT/PREFIX/BCAST/OPTIN/OPTOUT/NOLOOP) |
| CLIENT TRACKINGINFO | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; complex nested reply |
| CLIENT UNBLOCK | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; admin plus TIMEOUT/ERROR flag |
| CLIENT UNPAUSE | CLIENT subcommand family — connection-state/admin commands; only CLIENT ID and CLIENT KILL are modeled; admin command |
| HELLO | Protocol negotiation with optional AUTH/SETNAME args; returns a map-like nested structure |
| QUIT | Closes the connection — incompatible with connection reuse/pooling in this client |
| RESET | Connection-state command — resets connection state and interacts with connection reuse |

### Server commands

| Command | Reason for skipping |
|---|---|
| ACL CAT | ACL subcommand family — admin/user management |
| ACL DELUSER | ACL subcommand family — admin/user management |
| ACL DRYRUN | ACL subcommand family — admin/user management; arbitrary command args |
| ACL GENPASS | ACL subcommand family — admin/user management; optional bits arg |
| ACL GETUSER | ACL subcommand family — admin/user management; complex nested reply |
| ACL LIST | ACL subcommand family — admin/user management |
| ACL LOAD | ACL subcommand family — admin/user management |
| ACL LOG | ACL subcommand family — admin/user management; count/RESET flag |
| ACL SAVE | ACL subcommand family — admin/user management |
| ACL SETUSER | ACL subcommand family — admin/user management; variadic rule args |
| ACL USERS | ACL subcommand family — admin/user management |
| ACL WHOAMI | ACL subcommand family — admin/user management |
| BACKUP ABORT | BACKUP subcommand family — admin/backup management (new 8.12) |
| BACKUP CLEANUP | BACKUP subcommand family — admin/backup management (new 8.12) |
| BACKUP LIST | BACKUP subcommand family — admin/backup management (new 8.12) |
| BACKUP SEAL | BACKUP subcommand family — admin/backup management (new 8.12) |
| BACKUP START | BACKUP subcommand family — admin/backup management (new 8.12) |
| BACKUP STATUS | BACKUP subcommand family — admin/backup management (new 8.12) |
| BGREWRITEAOF | Admin/server-management command |
| BGSAVE | Admin/server-management command; optional SCHEDULE flag |
| COMMAND | COMMAND subcommand family; returns nested arrays of command metadata |
| COMMAND COUNT | COMMAND subcommand family — server introspection |
| COMMAND DOCS | COMMAND subcommand family; complex nested reply (command docs) |
| COMMAND GETKEYS | COMMAND subcommand family; arbitrary command args |
| COMMAND GETKEYSANDFLAGS | COMMAND subcommand family; complex nested reply |
| COMMAND INFO | COMMAND subcommand family; complex nested reply |
| COMMAND LIST | COMMAND subcommand family; FILTERBY flags plus large nested reply |
| CONFIG GET | CONFIG subcommand family — explicit skip category; returns a parameter map |
| CONFIG RESETSTAT | CONFIG subcommand family — explicit skip category — admin |
| CONFIG REWRITE | CONFIG subcommand family — explicit skip category — admin; rewrites the config file |
| CONFIG SET | CONFIG subcommand family — explicit skip category — admin/dangerous |
| FAILOVER | Admin/replication command; TO/FORCE/ABORT/TIMEOUT flags |
| HOTKEYS | HOTKEYS subcommand family (new 8.12) — admin monitoring |
| HOTKEYS GET | HOTKEYS subcommand family (new 8.12) |
| HOTKEYS RESET | HOTKEYS subcommand family (new 8.12) |
| HOTKEYS START | HOTKEYS subcommand family; METRICS/CPU/NET/COUNT/DURATION/SAMPLE/SLOTS flags |
| HOTKEYS STOP | HOTKEYS subcommand family (new 8.12) |
| INFO | Returns a large unstructured text blob with optional section args — better suited to raw() |
| LATENCY DOCTOR | LATENCY subcommand family — admin diagnostics |
| LATENCY GRAPH | LATENCY subcommand family — admin diagnostics |
| LATENCY HISTOGRAM | LATENCY subcommand family — admin diagnostics |
| LATENCY HISTORY | LATENCY subcommand family — admin diagnostics |
| LATENCY LATEST | LATENCY subcommand family — admin diagnostics |
| LATENCY RESET | LATENCY subcommand family — admin diagnostics |
| LOLWUT | Novelty command returning an unstructured text blob; optional VERSION arg |
| MEMORY DOCTOR | MEMORY subcommand family — admin diagnostics |
| MEMORY MALLOC-STATS | MEMORY subcommand family — admin diagnostics |
| MEMORY PURGE | MEMORY subcommand family — admin |
| MEMORY STATS | MEMORY subcommand family — admin diagnostics; nested reply |
| MEMORY USAGE | MEMORY subcommand family; SAMPLES flag |
| MODULE LIST | MODULE subcommand family — admin/module management |
| MODULE LOAD | MODULE subcommand family — admin/dangerous (loads native code) |
| MODULE LOADEX | MODULE subcommand family — admin/dangerous; CONFIG/ARGS flags |
| MODULE UNLOAD | MODULE subcommand family — admin |
| MONITOR | Streaming debug command — different interaction model (echoes every command) |
| PSYNC | Replication-internal protocol command |
| REPLCONF | Replication-internal protocol command |
| REPLICAOF | Admin/replication command with host/port args |
| RESTORE-ASKING | Binary serialized payload plus REPLACE/ABSTTL/IDLETIME/FREQ flags; cluster-internal variant of RESTORE |
| ROLE | Returns a nested array describing the replication role |
| SAVE | Admin command — blocks the server while saving |
| SHUTDOWN | Admin/dangerous command — explicit skip category; NOSAVE/SAVE/NOW/FORCE/ABORT flags |
| SLAVEOF | Admin/replication command; deprecated alias of REPLICAOF |
| SLOWLOG GET | SLOWLOG subcommand family; nested array reply |
| SLOWLOG LEN | SLOWLOG subcommand family |
| SLOWLOG RESET | SLOWLOG subcommand family — admin |
| SWAPDB | Admin/dangerous — swaps entire databases |
| SYNC | Replication-internal protocol command |
| TIME | Returns a two-element array (seconds, microseconds) — needs a dedicated type for a clean API |

### Cluster commands

| Command | Reason for skipping |
|---|---|
| ASKING | Cluster-internal connection flag — handled by the cluster router, not the user API |
| CLUSTER ADDSLOTS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER ADDSLOTSRANGE | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER BUMPEPOCH | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER COUNT-FAILURE-REPORTS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER COUNTKEYSINSLOT | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER DELSLOTS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER DELSLOTSRANGE | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER FAILOVER | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER FLUSHSLOTS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER FORGET | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER GETKEYSINSLOT | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER INFO | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER KEYSLOT | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER LINKS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER MEET | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER MIGRATION | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala); IMPORT/CANCEL/STATUS mode enum |
| CLUSTER MYID | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER MYSHARDID | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER NODES | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER REPLICAS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER REPLICATE | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER RESET | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala); HARD/SOFT flag |
| CLUSTER SAVECONFIG | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER SET-CONFIG-EPOCH | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER SETSLOT | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala); IMPORTING/MIGRATING/NODE/STABLE mode enum |
| CLUSTER SHARDS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER SLAVES | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| CLUSTER SLOT-STATS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala); SLOTSRANGE/ORDERBY mode enum plus flags |
| CLUSTER SLOTS | CLUSTER subcommand family — explicit skip category; cluster administration is handled internally by the library (Cluster.scala) |
| READONLY | Cluster-internal connection mode — managed by the router |
| READWRITE | Cluster-internal connection mode — managed by the router |

### Generic commands

| Command | Reason for skipping |
|---|---|
| COPY | Two keys (cross-slot routing) plus DB/REPLACE flags |
| DUMP | Returns a binary serialized payload — needs a byte-array return type, not Decoder[O] |
| KEYS | Cluster-unsafe (only returns keys on the node it lands on); glob-pattern arg outside the value model; O(N) over the keyspace |
| MIGRATE | Admin/migration command with host/port/timeout plus COPY/REPLACE/AUTH/AUTH2/KEYS flags |
| MOVE | Database-management command; unsupported in cluster mode |
| OBJECT ENCODING | OBJECT subcommand family — explicit skip category; server introspection |
| OBJECT FREQ | OBJECT subcommand family — explicit skip category; server introspection |
| OBJECT IDLETIME | OBJECT subcommand family — explicit skip category; server introspection |
| OBJECT REFCOUNT | OBJECT subcommand family — explicit skip category; server introspection |
| RANDOMKEY | Cluster-unsafe — returns a key from only the node it lands on |
| RESTORE | Binary serialized payload plus REPLACE/ABSTTL/IDLETIME/FREQ flags |
| SCAN | Cursor-based iteration plus MATCH/COUNT/TYPE flags; cluster-unsafe (per-node); nested reply (cursor + keys) |
| SORT | Many optional flags (BY/LIMIT/GET/ASC/DESC/ALPHA/STORE) |
| SORT_RO | Read-only variant of SORT — same large flag set |
| WAIT | Blocking command — explicit skip category (waits for replica acknowledgements) |
| WAITAOF | Blocking command — explicit skip category (waits for AOF fsync on local and replica instances) |

Total skipped: 404
