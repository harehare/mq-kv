# Commands

| Group | Commands |
| --- | --- |
| Server | `AUTH` `ACL` `PING` `ECHO` `HELLO` `INFO` `TIME` `SELECT` `CLIENT` `CONFIG` `SLOWLOG` `QUIT` `RESET` `COMMAND` `CLUSTER` |
| Persistence | `BGREWRITEAOF` `SAVE` `BGSAVE` `LASTSAVE` `SHUTDOWN` |
| Replication | `REPLICAOF` `SLAVEOF` `ROLE` `WAIT` `WAITAOF` `FAILOVER` `SYNC` `VOTE` `LEADER` `ASKING` `READONLY` `READWRITE` |
| Operations | `MONITOR` `LATENCY` `COMMANDLOG` `HOTKEYS` `MODULE` |
| Pub/Sub | `SUBSCRIBE` `UNSUBSCRIBE` `PSUBSCRIBE` `PUNSUBSCRIBE` `PUBLISH` `PUBSUB` `SSUBSCRIBE` `SUNSUBSCRIBE` `SPUBLISH` |
| Transaction | `MULTI` `EXEC` `DISCARD` `WATCH` `UNWATCH` |
| Keys | `DEL` `UNLINK` `EXISTS` `TOUCH` `TYPE` `KEYS` `SCAN` `DBSIZE` `MOVE` `SWAPDB` `RENAME` `RENAMENX` `RANDOMKEY` `COPY` `DUMP` `RESTORE` `MIGRATE` `FLUSHDB` `FLUSHALL` |
| Expiry | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `EXPIRETIME` `PEXPIRETIME` `TTL` `PTTL` `PERSIST` |
| String | `GET` `SET` `SETNX` `SETEX` `PSETEX` `GETSET` `GETDEL` `GETRANGE` `SETRANGE` `MGET` `MSET` `INCR` `DECR` `INCRBY` `DECRBY` `APPEND` `STRLEN` `MSETNX` `GETEX` `DELIFEQ` `INCRBYFLOAT` `MSETEX` `SUBSTR` `LCS` `DELEX` `INCREX` |
| Hash | `HSET` `HSETNX` `HGET` `HMGET` `HDEL` `HGETALL` `HKEYS` `HVALS` `HLEN` `HSTRLEN` `HEXISTS` `HINCRBY` `HINCRBYFLOAT` `HSCAN` `HRANDFIELD` `HEXPIRE` `HPEXPIRE` `HEXPIREAT` `HPEXPIREAT` `HTTL` `HPTTL` `HEXPIRETIME` `HPEXPIRETIME` `HPERSIST` `HSETEX` `HGETEX` `HMSET` `HGETDEL` |
| List | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` `LINDEX` `LSET` `LREM` `LTRIM` `LPUSHX` `RPUSHX` `LINSERT` `LMOVE` `RPOPLPUSH` `BLPOP` `BRPOP` `BLMOVE` `BRPOPLPUSH` `LPOS` `LMPOP` `BLMPOP` |
| Set | `SADD` `SREM` `SPOP` `SMEMBERS` `SISMEMBER` `SCARD` `SINTER` `SUNION` `SDIFF` `SSCAN` `SMISMEMBER` `SMOVE` `SINTERSTORE` `SUNIONSTORE` `SDIFFSTORE` `SRANDMEMBER` `SINTERCARD` |
| Sorted set | `ZADD` `ZREM` `ZSCORE` `ZMSCORE` `ZCARD` `ZCOUNT` `ZRANGE` `ZRANGEBYSCORE` `ZRANK` `ZINCRBY` `ZPOPMIN` `ZPOPMAX` `ZSCAN` `ZREVRANGE` `ZREVRANK` `ZREMRANGEBYRANK` `ZREMRANGEBYSCORE` `BZPOPMIN` `BZPOPMAX` `ZREVRANGEBYSCORE` `ZUNION` `ZINTER` `ZDIFF` `ZUNIONSTORE` `ZINTERSTORE` `ZDIFFSTORE` `ZMPOP` `BZMPOP` `ZRANDMEMBER` `ZRANGESTORE` `ZLEXCOUNT` `ZRANGEBYLEX` `ZREVRANGEBYLEX` `ZREMRANGEBYLEX` `ZINTERCARD` |
| Path hash | `PHSET` `PHMSET` `PHGET` `PHMGET` `PHGETALL` `PHDEL` `PHSCAN` `PHPATHSCAN` `PHPATHDEL` `PHPATHEXISTS` `PHPATHCOUNT` `PHPREFIXES` |
| Stream | `XADD` `XLEN` `XRANGE` `XREVRANGE` `XDEL` `XDELEX` `XACKDEL` `XTRIM` `XSETID` `XCFGSET` `XREAD` `XGROUP` `XREADGROUP` `XACK` `XPENDING` `XCLAIM` `XAUTOCLAIM` `XINFO` |
| Geo | `GEOADD` `GEOPOS` `GEOHASH` `GEODIST` `GEORADIUS` `GEORADIUS_RO` `GEORADIUSBYMEMBER` `GEORADIUSBYMEMBER_RO` `GEOSEARCH` `GEOSEARCHSTORE` |
| HyperLogLog | `PFADD` `PFCOUNT` `PFMERGE` |
| Bitmap | `SETBIT` `GETBIT` `BITCOUNT` `BITPOS` `BITOP` `BITFIELD` `BITFIELD_RO` |
| Sorting | `SORT` `SORT_RO` |
| Markdown | `MD.SET` `MD.GET` `MD.TOC` `MD.SECTION` `MD.APPEND` `MD.QUERY` |
| Inspection | `OBJECT` `MEMORY USAGE` `MEMORY STATS` `MEMORY DOCTOR` `MEMORY PURGE` |
| Memory | `MEM.ADD` `MEM.SEARCH` `MEM.GET` `MEM.DEL` `MEM.LEN` `MEM.TOUCH` `MEM.RESTORE` `MEM.SEQ` |
| Script | `MQ.EVAL` `MQ.EVALSHA` `MQ.SCRIPT` (experimental) |

`EXPIRE` and its variants take `NX`, `XX`, `GT` and `LT`. `HSCAN`, `SSCAN` and `ZSCAN`
return a key of up to 128 entries in one reply, and a larger one in parts. `HSCAN ... NOVALUES` and
`ZSCAN ... NOSCORES` leave out what goes with each name.

`SCAN` takes `MATCH`, `COUNT` and `TYPE`, which is one of `string`, `hash`, `list`, `set`,
`zset`, `stream`, `markdown` and `memory`.

`SET ... IFEQ old` writes only if the key holds `old`, and `DELIFEQ key old` deletes only
if it does. `ZADD` takes `NX`, `XX`, `GT`, `LT`, `CH` and `INCR`. Patterns for `KEYS`,
`SCAN`, subscriptions and ACLs take `*`, `?`, `[a-z]`, `[^a]` and `\` escapes.

`INCRBYFLOAT` and `HINCRBYFLOAT` use 64-bit floats, so `0.1` plus `0.2` reads
`0.30000000000000004`, where Valkey says `0.3`.

## Sorted sets and hash fields

`ZRANGE` takes `BYSCORE`, `BYLEX`, `REV`, `LIMIT` and `WITHSCORES`. The `ZUNION` family
takes `WEIGHTS` and `AGGREGATE`, and treats a set as scoring 1.

A hash field can expire on its own: `HEXPIRE key seconds FIELDS n field...`. `HSET` drops a
field's expiry, and `HINCRBY` keeps it. `HSETEX` sets fields together with an expiry, and
`HGETEX` reads them while changing it.

## Path hashes

A path hash keeps a hash at each path under one key, as Valkey 9.2 does: `PHSET`, `PHGET`,
`PHGETALL`, `PHDEL` and `PHSCAN` work on one path, `PHMSET` and `PHMGET` on several.

```
PHSET conf /app FIELDS 1 log info
PHSET conf /app/db FIELDS 2 host localhost port 5432
PHPREFIXES conf /app/db/pool WITHVALUES   # /app/db, then /app
```

`PHPATHSCAN` lists the paths in the order of their bytes, and `PHPATHDEL ... WITHSUBPATHS`
removes all that start with one. A path is any string: `/` has no meaning of its own, so
`/a` is also a prefix of `/ab`. Fields do not expire on their own.

## Taking over what a consumer left

A group's reader that dies leaves what it was given pending. As in Redis 8.4,
`XREADGROUP ... CLAIM <min-idle-ms> STREAMS key >` takes over the entries that
have been pending that long, the longest first, and then reads new ones, in one
command. `COUNT` covers both. Each entry then also carries how long it waited and
how often it had been given out before, both 0 for a new one. With `BLOCK` it also
wakes when a pending entry has waited long enough. Valkey has no `CLAIM`.

```text
XREADGROUP GROUP workers w2 COUNT 10 BLOCK 5000 CLAIM 60000 STREAMS jobs >
```

## Adding an entry only once

A producer that gets no reply cannot tell whether its `XADD` ran. With an idempotent ID it can simply send it again:

```
XADD orders IDMP worker-1 order-42 * item book
XADD orders IDMPAUTO worker-1 * item book
```

The second time, the reply is the ID of the entry added the first time, and nothing is added or trimmed. `IDMP` takes the message's ID from the caller; `IDMPAUTO` makes it from the fields and values, in their order. Both need the entry ID `*`, and each producer's IDs are its own.

An ID is remembered for 100 seconds, and at most 100 of each producer; `XCFGSET key IDMP-DURATION seconds IDMP-MAXSIZE ids` changes that (up to 86400 and 10000) and forgets what has been seen. Trimming or deleting an entry does not forget its ID. The IDs are kept in the append only file and on replicas, and `XINFO STREAM` counts them.

The commands follow Redis 8.6. Valkey has none of them.

## Scripts

`MQ.EVAL script numkeys key... arg...` runs a script written in mq, with no other command
in between. It is experimental. Lua (`EVAL`, `FCALL` and `FUNCTION`) is not supported.

```
MQ.EVAL 'if (to_number(kv_get(KEYS[0])) < 10): kv_incr(KEYS[0]) else: -1' 1 counter
```

- `kv_call(name, [arg...])` runs a command on keys, such as
  `kv_call("LPUSH", [KEYS[0], "job"])`. Of the commands that name no key, only
  `TIME` and `PUBLISH` are offered. Other server, connection, pub/sub and
  transaction commands are not, nor is `SORT`.
- `kv_get(key)`, `kv_set(key, value)` and `kv_incr(key)` are short for `GET`,
  `SET` and `INCR`.
- Every key a command names must be among the keys passed, and the user must be
  allowed to run the command.
- Arrays and sets reply as mq arrays, maps as a flat array of names and values,
  and no value as `None`. A dict the script returns replies as a map, except that
  `{"ok": "PONG"}` replies as a status and `{"err": "CODE message"}` as an error.
- A script has 100 ms. Writes made before it fails stay.
- The writes are logged and replicated, not the script.
- mq numbers are 64-bit floats, so `to_number` rounds integers above 2^53.

`MQ.SCRIPT LOAD script` keeps a script, compiled, and returns its SHA1, for
`MQ.EVALSHA sha1 numkeys key... arg...` to run. `MQ.SCRIPT EXISTS sha1...` tells which
are kept, and `MQ.SCRIPT FLUSH` drops them all. Up to 1000 are kept. They are gone after a
restart and are not sent to replicas, so load them again when `MQ.EVALSHA` replies
`NOSCRIPT`.

A script, like an `MD.QUERY` program, reaches nothing outside the server: it can
import only the modules bundled with mq (`import "json" | json::json_parse(...)`),
sees no files or environment variables, `input` fails and `print` is discarded.

## Dump and restore

`DUMP` gives a value in a format of `mq-kv`'s own. `RESTORE` takes that, and the `DUMP` of
Valkey as well, so keys can be moved here, with `MIGRATE` on the other server, but not back.

`COMMAND`, `COMMAND COUNT`, `INFO`, `LIST`, `GETKEYS`, `GETKEYSANDFLAGS` and `DOCS`
describe the commands. `DOCS` gives a summary and the arguments, not Valkey's version and
complexity.

## Databases

There are 16 numbered databases, as Valkey has by default. A connection starts in 0 and
`SELECT` changes it; `MOVE`, `COPY ... DB` and `SWAPDB` work across them, and `FLUSHDB`
empties only the selected one. `WATCH`, blocking commands and notifications are per
database. `db=0,3` in an ACL limits which ones a user may use.

The append-only file and the replication stream mark a change outside database 0 as
`INDB n command...`, so each command says for itself where it goes. A file with such
marks cannot be loaded by an earlier version. During a full sync or an AOF rewrite,
`SWAPDB` or `FLUSHDB` makes the copy start again.

## Keyspace notifications

Changes to keys can be published, as in Redis. They are off until
`--notify-keyspace-events` or `CONFIG SET notify-keyspace-events` says what to publish:

```
CONFIG SET notify-keyspace-events KEA
PSUBSCRIBE __key*
```

`K` publishes on `__keyspace@<db>__:<key>` and `E` on `__keyevent@<db>__:<event>`. The events are
chosen by class: `g` generic, `$` string, `l` list, `s` set, `h` hash, `z` sorted set, `x`
expired, `e` evicted, `t` stream, `p` path hash and `d` the `MD.*` and `MEM.*` commands. `A` stands for all of them.
Apart from `A`, `n` tells of a key that is made and `m` of one that was asked for and was not there.
Replicas do not publish events.

## Blocking

`BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BZPOPMIN`, `BZPOPMAX`, `BLMPOP` and `BZMPOP` wait until there is
something to take, or the timeout in seconds passes (0 waits for ever). Those waiting
longest are served first. Inside `MULTI` they do not wait.

`HELLO 3` switches a connection to RESP3.

Not every option of each Redis command is supported.
