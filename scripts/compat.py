#!/usr/bin/env python3
"""Send the same commands to mq-kv and Valkey and report replies that differ.

usage: compat.py MQKV_PORT VALKEY_PORT   (both are flushed)

Every case is run twice, with RESP2 and with RESP3.
"""
import socket
import sys

# Replies whose element order is unspecified.
UNORDERED = {"SMEMBERS", "HKEYS", "HVALS", "KEYS", "HGETALL", "SINTER", "SUNION", "SDIFF", "SPOP"}

CASES = """
PING
PING hi
ECHO hi
SET k v
GET k
GET none
SET k w NX
SET k w XX GET
SET n 1 EX 100
TTL n
PTTL none
TTL k
SET k v EX 0
SET k v EX abc
SET k v NX XX
SET k v BOGUS
SETNX k x
GETDEL k
GETDEL k
MSET a 1 b 2
MSET a
MGET a b none
INCR a
DECRBY a 10
INCRBY a x
SET s abc
INCR s
SET odd 007
INCR odd
HSET hodd f 007
HINCRBY hodd f 1
SET even 4
INCRBY even 007
DECRBY even 007
HSET heven f 4
HINCRBY heven f 007
SET odd +5
INCR odd
HSET hodd f +5
HINCRBY hodd f 1
SET even 4
INCRBY even +5
DECRBY even +5
HSET heven f 4
HINCRBY heven f +5
SET odd -0
INCR odd
HSET hodd f -0
HINCRBY hodd f 1
SET even 4
INCRBY even -0
DECRBY even -0
HSET heven f 4
HINCRBY heven f -0
SET odd 0
INCR odd
HSET hodd f 0
HINCRBY hodd f 1
SET even 4
INCRBY even 0
DECRBY even 0
HSET heven f 4
HINCRBY heven f 0
SET odd -5
INCR odd
HSET hodd f -5
HINCRBY hodd f 1
SET even 4
INCRBY even -5
DECRBY even -5
HSET heven f 4
HINCRBY heven f -5
SET odd -
INCR odd
HSET hodd f -
HINCRBY hodd f 1
SET even 4
INCRBY even -
DECRBY even -
HSET heven f 4
HINCRBY heven f -
SET odd -05
INCR odd
HSET hodd f -05
HINCRBY hodd f 1
SET even 4
INCRBY even -05
DECRBY even -05
HSET heven f 4
HINCRBY heven f -05
SET odd 00
INCR odd
HSET hodd f 00
HINCRBY hodd f 1
SET even 4
INCRBY even 00
DECRBY even 00
HSET heven f 4
HINCRBY heven f 00
DEL odd hodd even heven
SET big 9223372036854775807
INCR big
DECRBY a -9223372036854775808
APPEND s def
STRLEN s
STRLEN none
EXISTS a a none
TYPE a
TYPE none
DEL a b none
RENAME none x
RENAME s t
EXPIRE t 100
PERSIST t
PERSIST t
EXPIRE none 10
EXPIRE t -1
EXISTS t
HSET h f1 1 f2 2
HSET h f1
HGET h f1
HGET h none
HINCRBY h f1 5
HINCRBY h f1 x
HGETALL h
HKEYS h
HVALS h
HLEN h
HEXISTS h f2
HDEL h f1 f2 none
EXISTS h
RPUSH l a b c
LPUSH l z y
LRANGE l 0 -1
LRANGE l -2 -1
LRANGE l 5 1
LINDEX l -1
LINDEX l 99
LLEN l
LPOP l
RPOP l 2
LPOP l 0
LPOP l -1
LPOP none
LPOP none 2
SADD set a b a
SISMEMBER set a
SCARD set
SMEMBERS set
SREM set a z
ZADD z 1 a 2 b 2 c
ZADD z 3 a
ZADD z x d
ZSCORE z a
ZSCORE z none
ZADD z 1.5 f 0.1 g
ZSCORE z f
ZSCORE z g
ZADD z inf i -inf j
ZSCORE z i
ZADD z 1e300 huge 3.0000000000000001 near
ZSCORE z huge
ZSCORE z near
ZADD f 1e-7 a 1.5e-5 b 0.0001 c 12345678.9 d 1e19 e
# 1e23 is left out: Valkey prints 99999999999999990000000 for the same double.
ZADD f -2.5e25 g 123456789012345678 h 0.000001234 i -0.5 j
ZADD f 1.7976931348623157e308 k 5e-324 l 100.5 m -0 n 4611686018427387904 o
ZRANGE f 0 -1 WITHSCORES
ZINCRBY z 0.2 g
ZINCRBY z -inf i
ZRANGE z 0 -1
ZRANGE z 0 -1 WITHSCORES
ZRANK z a
ZRANK z none
ZREM z a none
ZCARD z
SET str v
LPUSH str a
HGET str f
SADD str a
ZADD str 1 a
GET z
GET
NOSUCH a b
RPUSH bl a b c
BLPOP bl 0
BRPOP nothing bl 0
BLPOP nothing 0.01
BLPOP bl -1
BLPOP bl x
LMOVE bl bl2 LEFT RIGHT
LMOVE nothing bl2 LEFT RIGHT
LMOVE bl2 bl2 LEFT RIGHT
LMOVE bl2 bl3 UP RIGHT
BLMOVE nothing bl2 LEFT LEFT 0.01
BRPOPLPUSH nothing bl2 0.01
RPOPLPUSH bl2 bl3
BRPOPLPUSH bl3 bl2 0
LPUSHX nothing a
RPUSHX bl2 z y
LINSERT bl2 BEFORE z w
LINSERT bl2 AFTER none w
LINSERT nothing AFTER a w
LINSERT bl2 MIDDLE a w
LRANGE bl2 0 -1
ZADD bz 1 a 2 b 3 c 4 d 5 e
BZPOPMIN nothing bz 0
BZPOPMAX bz 0
BZPOPMIN nothing 0.01
ZREVRANGE bz 0 -1 WITHSCORES
ZREVRANGE bz 1 1
ZREVRANK bz b
ZREVRANK bz none
ZREMRANGEBYRANK bz 0 0
ZREMRANGEBYSCORE bz (3 4
ZRANGE bz 0 -1 WITHSCORES
SADD s1 a b c
SADD s2 b c d
SMISMEMBER s1 a z
SMISMEMBER nothing a
SINTERSTORE s3 s1 s2
SCARD s3
SUNIONSTORE s3 s1 s2
SCARD s3
SDIFFSTORE s3 s1 s2
SCARD s3
SDIFFSTORE s3 nothing s1
EXISTS s3
SMOVE s1 s2 a
SMOVE s1 s2 none
SMOVE nothing s2 a
SMOVE s2 s2 a
SCARD s2
MSETNX m1 1 m2 2
MSETNX m2 3 m3 3
MGET m1 m2 m3
EXPIRETIME m1
EXPIRETIME nothing
PEXPIREAT m1 4102444800123
EXPIRETIME m1
PEXPIRETIME m1
TTL nothing
SELECT 0
SELECT 99
FLUSHDB
DBSIZE
KEYS *
SCAN 0
SCAN x
SCAN 0 COUNT 0
CLUSTER KEYSLOT {user}.x
FLUSHALL
SET s hello
GETRANGE s 1 3
GETRANGE s -3 -1
GETRANGE s 3 1
GETRANGE s -100 -200
GETRANGE s 0 -100
GETRANGE missing 0 -1
SETRANGE s 1 EY
GET s
SETRANGE pad 3 x
GET pad
SETRANGE s -1 x
SETRANGE s 0
GETSET s new
SETEX t 100 v
TTL t
SETEX t 0 v
PSETEX t 100000 w
TTL t
HSETNX h f 1
HSETNX h f 2
HSET h g 22
HMGET h f g none
HMGET missing a b
HSTRLEN h g
HSCAN h 0
HSCAN h 0 MATCH f*
HSCAN h x
HSCAN missing 0
RPUSH l a b a c a d
LSET l 1 B
LSET l -1 D
LSET l 99 x
LSET missing 0 x
LREM l 1 a
LRANGE l 0 -1
LREM l -1 a
LRANGE l 0 -1
LREM l 0 a
LREM l 0 none
LTRIM l 1 -1
LRANGE l 0 -1
LTRIM l 5 10
EXISTS l
SADD a 1 2 3 4
SADD b 3 4 5
SINTER a b
SUNION a b
SDIFF a b
SINTER a missing
SDIFF missing a
SINTER a s
SSCAN b 0
SPOP missing
SPOP missing 3
SPOP a -1
SPOP a 0
SPOP a 10
EXISTS a
ZADD z 1 a 2 b 2 c 3 d
ZCOUNT z 2 3
ZCOUNT z (1 (3
ZCOUNT z -inf +inf
ZCOUNT z x 1
ZRANGEBYSCORE z 2 3
ZRANGEBYSCORE z (2 +inf WITHSCORES
ZRANGEBYSCORE z -inf +inf LIMIT 1 2
ZRANGEBYSCORE z -inf +inf WITHSCORES LIMIT 2 -1
ZRANGEBYSCORE z 3 1
ZMSCORE z a none d
ZSCAN z 0
ZPOPMIN z
ZPOPMAX z 2
ZPOPMIN z 0
ZPOPMIN z -1
ZPOPMIN missing
RENAMENX s pad
RENAMENX s s2
RENAMENX none x
UNLINK s2 pad none
TOUCH h h none
SET e v
EXPIRE e 100 XX
EXPIRE e 100 GT
EXPIRE e 100 LT
EXPIRE e 50 NX
EXPIRE e 200 GT
EXPIRE e 300 LT
EXPIRE e 100 NX GT
EXPIRE e 100 BOGUS
TTL e
PUBLISH nobody hi
PUBSUB NUMPAT
PUBSUB NUMSUB a b
MULTI
SET m 1
INCR m
LPUSH m x
EXEC
MULTI
NOSUCH
EXEC
MULTI
GET
EXEC
MULTI
DISCARD
EXEC
DISCARD
MULTI
MULTI
WATCH m
EXEC
WATCH m
SET m 5
MULTI
GET m
EXEC
WATCH m
MULTI
GET m
EXEC
FLUSHALL
SET cas a
SET cas b IFEQ x
SET cas b IFEQ a GET
SET cas c NX IFEQ b
SET nocas v IFEQ a
DELIFEQ cas a
DELIFEQ cas b
DELIFEQ cas b
SET g v
GETEX g
GETEX g EX 100
TTL g
GETEX g PERSIST
TTL g
GETEX g EX 0
GETEX g BOGUS
GETEX none
INCRBYFLOAT fl 10.5
INCRBYFLOAT fl -5
INCRBYFLOAT fl x
INCRBYFLOAT g 1
HINCRBYFLOAT hf f 2.5
HINCRBYFLOAT hf f x
ZADD zo XX 1 a
EXISTS zo
ZADD zo 5 a
ZADD zo NX 9 a 2 b
ZADD zo GT CH 3 a 4 b
ZADD zo LT CH 1 a 9 b
ZADD zo INCR 2 a
ZADD zo NX INCR 2 a
ZADD zo NX XX 1 a
ZADD zo GT LT 1 a
ZADD zo INCR 1 a 2 b
ZADD zo CH 1
ZRANGE zo 0 -1 WITHSCORES
RPUSH src x
COPY src dst
COPY src dst
COPY src dst REPLACE
COPY none dst2
COPY src src
LRANGE dst 0 -1
FLUSHALL
MSET hello 1 hallo 2 hillo 3 hxllo 4
KEYS h[ae]llo
KEYS h[^e]llo
KEYS h[a-i]llo
FLUSHALL
HSETEX hx FIELDS 2 a 1 b 2
HSETEX hx FNX FIELDS 1 a 3
HSETEX hx FNX FIELDS 1 c 3
HSETEX hx FXX FIELDS 2 a 4 z 4
HSETEX hx FXX EX 100 FIELDS 1 a 4
HTTL hx FIELDS 3 a b c
HSETEX hx KEEPTTL FIELDS 1 a 5
HTTL hx FIELDS 1 a
HSETEX hx FIELDS 1 a 6
HTTL hx FIELDS 1 a
HSETEX hx EX 100 KEEPTTL FIELDS 1 a 6
HSETEX hx FNX FXX FIELDS 1 a 6
HSETEX hx EX -1 FIELDS 1 a 6
HSETEX hx EX nope FIELDS 1 a 6
HSETEX hx FIELDS 2 a 6
HSETEX hx FIELDS 0
HSETEX hx FIELDS 1 a
HSETEX hx PXAT 1 FIELDS 1 gone v
HGET hx gone
HSETEX missing FXX FIELDS 1 a 1
EXISTS missing
HGETEX hx FIELDS 3 a b nope
HGETEX hx EX 100 FIELDS 2 a nope
HTTL hx FIELDS 2 a b
HGETEX hx PERSIST FIELDS 1 a
HTTL hx FIELDS 1 a
HGETEX hx PXAT 1 FIELDS 1 b
HEXISTS hx b
HGETEX missing FIELDS 2 a b
HGETEX hx EX 1 PERSIST FIELDS 1 a
HGETEX hx FIELDS 2 a
SET str v
HGETEX str FIELDS 1 a
HSETEX str FIELDS 1 a 1
WAIT 0 0
WAIT 1 10
SET w 1
WAIT 0 0
WAIT -1 0
WAIT a 0
WAIT 1 -1
WAIT 1 a
WAIT 1
WAITAOF 0 0 0
WAITAOF 0 1 10
WAITAOF 2 0 0
WAITAOF -1 0 0
WAITAOF 1 0 0
WAITAOF 0 -1 0
MULTI
WAIT 1 0
WAITAOF 0 1 0
EXEC
FLUSHALL
HMSET hm a 1 b 2
HMSET hm a
HMGET hm a b
HGETDEL hm FIELDS 2 a nope
HGETDEL hm FIELDS 1 b
EXISTS hm
HGETDEL missing FIELDS 2 a b
HGETDEL hm FIELDS 0
HGETDEL hm FIELDS 2 a
MSETEX 2 x 1 y 2
MSETEX 2 x 3 z 3 NX
EXISTS z
MSETEX 2 x 3 y 4 XX EX 100
TTL x
MSETEX 1 x 5 KEEPTTL
TTL x
MSETEX 1 x 5
TTL x
MSETEX 2 x 6 nope 1 XX
MSETEX 0 x 1
MSETEX -1 x 1
MSETEX 2 x 1
MSETEX 1 x 1 NX XX
MSETEX 1 x 1 EX 0
MSETEX 1 x 1 GET
MSETEX 1 x 1 PXAT 1
EXISTS x
SET s Hello
SUBSTR s 1 3
SUBSTR s -3 -1
RPUSH l1 a b c d
LMPOP 2 none l1 LEFT
LMPOP 1 l1 RIGHT COUNT 2
LMPOP 1 l1 LEFT COUNT 10
EXISTS l1
LMPOP 1 l1 LEFT
LMPOP 0 l1 LEFT
LMPOP -1 l1 LEFT
LMPOP 2 l1 LEFT
LMPOP 1 l1 UP
LMPOP 1 l1 LEFT COUNT 0
LMPOP 1 l1 LEFT COUNT
LMPOP 1 s LEFT
RPUSH l1 a b c
BLMPOP 0 2 none l1 LEFT
BLMPOP 1 1 l1 RIGHT COUNT 5
BLMPOP 0.01 1 l1 LEFT
BLMPOP -1 1 l1 LEFT
BLMPOP a 1 l1 LEFT
ZADD zm 1 a 2 b 3 c 4 d
ZMPOP 2 none zm MIN
ZMPOP 1 zm MAX COUNT 2
ZMPOP 1 zm MIN COUNT 10
EXISTS zm
ZMPOP 1 zm MIN
ZMPOP 1 zm MID
ZMPOP 0 zm MIN
ZMPOP 1 s MIN
ZADD zm 1 a 2 b
BZMPOP 0 1 zm MAX
BZMPOP 0.01 1 none MIN
ZADD zr 1.5 only
ZRANDMEMBER zr
ZRANDMEMBER zr 1
ZRANDMEMBER zr 5 WITHSCORES
ZRANDMEMBER zr -3
ZRANDMEMBER zr 0
ZRANDMEMBER missing
ZRANDMEMBER missing 2
ZRANDMEMBER zr 1 nope
ZADD lex 0 a 0 b 0 c 0 d
ZRANGEBYLEX lex - +
ZRANGEBYLEX lex [b (d
ZRANGEBYLEX lex - + LIMIT 1 2
ZRANGEBYLEX lex - + WITHSCORES
ZRANGEBYLEX lex b d
ZREVRANGEBYLEX lex + -
ZREVRANGEBYLEX lex (d [b LIMIT 0 1
ZLEXCOUNT lex - +
ZLEXCOUNT lex [b [c
ZLEXCOUNT lex + -
ZLEXCOUNT missing - +
ZRANGESTORE dst lex 0 1
ZRANGE dst 0 -1 WITHSCORES
ZRANGESTORE dst lex [b + BYLEX LIMIT 0 2
ZRANGE dst 0 -1
ZRANGESTORE dst lex 0 0 REV
ZRANGE dst 0 -1
ZRANGESTORE dst lex 5 6 BYSCORE
EXISTS dst
ZRANGESTORE dst missing 0 -1
ZRANGESTORE dst lex 0 -1 WITHSCORES
ZREMRANGEBYLEX lex [a [b
ZRANGE lex 0 -1
ZREMRANGEBYLEX lex - +
EXISTS lex
ZREMRANGEBYLEX missing - +
ZADD i1 1 a 2 b 3 c
SADD i2 a b z
ZINTERCARD 2 i1 i2
ZINTERCARD 2 i1 i2 LIMIT 1
ZINTERCARD 2 i1 i2 LIMIT 0
ZINTERCARD 2 i1 i2 LIMIT -1
ZINTERCARD 1 missing
ZINTERCARD 0 i1
ZINTERCARD 3 i1
ZINTERCARD 1 s
FLUSHALL
HSET rh f v
HGETALL rh
HGETALL missing
HRANDFIELD rh 1
HRANDFIELD rh 1 WITHVALUES
SADD rs only
SMEMBERS rs
SMEMBERS missing
SINTER rs rs
SUNION rs
SDIFF rs missing
SRANDMEMBER rs
SRANDMEMBER rs 1
SPOP rs 1
SPOP missing 1
ZADD rz 1.5 a 2 b inf c
ZSCORE rz a
ZSCORE rz none
ZMSCORE rz a none c
ZINCRBY rz 1 a
ZADD rz INCR 1 b
ZADD rz NX INCR 1 b
ZADD rz 3 d
ZRANGE rz 0 -1 WITHSCORES
ZRANGE rz 0 -1
ZREVRANGE rz 0 -1 WITHSCORES
ZRANGEBYSCORE rz -inf +inf WITHSCORES
ZREVRANGEBYSCORE rz +inf -inf WITHSCORES
ZUNION 1 rz WITHSCORES
ZINTER 1 rz WITHSCORES
ZDIFF 1 rz WITHSCORES
ZSCAN rz 0
ZPOPMIN rz
ZPOPMAX rz 1
ZPOPMIN rz 5
ZPOPMIN missing
ZPOPMIN missing 2
ZADD rz 1 a 2 b
BZPOPMIN rz 0
BZPOPMAX rz 0
BZPOPMIN rz 0.01
BLPOP missing 0.01
LPOP missing
LPOP missing 2
CONFIG GET maxmemory
CONFIG GET maxmemory-policy
MULTI
HGETALL rh
SMEMBERS missing
ZSCORE missing a
EXEC
FLUSHALL
HSET h a 1 b 2 c 3
HEXPIRE h 100 FIELDS 2 a none
HTTL h FIELDS 3 a b none
HEXPIRE h 100 NX FIELDS 1 a
HEXPIRE h 50 GT FIELDS 1 a
HEXPIRE h 50 LT FIELDS 1 a
HEXPIRE h 100 XX FIELDS 1 b
HPEXPIREAT h 4102444800123 FIELDS 1 b
HEXPIRETIME h FIELDS 1 b
HPEXPIRETIME h FIELDS 1 b
HPERSIST h FIELDS 3 b c none
HPERSIST h FIELDS 1 b
HEXPIRE h 0 FIELDS 1 c
HEXISTS h c
HEXPIRE missing 10 FIELDS 1 a
HTTL missing FIELDS 1 a
HEXPIRE h -1 FIELDS 1 a
HEXPIRE h 10 FIELDS 2 a
HEXPIRE h 10 FIELDS 0
HTTL str FIELDS 1
HRANDFIELD missing
HRANDFIELD missing 3
HRANDFIELD h 0
ZADD z 1 a 2 b 3 c 4 d
ZRANGE z 0 -1 REV
ZRANGE z 0 1 REV WITHSCORES
ZRANGE z (1 3 BYSCORE WITHSCORES
ZRANGE z 3 -inf BYSCORE REV
ZRANGE z -inf +inf BYSCORE LIMIT 1 2
ZRANGE z +inf -inf BYSCORE REV LIMIT 1 2 WITHSCORES
ZRANGE z 0 -1 LIMIT 0 1
ZRANGE z 0 -1 BYSCORE BYLEX
ZREVRANGEBYSCORE z 3 (1 WITHSCORES
ZREVRANGEBYSCORE z +inf -inf LIMIT 0 2
ZADD lex 0 a 0 b 0 c 0 d
ZRANGE lex - + BYLEX
ZRANGE lex [b (d BYLEX
ZRANGE lex + [b BYLEX REV
ZRANGE lex + - BYLEX
ZRANGE lex - + BYLEX WITHSCORES
ZRANGE lex a c BYLEX
ZADD y 10 b 20 c 30 e
SADD plain a e
ZUNION 2 z y WITHSCORES
ZUNION 2 z plain WITHSCORES
ZINTER 2 z y WEIGHTS 2 3 WITHSCORES
ZINTER 2 z y AGGREGATE MAX WITHSCORES
ZDIFF 2 z y WITHSCORES
ZUNIONSTORE out 3 z y missing AGGREGATE MIN
ZRANGE out 0 -1 WITHSCORES
ZINTERSTORE out 2 z missing
EXISTS out
ZDIFFSTORE out 2 z y
ZRANGE out 0 -1 WITHSCORES
ZUNION 0
ZUNION 3 z y
ZUNIONSTORE out 1 z WITHSCORES
ZDIFF 2 z y WEIGHTS 1 1
ZUNION 2 z str
SRANDMEMBER missing
SRANDMEMBER missing 3
SRANDMEMBER plain 0
SADD i1 a b c d
SADD i2 b c d e
SINTERCARD 2 i1 i2
SINTERCARD 2 i1 i2 LIMIT 2
SINTERCARD 2 i1 missing
SINTERCARD 0 i1
SINTERCARD 3 i1 i2
RPUSH p a b c b a b
LPOS p b
LPOS p b RANK 2
LPOS p b RANK -1
LPOS p b COUNT 0
LPOS p b COUNT 2 RANK -1
LPOS p b MAXLEN 1
LPOS p b COUNT 0 MAXLEN 4
LPOS p z
LPOS p z COUNT 1
LPOS missing a
LPOS p b RANK 0
XADD x 1-1 a 1
XADD x 1-2 b 2 c 3
XADD x 2 d 4
XADD x 2-* e 5
XADD x 3-0 f 6
XADD x 3-0 f 6
XADD x 0-0 f 6
XADD x 1 f
XADD x abc f v
XADD x 9-1
XADD none NOMKSTREAM * f v
XADD empty 0-* f v
XLEN x
XLEN none
TYPE x
XRANGE x - +
XRANGE x 1 2
XRANGE x (1-1 (3-0
XRANGE x - + COUNT 2
XRANGE x - + COUNT 0
XRANGE x + -
XRANGE none - +
XREVRANGE x + -
XREVRANGE x 2 1 COUNT 1
XRANGE x (18446744073709551615-18446744073709551615 +
XREAD STREAMS x 0
XREAD COUNT 2 STREAMS x none 1-1 0
XREAD STREAMS x $
XREAD STREAMS x 3
XREAD STREAMS x
XREAD STREAMS k 0
XGROUP CREATE x g 0
XGROUP CREATE x g 0
XGROUP CREATE none g $
XGROUP CREATE made g $ MKSTREAM
XLEN made
XGROUP CREATE x tail $
XREADGROUP GROUP g alice COUNT 2 STREAMS x >
XREADGROUP GROUP g bob COUNT 1 STREAMS x >
XREADGROUP GROUP g alice STREAMS x 0
XREADGROUP GROUP g carol STREAMS x 0
XREADGROUP GROUP nog alice STREAMS x >
XREADGROUP GROUP g alice STREAMS none >
XREADGROUP GROUP g alice STREAMS x $
XINFO GROUPS x
XPENDING x g
XPENDING x tail
XPENDING x nog
XPENDING x g - + 0
XACK x g 1-1
XACK x g 1-1
XACK x nog 1-1
XACK x g bad
XPENDING x g
XDEL x 1-2
XDEL x 1-2 9-9
XINFO GROUPS x
XREADGROUP GROUP g alice STREAMS x 0
XCLAIM x g carol 0 1-2 JUSTID
XCLAIM x g carol 0 2-0 JUSTID
XCLAIM x g carol 0 2-1
XCLAIM x g carol 0 2-1 FORCE JUSTID
XCLAIM x g carol 100000 2-0 JUSTID
XPENDING x g
XAUTOCLAIM x g dave 0 0
XAUTOCLAIM x g dave 0 0 COUNT 1 JUSTID
XAUTOCLAIM x g dave 0 0 COUNT 0
XREADGROUP GROUP g alice NOACK STREAMS x >
XPENDING x g
XGROUP CREATECONSUMER x g erin
XGROUP CREATECONSUMER x g erin
XGROUP DELCONSUMER x g dave
XGROUP DELCONSUMER x g dave
XGROUP SETID x g 0
XINFO GROUPS x
XGROUP SETID x g $
XINFO GROUPS x
XGROUP SETID x nog 0
XGROUP DESTROY x tail
XGROUP DESTROY x tail
XGROUP DESTROY none tail
XTRIM x MAXLEN 2
XTRIM x MINID = 3
XTRIM x MAXLEN ~ 0 LIMIT 10
XTRIM x MAXLEN 0 LIMIT 10
XTRIM x MAXLEN -1
XLEN x
TYPE x
XINFO STREAM x
XSETID x 1-0
XSETID x 100-0
XSETID x 100-0 ENTRIESADDED 50 MAXDELETEDID 3-0
XSETID none 1-0
XADD x 100-0 f v
XINFO STREAM x
XINFO STREAM none
XINFO GROUPS none
XADD y MAXLEN 1 1-1 a 1
XADD y MAXLEN = 1 2-2 b 2
XADD y MINID 3 3-3 c 3
XRANGE y - +
GET x
LPUSH x a
XREAD BLOCK 10 STREAMS x $
XREAD BLOCK -1 STREAMS x $
SETBIT b 7 1
SETBIT b 7 1
SETBIT b 7 0
SETBIT b 100 1
GETBIT b 100
GETBIT b 101
GETBIT b 100000
GETBIT none 0
SETBIT b -1 1
SETBIT b 0 2
SETBIT b abc 1
SETBIT b 4294967296 1
GETBIT b -1
STRLEN b
GET b
SET s foobar
BITCOUNT s
BITCOUNT s 0 0
BITCOUNT s 1 1
BITCOUNT s 1 1 BYTE
BITCOUNT s 5 30 BIT
BITCOUNT s -2 -1
BITCOUNT s -1 -2
BITCOUNT s -100 -100
BITCOUNT s 0 -100
BITCOUNT s 100 200
BITCOUNT s 3 1
BITCOUNT s 0
BITCOUNT s 0 1 NOPE
BITCOUNT none
BITCOUNT none 0 1
BITCOUNT none 0
BITFIELD p SET u24 0 16773120
BITPOS p 0
BITPOS p 1
BITPOS p 0 2
BITPOS p 1 2
BITPOS p 1 0 -1 BIT
BITPOS p 0 1 -1
BITPOS p 1 7 15 BIT
BITPOS p 0 5 3
BITPOS p 0 100
BITPOS p 2
BITPOS none 0
BITPOS none 1
SETBIT full 7 0
BITOP NOT full full
BITPOS full 0
BITPOS full 0 0
BITPOS full 0 0 -1
SET k1 abc
SET k2 ab
BITOP AND d k1 k2
GET d
BITOP OR d k1 k2 none
GET d
BITOP XOR d k1 k1
STRLEN d
BITOP NOT d k2
GET d
BITOP NOT d k1 k2
BITOP AND d none
EXISTS d
BITOP NOPE d k1
BITFIELD f SET i8 #0 100 SET u8 #1 200
BITFIELD f GET i8 0 GET u8 8 GET i16 0 GET u4 3
BITFIELD f INCRBY i8 0 100
BITFIELD f OVERFLOW SAT INCRBY i8 0 -200 INCRBY i8 0 -1
BITFIELD f OVERFLOW FAIL INCRBY u8 8 100 INCRBY u8 8 1
BITFIELD f OVERFLOW SAT SET u8 0 -1 GET u8 0
BITFIELD f OVERFLOW WRAP SET u8 0 -1 GET u8 0
BITFIELD f OVERFLOW WRAP SET i8 0 200 GET i8 0
BITFIELD f OVERFLOW FAIL SET u8 0 256
BITFIELD f SET i64 0 -9223372036854775808 INCRBY i64 0 -1
BITFIELD f OVERFLOW SAT SET i64 0 9223372036854775807 INCRBY i64 0 1
BITFIELD f SET u63 1 9223372036854775807 INCRBY u63 1 1
BITFIELD none GET u8 0
EXISTS none
BITFIELD none
BITFIELD f GET u64 0
BITFIELD f GET i65 0
BITFIELD f GET x8 0
BITFIELD f GET u8 -1
BITFIELD f OVERFLOW NOPE
BITFIELD f SET u8 0
BITFIELD_RO f GET u8 0
BITFIELD_RO f SET u8 0 1
HSET hh a 1
SETBIT hh 0 1
BITCOUNT hh
BITOP AND d hh
BITFIELD hh GET u8 0
BITPOS hh 1
SET os 123
OBJECT ENCODING os
SET os -0
OBJECT ENCODING os
SET os hello
OBJECT ENCODING os
SET os aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
OBJECT ENCODING os
OBJECT REFCOUNT os
OBJECT ENCODING none
OBJECT REFCOUNT none
OBJECT IDLETIME os
OBJECT IDLETIME none
OBJECT NOPE os
OBJECT ENCODING
OBJECT
RPUSH ol a b
OBJECT ENCODING ol
HSET oh a 1
OBJECT ENCODING oh
SADD oset a b
OBJECT ENCODING oset
ZADD oz 1 a
OBJECT ENCODING oz
XADD ox 1-1 a 1
OBJECT ENCODING ox
MEMORY USAGE none
MEMORY USAGE
MEMORY NOPE
MEMORY USAGE os SAMPLES
MEMORY USAGE os SAMPLES -1
MEMORY USAGE os NOPE 1
RPUSH sl 3 1 2 10 -5 2.5
SORT sl
SORT sl DESC
SORT sl ALPHA
SORT sl ALPHA DESC
SORT sl LIMIT 1 2
SORT sl LIMIT 1 -1
SORT sl LIMIT 10 2
SORT sl LIMIT -3 2
SORT sl LIMIT 2 0
SORT sl LIMIT 1
SORT sl BY nosort
SORT sl BY nosort DESC
SORT sl BY nosort DESC LIMIT 1 2
SADD ss c a b
SORT ss
SORT ss ALPHA
SORT ss BY nosort STORE ssd
LRANGE ssd 0 -1
ZADD sz 3 3 1 10 2 2
SORT sz
SORT sz BY nosort
SORT sz BY nosort DESC
SORT sz BY nosort LIMIT 1 1
SET w_1 30
SET w_2 20
SET w_3 10
HSET o_1 n one r 3
HSET o_2 n two r 1
HSET o_3 n three r 2
RPUSH ids 1 2 3 4
SORT ids BY w_*
SORT ids BY w_* DESC
SORT ids BY o_*->r
SORT ids BY o_*->n ALPHA
SORT ids BY o_*->n ALPHA DESC
SORT ids BY o_*->r GET o_*->n
SORT ids GET # GET o_*->n GET w_*
SORT ids GET w_*->
SORT ids GET constant
SORT ids BY o_*->n
SORT ids BY none_*
SORT ids BY w_* LIMIT 1 2 GET #
SORT ids BY w_* GET o_*->n STORE out
LRANGE out 0 -1
TYPE out
SORT none STORE out
EXISTS out
SORT none
SORT ids STORE out ALPHA
LRANGE out 0 -1
SORT k
SORT ids BOGUS
SORT ids BY
SORT ids LIMIT a b
SORT_RO ids
SORT_RO ids DESC GET #
SORT_RO ids STORE out
SORT
""".strip().splitlines()


def read(f):
    """A reply, keeping the RESP3 types so that they are compared too."""
    line = f.readline()
    kind, rest = line[:1], line[1:-2]
    if kind == b"$":
        return None if rest == b"-1" else f.read(int(rest) + 2)[:-2]
    if kind == b"*":
        return None if rest == b"-1" else [read(f) for _ in range(int(rest))]
    if kind == b"%":
        return ("%", [(read(f), read(f)) for _ in range(int(rest))])
    if kind in (b"~", b">"):
        return (kind.decode(), [read(f) for _ in range(int(rest))])
    if kind == b"=":
        return ("=", f.read(int(rest) + 2)[:-2])
    if kind == b"_":
        return ("_",)
    return (kind.decode(), rest.decode())


def connect(port):
    f = socket.create_connection(("127.0.0.1", port), timeout=5).makefile("rwb")

    def run(args):
        f.write(b"*%d\r\n" % len(args))
        for a in args:
            f.write(b"$%d\r\n%s\r\n" % (len(a), a))
        f.flush()
        return read(f)

    return run


def without_radix_tree(reply):
    """XINFO STREAM without what tells how Valkey lays out a stream."""
    if isinstance(reply, tuple) and reply[0] == "%":
        return ("%", [p for p in reply[1] if not p[0].startswith(b"radix-tree")])
    if isinstance(reply, list) and b"radix-tree-keys" in reply:
        at = reply.index(b"radix-tree-keys")
        return reply[:at] + reply[at + 4 :]
    return reply


def normalize(name, reply):
    if name == "XINFO":
        reply = without_radix_tree(reply)
    # Fields and members come in no particular order.
    if name in ("SSCAN", "HSCAN") and isinstance(reply, list):
        items = reply[1]
        if name == "HSCAN":
            items = list(zip(items[::2], items[1::2]))
        return [reply[0], sorted(items)]
    if isinstance(reply, tuple) and reply[0] in ("%", "~"):
        return (reply[0], sorted(reply[1], key=repr))
    if name in UNORDERED and isinstance(reply, list):
        if name == "HGETALL":
            return sorted(zip(reply[::2], reply[1::2]))
        return sorted(reply)
    # Error texts differ; the code is what clients act on.
    if isinstance(reply, tuple) and reply[0] == "-":
        return ("-", reply[1].split()[0])
    return reply


def main():
    ours, theirs = connect(int(sys.argv[1])), connect(int(sys.argv[2]))
    cases = [c for c in CASES if not c.startswith("#")]
    for protocol in (b"2", b"3"):
        for run in (ours, theirs):
            run([b"HELLO", protocol])
            run([b"FLUSHALL"])
        differences = 0
        for case in cases:
            args = [a.encode() for a in case.split()]
            name = case.split()[0]
            a, b = ours(args), theirs(args)
            if normalize(name, a) != normalize(name, b):
                differences += 1
                print(f"DIFF RESP{protocol.decode()} {case}\n  mq-kv : {a}\n  valkey: {b}")
        print(f"RESP{protocol.decode()}: {len(cases) - differences}/{len(cases)} replies match")

    for run in (ours, theirs):
        run([b"HELLO", b"2"])

    listed = theirs([b"COMMAND", b"LIST"])
    top = {c.decode().upper() for c in listed if b"|" not in c}
    # Sent bare, these end the connection, or in mq-kv's case mean something else.
    skip = {"QUIT", "SYNC"}
    have = [c for c in top - skip if not str(ours([c.encode()])).count("unknown command")]
    have += ["QUIT"]
    ours([b"FLUSHALL"])
    print(f"commands: {len(have)} of Valkey's {len(top)}")


if __name__ == "__main__":
    main()
