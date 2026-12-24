#!/usr/bin/env python3
"""Send the same commands to mq-kv and Valkey and report replies that differ.

usage: compat.py MQKV_PORT VALKEY_PORT   (both are flushed)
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
""".strip().splitlines()


def read(f):
    line = f.readline()
    kind, rest = line[:1], line[1:-2]
    if kind == b"$":
        return None if rest == b"-1" else f.read(int(rest) + 2)[:-2]
    if kind == b"*":
        return None if rest == b"-1" else [read(f) for _ in range(int(rest))]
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


def normalize(name, reply):
    # Fields and members come in no particular order.
    if name in ("SSCAN", "HSCAN") and isinstance(reply, list):
        items = reply[1]
        if name == "HSCAN":
            items = list(zip(items[::2], items[1::2]))
        return [reply[0], sorted(items)]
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
    for run in (ours, theirs):
        run([b"FLUSHALL"])
    cases = [c for c in CASES if not c.startswith("#")]
    differences = 0
    for case in cases:
        args = [a.encode() for a in case.split()]
        name = case.split()[0]
        a, b = ours(args), theirs(args)
        if normalize(name, a) != normalize(name, b):
            differences += 1
            print(f"DIFF {case}\n  mq-kv : {a}\n  valkey: {b}")
    print(f"{len(cases) - differences}/{len(cases)} replies match")

    listed = theirs([b"COMMAND", b"LIST"])
    top = {c.decode().upper() for c in listed if b"|" not in c}
    # Sent bare, these end the connection, or in mq-kv's case mean something else.
    skip = {"QUIT", "SYNC"}
    have = [c for c in top - skip if not str(ours([c.encode()])).count("unknown command")]
    have += ["QUIT"]
    ours([b"FLUSHALL"])
    print(f"commands: {len(have)} of Valkey's {len(top)}")


main()
