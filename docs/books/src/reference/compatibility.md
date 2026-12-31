# Valkey Compatibility

`mq-kv` answers 257 of Valkey's 274 command names. Missing are Lua scripts and functions
(`EVAL`, `FCALL`, `FUNCTION`, `SCRIPT` and their variants), commands for debugging and
internal use, `LOLWUT` and `CLUSTERSCAN`. `scripts/compat.py` sends the same
requests to both servers and compares the replies:

```sh
python3 scripts/compat.py 6380 6379    # mq-kv's port, then Valkey's
```

The cases in the script, run with both RESP2 and RESP3, matched Valkey 9.2.2 when last
compared, but for `MODULE LIST`: there are no modules here. They compare error codes rather
than error texts, and ignore the order of unordered replies.

Data can be [moved over from Valkey or Redis](../guide/persistence.md#moving-from-valkey-or-redis)
by a dump, key by key, or by following the old server.

Unlike Valkey, a reply that gathers more than 256 MiB of strings is refused with
`ERR reply is too large`, so that a short request naming one large value many
times cannot take all the memory. This covers `MGET`, `HMGET`, the random picks,
`SORT ... GET`, `XREAD` and `EXEC`. `EXEC` still runs every command; replies over
1 KiB past the limit are replaced by the error. A transaction holds at most 1 GiB
of commands.

`proto-max-bulk-len` is 512 MB by default, as in Valkey, and goes from 1 MB to 1 GB.
A client may buffer twice as much in a command, and no less than 128 MB.

A [cluster](../guide/cluster.md) redirects clients as Valkey does. It has replicas,
automatic and manual failover, and moving of slots by key or in one step.

## Client libraries

`redis-py` 8.2.1, `ioredis` 6.2.0 and `redis-rs` 1.8.6 were tried with RESP2 and RESP3: strings, hashes, pipelines, transactions, Pub/Sub, streams with groups and cluster routing worked, each as far as that library was asked. What did not is whatever runs a Lua script, such as `Lock` of `redis-py`, `defineCommand` of `ioredis` and `Script` of `redis-rs`.

A lock needs no script:

```text
SET lock:job <token> NX PX 30000         # take it
SET lock:job <token> IFEQ <token> PX 30000   # keep it longer, if it is still ours
DELIFEQ lock:job <token>                 # let it go, if it is still ours
```

`<token>` is a value made for each time the lock is taken.
