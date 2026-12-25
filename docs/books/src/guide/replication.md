# Replication

```sh
mq-kv --replicaof 10.0.0.1 6380 127.0.0.1:6381
```

To fail over, run `REPLICAOF NO ONE` on a replica and `REPLICAOF host port` on the others.

- Replication is asynchronous, so a failover can lose the latest writes. `WAIT` narrows
  that window; see below.
- Nothing promotes a replica by itself.
- A replica serves reads and cannot have replicas of its own.
- While it takes a new copy it holds both, needing twice the memory.
- The protocol is `mq-kv`'s own: it cannot replicate with Valkey or Redis.

## Waiting for writes

A write is answered before any replica has it. To know that it has arrived, run one of
these after it, on the same connection:

```
SET order:1 paid
WAIT 1 100        # until 1 replica has it, for at most 100 ms
WAITAOF 1 1 2000  # until it is on disk here and on 1 replica
```

`WAIT` replies with the number of replicas that have the connection's writes, and `WAITAOF`
with `[local, replicas]`. A timeout is not an error, and nothing is undone: check the reply.
A timeout of 0 waits for ever. Other connections are served meanwhile.

`WAITAOF` counts what is fsynced, so it takes up to about a second with `--appendfsync
everysec`, and never succeeds with `no`. Neither command makes replication synchronous: other
clients can read a write before it has reached anywhere, and a failover can pick a replica
that did not have it.

## Requiring replicas

With `--min-replicas-to-write 1`, a primary refuses writes (`NOREPLICAS`) unless a replica
has reported within `--min-replicas-max-lag` seconds. A primary cut off from its replicas
then stops taking writes that a failover would lose. It does not promise that any one
write has arrived.

## Synchronous replication

With `--sync-replicas 1`, a reply that would tell of a write is not sent until a replica has
applied it: not the writer's `OK`, and not another client's read of the same key. Commands
keep running meanwhile and replies keep their order. These are `mq-kv`'s own options.

- A reply held for `--sync-timeout` milliseconds closes the connection. The write was made
  and may or may not survive.
- With fewer replicas than asked for, writes are refused with `NOREPLICAS`.
- To fail over, promote the replica with the highest `master_repl_term` in
  `INFO replication`, and among those the highest `slave_repl_offset`. It has every write
  that was answered, provided that:
  - you compare enough replicas to include one that has them: with R replicas and
    `--sync-replicas N`, at least R - N + 1;
  - a replica restarted since the primary was lost is counted only if it has an AOF. It
    keeps its offset beside it, in `<aof>.offset`; without one it reports 0. A power cut
    with `--appendfsync` other than `always` can leave that offset ahead of the data.
- Replicas apply a write before the primary knows, so reading from them can see it early.
- Pub/Sub messages and keyspace notifications are not held, nor is the nil a blocked
  command gets on timing out.
- A replica has a write once it is in its memory. Run replicas with
  `--appendfsync always` if it must be on their disks too.
- A primary that others have replaced still answers reads with its old data, unless it is
  in a group; see below.

## Groups

`--group-size 3` on every server says how many there are, the primary included. Then:

- a write is answered once a majority has it, as with `--sync-replicas 1` (2 for a group
  of 5);
- a primary serves data only while it is in touch with a majority. Otherwise reads, writes
  and `EXEC` get `NOQUORUM`, and `master_quorum` in `INFO replication` is 0.

A primary cut off from the others thus stops within about a second, instead of answering
with old data. In touch means that a replica has applied a `PING` sent in the last second.
Promotion is still by hand: wait more than a second after the old primary was last
reachable, or it may still answer reads with old data for the rest of that second.
Replicas go on serving reads, which may be old.

## Terms

Each promotion starts a new term (`master_repl_term`), which replicas take on with their
copy. A primary asked to `SYNC` by a node with data of a later term has been replaced: it
lets its replicas go and refuses writes (`master_replaced:1`) until `REPLICAOF` says what
it should be.

This is not automatic failover, and it does not by itself stop two primaries: the old one
only learns of the new term when such a node reaches it. Two replicas promoted without
knowing of each other get the same term. Terms are kept in `<aof>.term`, so a server
without an AOF forgets its term when it restarts.
