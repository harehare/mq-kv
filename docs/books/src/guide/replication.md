# Replication

```sh
mq-kv --replicaof 10.0.0.1 6380 127.0.0.1:6381
```

To fail over by hand, run `REPLICAOF NO ONE` on a replica and `REPLICAOF host port` on the
others. A [group](#automatic-failover) does it by itself.

- Replication is asynchronous, so a failover can lose the latest writes. `WAIT` narrows
  that window; see below.
- Outside a group, nothing promotes a replica by itself.
- A replica serves reads and cannot have replicas of its own.
- While it takes a new copy it holds both, needing twice the memory.
- Between `mq-kv` servers the protocol is its own. `mq-kv` can
  [follow a Valkey or Redis primary](persistence.md#without-stopping-writes) to move over, but
  neither can be a replica of `mq-kv`.

## Stopping a primary

`SHUTDOWN`, `SIGTERM` and `SIGINT` do not leave replicas behind. Where one lacks writes, the
primary holds new ones back, and stops once all that follow it have them, or after
`shutdown-timeout` seconds (10). Reads go on meanwhile. So no answered write is lost when a
replica takes over after a planned restart.

`SHUTDOWN NOW` does not wait, and `SHUTDOWN ABORT` calls the stop off. A second signal ends
the process at once. Replicas still being sent their first copy are not waited for.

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
    keeps its offset in the AOF under `--appendfsync always`, and beside it, in
    `<aof>.position`; without either it reports 0. A power cut with `--appendfsync` other
    than `always` can leave that offset ahead of the data.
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

## Automatic failover

Start every server with the same list, and without `--replicaof`:

```sh
mq-kv --aof a.aof --group 10.0.0.1:6380,10.0.0.2:6380,10.0.0.3:6380 10.0.0.1:6380
```

The servers choose a primary among themselves, after Raft, and replace one that is lost.
All that is said of `--group-size` above holds too; the size is that of the list.

- A server is known by its place in the list. If it listens on another address, such as
  `0.0.0.0:6380`, say which it is with `--group-me 10.0.0.1:6380`.
- A replica that hears nothing for 1.5 to 3 seconds asks for votes. It wins with those of
  a majority, which go only to a server whose data is as new as the voter's.
- `--aof` is needed: a vote and how far the data goes must outlast a restart. With
  `--appendfsync` other than `always`, a power cut can still lose answered writes if it
  hits enough servers.
- Give a password for the others with `--primaryauth`, and TLS with `--repl-tls-ca`. The
  user needs `SYNC`, `VOTE` and `LEADER`.
- Clients must find the primary; see [below](#finding-the-primary).
- The list cannot change while servers run, and `REPLICAOF` is refused.
- `SAVE` stalls the primary for as long as it takes to write out all data. Beyond a second,
  the others may replace it; use `BGSAVE`.

### Changing the primary on purpose

Before restarting or updating the primary, have another server take its place:

```
FAILOVER TO 10.0.0.2 6380 TIMEOUT 5000     # or just FAILOVER, for any replica
```

The primary holds writes back until that replica and a majority have everything, stops being
the primary, and has the replica stand for election at once, which takes well under a second
rather than the seconds after a crash. No answered write is lost.

- Writes held back are refused with `READONLY` and did not run. Other clients are
  disconnected, and find the new primary as after any change.
- If the replica is not ready within `TIMEOUT`, all stays as it was. Without `TIMEOUT` writes
  wait for as long as it takes; `FAILOVER ABORT` ends that.
- If the replica is lost just as it is to take over, the others elect one as after a crash.
- `FORCE` is refused. All servers must be of a version that knows this; with an older one
  among them, the election may take as long as after a crash.

## Finding the primary

`ROLE` replies as in Valkey: `master`, or `slave` with the host and port of the primary. A
replica also names the primary when it refuses a write:

```
READONLY You can't write against a read only replica. The primary is 10.0.0.2:6380.
```

A primary of a group that is replaced closes its clients' connections, so that those that
only read do not stay with what is now a replica. A client should then ask the servers for
their `ROLE` again. One that says `master` but answers `NOQUORUM` is cut off: try another.

What to do with the command that failed depends on how it did:

| Outcome | The command | Send it again |
| --- | --- | --- |
| `READONLY`, `NOQUORUM`, `NOREPLICAS` | did not run | always |
| Connection lost or timed out | may have run | only if running twice does no harm |

Client libraries may send a command again by themselves after losing the connection. With
`redis-py`, pass `retry=Retry(NoBackoff(), 0)` to decide for yourself.
`scripts/switch.py` has a small client that does all this.

## Catching up

A replica that was away for a moment is sent only what it missed. Every server keeps the
last 32 MB of the stream for this (`--repl-backlog-size`), so it also works with a newly
promoted primary, and after a restart of the replica if it has an AOF.

All data is copied instead when

- the replica missed more than is kept, or has no data yet;
- it was a primary, and wrote something that its successor never got;
- it stopped between writing its AOF and noting how far that goes (`<aof>.position`).

The copy is made a little at a time, while the primary goes on serving clients. Keys that
share a hash slot, as with `{tag}`, are sent in one go. The replica itself stalls for a
moment at the end, when it takes on the copy. `sync_full` and `sync_partial_ok` in
`INFO stats` count both kinds.

## Terms

Each promotion starts a new term (`master_repl_term`), which replicas take on with their
copy. A primary asked to `SYNC` by a node with data of a later term has been replaced: it
lets its replicas go and refuses writes (`master_replaced:1`) until `REPLICAOF` says what
it should be.

Without a group, this does not by itself stop two primaries: the old one only learns of
the new term when such a node reaches it. Two replicas promoted without knowing of each
other get the same term. Terms are kept in `<aof>.position` and `<aof>.vote`, so a server
without an AOF forgets its term when it restarts.
