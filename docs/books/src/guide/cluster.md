# Cluster

A cluster spreads the keys over several servers, so that together they hold more and do
more than one. As in Valkey, keys fall into 16384 hash slots, and each server serves a
share of them.

```sh
mq-kv --cluster-enabled yes --cluster-config-file a.nodes --aof a.aof 10.0.0.1:6380
mq-kv --cluster-enabled yes --cluster-config-file b.nodes --aof b.aof 10.0.0.2:6380
mq-kv --cluster-enabled yes --cluster-config-file c.nodes --aof c.aof 10.0.0.3:6380
valkey-cli --cluster create 10.0.0.1:6380 10.0.0.2:6380 10.0.0.3:6380
```

With six servers and `--cluster-replicas 1`, each of the three that serve slots gets a
replica that takes over when it fails.

Connect with `valkey-cli -c`, `redis-cli -c` or the cluster client of a library.

## What differs for clients

- A command for another server's slot is answered `MOVED slot host:port`.
- The keys of one command, or one transaction, must be of one slot, or it is refused with
  `CROSSSLOT`. Keys with the same tag, as `{user1}:name` and `{user1}:age`, are.
- Only database 0 is there. `SWAPDB`, and `SORT` with `BY` or `GET` patterns, are refused.
- `KEYS`, `SCAN`, `DBSIZE` and `FLUSHALL` see only the server asked.
- A published message reaches the subscribers of every server. `SPUBLISH` goes to the
  server of the channel's slot.
- Until every slot is served by a server that is there, keys are refused with
  `CLUSTERDOWN`.
- A replica answers `MOVED` too, unless the connection has sent `READONLY` and the command
  only reads. What it reads may be a moment behind.

## Replicas and failover

`CLUSTER REPLICATE node-id` makes an empty server a replica of another, and
`valkey-cli --cluster add-node NEW OLD --cluster-slave` does the same while joining it.

A server silent for longer than `--cluster-node-timeout` (15000 ms) is taken to have
failed once a majority of the servers that serve slots agree. A replica of a failed one
then asks them for their votes and, with a majority, takes over its slots. The old server,
when it comes back, becomes a replica of the new one.

- Voting needs a majority of the serving servers, so use three or more of them. With one or
  two, a failure is not taken over.
- A server cut off from that majority stops taking keys after the timeout, so that two do
  not write to the same slot for longer.
- Replication does not wait for the replica, so the last writes before a failure can be
  lost. `WAIT 1 timeout` after a write tells whether the replica has it.
- Only a replica that has had a whole copy of the data takes over.
- Without `--aof`, a primary that restarts before it is taken to have failed comes back
  empty, and its replica copies that. Keep `--aof` on.
- `FAILOVER` and `REPLICAOF` are refused in a cluster: use `CLUSTER FAILOVER`.

## Failing over by hand

Before a primary is restarted or moved, send `CLUSTER FAILOVER` to one of its replicas.
The primary holds writes back, the replica takes in all that the primary has, and the
others vote it in. No write is lost, and held writes are then answered `MOVED`. The reply
`OK` only says that it has started; `ROLE` on the replica tells when it is done. If it is
not within 5 seconds, it is given up, and the primary takes writes again after 10.

- `CLUSTER FAILOVER FORCE` does not ask the primary, for when it cannot be reached. The
  others still vote. What the replica had not received is lost.
- `CLUSTER FAILOVER TAKEOVER` does not ask for votes either, for when most serving servers
  are gone. Two replicas told this can both claim the slots for a while.

## Spare replicas

A primary left without a working replica is given one from the primary that has the most,
5 seconds later, if that one keeps `--cluster-migration-barrier` (1) of its own. So with one
spare replica anywhere, the cluster stands two failures of the same shard one after the
other. A primary that never had a replica is left as it is.
`--cluster-allow-replica-migration no` keeps replicas where they are.

## Adding and removing servers

A server that joins serves nothing until slots are moved to it:

```sh
valkey-cli --cluster add-node 10.0.0.4:6380 10.0.0.1:6380
valkey-cli --cluster rebalance 10.0.0.1:6380 --cluster-use-empty-masters
```

`--cluster reshard` moves a number of slots from where you say. To remove a server, move its
slots away with `reshard` and then `del-node` it.

Keys stay usable while their slot moves. Those already gone are answered `ASK slot
host:port`, which cluster clients follow, and a command on several keys that are on both
sides is answered `TRYAGAIN`. A server waits while a key is sent, so a very large one holds
up the others on it.

### In one step

`CLUSTER MIGRATESLOTS`, as in Valkey 9, sent to the primary that serves the slots, hands
them to another without `ASK` or `TRYAGAIN` for clients:

```sh
valkey-cli -h 10.0.0.1 -p 6380 cluster migrateslots slotsrange 0 1000 node NODE-ID
valkey-cli -h 10.0.0.1 -p 6380 cluster getslotmigrations
```

The keys are copied a little at a time while commands go on. Writes are then held back for
a moment, the rest is sent, and the other takes the slots; clients are answered `MOVED`
from then on. `OK` only says that it has started.

- If it fails, or `CLUSTER CANCELSLOTMIGRATIONS` is sent first, the slots stay where they
  were and the other drops what it had received.
- Expiry and eviction wait on the receiving server meanwhile. It should have room: if it
  must evict what is arriving, the move fails.
- Keys still arriving there are not listed or counted by `KEYS`, `SCAN`, `DBSIZE` and
  `RANDOMKEY`; its replicas do list them.
- The last writes may be held back for up to 10 seconds, when the other does not answer.

If a move made with `valkey-cli` is cut short, by a server failing for instance,
`valkey-cli --cluster check` shows the open slot and `--cluster fix` closes it, once every
server that serves slots is back.

## Running it

- The cluster file holds the server's id, its slots and what it knows of the others. Keep
  it with the data; a server that loses it comes back as a new one.
- Each server tells the others what it knows twice a second, or more often with a short
  node timeout, on the port clients use. Open
  that port between them. There is no separate bus port.
- With a password, give the same to all as `--requirepass` and `--primaryauth`, and TLS as
  for [replication](replication.md). Without one, [protected
  mode](security.md#protected-mode) keeps servers of different machines apart.
- Behind an address that the others cannot reach, set `--cluster-announce-ip`.
- Managing it takes a user with `@admin`; `CLUSTER SLOTS` and its like do not.

## Not yet

- `mq-kv` and Valkey servers cannot be in one cluster.
