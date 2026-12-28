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
- `FAILOVER` and `REPLICAOF` are refused: the cluster decides who leads. There is no
  `CLUSTER FAILOVER` yet.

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

- **Moving slots.** `--cluster reshard` and `rebalance` do not work, so settle the number of
  servers before filling them.
- **`CLUSTER FAILOVER`**, to hand over to a replica by hand.
- **Replicas moving to another primary** that has been left with none.
- `mq-kv` and Valkey servers cannot be in one cluster.
