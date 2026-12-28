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

Connect with `valkey-cli -c`, `redis-cli -c` or the cluster client of a library.

## What differs for clients

- A command for another server's slot is answered `MOVED slot host:port`.
- The keys of one command, or one transaction, must be of one slot, or it is refused with
  `CROSSSLOT`. Keys with the same tag, as `{user1}:name` and `{user1}:age`, are.
- Only database 0 is there. `SWAPDB`, and `SORT` with `BY` or `GET` patterns, are refused.
- `KEYS`, `SCAN`, `DBSIZE` and `FLUSHALL` see only the server asked.
- A published message reaches the subscribers of every server. `SPUBLISH` goes to the
  server of the channel's slot.
- Until every slot is served, keys are refused with `CLUSTERDOWN`.

## Running it

- The cluster file holds the server's id, its slots and what it knows of the others. Keep
  it with the data; a server that loses it comes back as a new one.
- Each server tells the others what it knows twice a second, on the port clients use. Open
  that port between them. There is no separate bus port.
- With a password, give the same to all as `--requirepass` and `--primaryauth`, and TLS as
  for [replication](replication.md). Without one, [protected
  mode](security.md#protected-mode) keeps servers of different machines apart.
- Behind an address that the others cannot reach, set `--cluster-announce-ip`.
- Managing it takes a user with `@admin`; `CLUSTER SLOTS` and its like do not.

## Not yet

- **Replicas and failover.** Each slot has one server: while it is down, its keys cannot be
  reached, and `--aof` is all that protects its data.
- **Moving slots.** `--cluster reshard` and `rebalance` do not work, so settle the number of
  servers before filling them.
- **Noticing a lost server.** `cluster_state` stays `ok`; `CLUSTER NODES` shows it
  `disconnected`.
- `mq-kv` and Valkey servers cannot be in one cluster.
