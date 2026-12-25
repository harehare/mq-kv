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
