# Replication

```sh
mq-kv --replicaof 10.0.0.1 6380 127.0.0.1:6381
```

To fail over, run `REPLICAOF NO ONE` on a replica and `REPLICAOF host port` on the others.

- Replication is asynchronous, so a failover can lose the latest writes.
- Nothing promotes a replica by itself.
- A replica serves reads and cannot have replicas of its own.
- While it takes a new copy it holds both, needing twice the memory.
- The protocol is `mq-kv`'s own: it cannot replicate with Valkey or Redis.
