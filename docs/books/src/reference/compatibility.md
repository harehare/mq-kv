# Valkey Compatibility

`mq-kv` answers 162 of Valkey's 274 command names. `scripts/compat.py` sends the same
requests to both servers and compares the replies:

```sh
python3 scripts/compat.py 6380 6379    # mq-kv's port, then Valkey's
```

All 483 cases, run with both RESP2 and RESP3, match Valkey 9.2.2. They compare error codes rather than error texts, and
ignore the order of unordered replies.

Keys are stored in one table per hash slot, numbered as in Valkey Cluster, but
clustering itself is not implemented.
