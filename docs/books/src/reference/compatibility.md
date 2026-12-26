# Valkey Compatibility

`mq-kv` answers 236 of Valkey's 274 command names. `scripts/compat.py` sends the same
requests to both servers and compares the replies:

```sh
python3 scripts/compat.py 6380 6379    # mq-kv's port, then Valkey's
```

The cases in the script, run with both RESP2 and RESP3, matched Valkey 9.2.2 when last
compared. `DUMP` and `COMMAND` are not among them yet. They compare error codes rather than error texts, and
ignore the order of unordered replies.

Keys are stored in one table per hash slot, numbered as in Valkey Cluster, but
clustering itself is not implemented.
