# Security

Set a password with `--requirepass` or `MQKV_PASSWORD`. The server warns when it listens
beyond loopback without one.

## ACL

```
ACL SETUSER bot on >pw ~bot:* &events:* +@read
```

Categories are `@read`, `@write`, `@admin`, `@pubsub`, `@connection`, `@dangerous` and
`@all`. `~pattern` grants keys and `&pattern` grants channels; new users have neither.
There are no `%R~` key patterns.

Use `--aclfile PATH` with `ACL SAVE` and `ACL LOAD` to keep users across restarts.

## TLS

With `--tls-cert` and `--tls-key` the port serves TLS only. `--tls-ca-cert` also requires
client certificates.
