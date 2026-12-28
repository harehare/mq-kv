# Security

Set a password with `--requirepass` or `MQKV_PASSWORD`.

## Protected mode

Without a password, only this machine may connect: a connection from another address is
told `-DENIED` and closed, as Valkey does. That includes replicas and group members on other
machines, and everything that reaches a container through a published port. Set a password,
or, where the network itself keeps others out, start with `--protected-mode no`.

## ACL

```
ACL SETUSER bot on >pw ~bot:* &events:* +@read
```

Categories are `@read`, `@write`, `@admin`, `@pubsub`, `@connection`, `@dangerous` and
`@all`. `~pattern` grants keys and `&pattern` grants channels; new users have neither.
`%R~pattern` only lets keys be read and `%W~pattern` only be changed; a command that does
both, such as `GETDEL` or `INCR`, needs both.

As in Valkey, `WATCH` is in `@transaction`, not in `@read`, and `INFO` is in `@dangerous`,
not in `@admin`.

Rules in parentheses are a set of their own next to the others:

```
ACL SETUSER bot +@read ~bot:* (+set ~log:*)
```

A role is a set of rules for several users. Changing it changes what all of them may do,
at once:

```
ACL SETROLE reader +@read ~shared:*
ACL SETUSER bot role=reader
```

`role=a,b` replaces the roles a user had and `resetroles` takes them away. A command runs if
the user's own rules, one set in parentheses or one of the roles allow all of it: the commands of one do not go with
the keys of another. So a role can only add to what a user may do.

Use `--aclfile PATH` with `ACL SAVE` and `ACL LOAD` to keep users and roles across restarts. A
password set with `--requirepass` or `CONFIG SET requirepass` wins over what the file says
for `default`.

`ACL SETUSER`, `ACL SETROLE` and `ACL LOAD` close connections that are subscribed, monitoring or
replicating and whose user may no longer do so.

## TLS

With `--tls-cert` and `--tls-key` the port serves TLS only. `--tls-ca-cert` also requires
client certificates.

## Browsers

A web page can make a browser send a request to a port on its own machine. A connection
that sends `POST` or `Host:` is closed, so that what follows is not run as commands.
