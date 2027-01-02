# Options

`mq-kv [FILE] [options] [ADDR]`, where `ADDR` defaults to `127.0.0.1:6380`. An option's
value follows it, as in `--port 7000` or `--port=7000`. `mq-kv --help` lists the options,
and `--version` tells the version.

With port 0, as in `--port 0` or `127.0.0.1:0`, the system picks a free port, and
`mq-kv listening on 127.0.0.1:PORT` on standard error tells which. (Valkey takes `port 0`
to mean no TCP at all.)

| Option | Meaning | Default |
| --- | --- | --- |
| `--bind HOSTS` | One or several hosts, with spaces between; one after `-` may be missing | |
| `--dir DIR` | Where to work, as other paths are from here | where started |
| `--aof PATH` | Append-only file | off |
| `--appendonly yes\|no` | As in `valkey.conf`: `yes` logs to `--aof`, or else to `--appendfilename`; `no` logs nowhere | |
| `--appendfilename NAME` | The log of `--appendonly yes` | `appendonly.aof` |
| `--appenddirname NAME` | Where Valkey kept its log: with one there, `--appendonly yes` does not start a new one | `appendonlydir` |
| `--appendfsync always\|everysec\|no` | When writes reach the disk | `everysec` |
| `--aof-rewrite-min-size BYTES[kb\|mb\|gb]` | No automatic rewrite below this | 64 MiB |
| `--aof-rewrite-percentage N` | Growth that triggers a rewrite; 0 disables | 100 |
| `--check-aof FILE [--fix cut\|keep]` | Looks over a log or backup, instead of starting | |
| `--backup-dir DIR` | Where backups go | off |
| `--backup-every SECONDS` | Automatic backups | off |
| `--backup-keep N` | Backups kept | 7 |
| `--maxmemory BYTES[kb\|mb\|gb]` | Memory limit | none |
| `--maxmemory-policy NAME` | What to evict at the limit | `noeviction` |
| `--maxmemory-samples N` | Keys looked at for each one evicted, up to 64 | 5 |
| `--activedefrag yes\|no` | Pack data together when much memory lies free between it | `no` |
| `--unixsocket PATH` | [Listen on a socket file too](#socket-file) | off |
| `--unixsocketperm MODE` | The mode of that file, in octal; 0 leaves it to the umask | 0 |
| `--maxclients N` | Connections at once | 10000 |
| `--repl-timeout SECONDS` | A replica that says nothing for this long is dropped; 2 or more | 60 |
| `--maxmemory-clients SIZE\|N%` | What the buffers and queued transactions of all clients may take together, or that share of `--maxmemory`; the largest are closed past it, but for replicas and after `CLIENT NO-EVICT ON`. | 0, no limit |
| `--shutdown-timeout SECONDS` | [How long a stop waits](../guide/replication.md#stopping-a-primary) for replicas that lack writes; 0 does not wait | 10 |
| `--io-threads N` | Threads that read, parse, write and do TLS, up to 64, the one that runs the commands among them. For many clients on a machine with cores to spare; measure, as it can also be slower | 1 |
| `--timeout SECONDS` | Close idle connections | off |
| `--tcp-keepalive SECONDS` | Ask a quiet connection whether its other end is still there, and close it if not; 0 never asks | 300 |
| `--slowlog-log-slower-than MICROS` | Slow log threshold; -1 disables | 10000 |
| `--min-replicas-to-write N` | Refuse writes with fewer replicas answering | 0 |
| `--min-replicas-max-lag SECONDS` | Silence after which a replica does not count | 10 |
| `--repl-backlog-size BYTES` | Stream kept for replicas that were away | 32 MB |
| `--sync-replicas N` | Replicas that must have a write before it is answered | 0 |
| `--sync-timeout MILLIS` | Longest a reply is held; 0 is for ever | 5000 |
| `--notify-keyspace-events FLAGS` | Keyspace events to publish, such as `KEA` | none |
| `--slowlog-max-len N` | Slow commands kept | 128 |
| `--requirepass PASSWORD` | Password of the default user | none |
| `--aclfile PATH` | Users and rules | none |
| `--tls-cert FILE`, `--tls-key FILE` | Serve TLS only | off |
| `--tls-ca-cert FILE` | Require client certificates | off |
| `--replicaof HOST PORT` | Copy a primary, of `mq-kv`, Valkey or Redis | |
| `--primaryuser NAME`, `--primaryauth PASSWORD` | Log in to the primary. Also `--masteruser` and `--masterauth` | |
| `--repl-tls-ca FILE` | Verify the primary over TLS | |
| `--group HOST:PORT,...` | [Servers that choose their primary](../guide/replication.md#automatic-failover) | off |
| `--group-me HOST:PORT` | Which of the group this server is | `ADDR` |
| `--group-size N` | Servers there are, for a majority without `--group` | off |
| `--protected-mode yes\|no` | Without a password, refuse other machines | `yes` |
| `--cluster-enabled yes\|no` | [Be one server of a cluster](../guide/cluster.md) | `no` |
| `--cluster-config-file PATH` | What the server keeps of the cluster | `nodes.conf` |
| `--cluster-announce-ip IP` | Where clients and the others reach it | `ADDR` |
| `--cluster-node-timeout MILLIS` | A server silent for this long has failed | `15000` |
| `--cluster-allow-replica-migration yes\|no` | Let a replica move to a primary that has lost all of its own | `yes` |
| `--cluster-migration-barrier N` | How many replicas a primary keeps when others move from it | 1 |
| `--import-rdb FILE` | [Fill an empty server from a dump](../guide/persistence.md#moving-from-valkey-or-redis) | |

`MQKV_PASSWORD` and `MQKV_PRIMARY_PASSWORD` set the passwords without showing them in `ps`.

## Configuration file

`mq-kv mq-kv.conf` reads settings from a file written as `valkey.conf` is: a name and its
value on each line, `#` for comments, and quotes around a value with spaces.

```
bind 127.0.0.1
port 6380
aof "data.aof"
appendfsync everysec
maxmemory 1gb
maxmemory-policy allkeys-lru
requirepass "a long password"
```

The names are the options above without their dashes, and those of `CONFIG SET`. Options
on the command line win over the file, and the file over `MQKV_PASSWORD`. A line that
cannot be applied stops the start.

`CONFIG REWRITE` writes the settings that changed since the start, `REPLICAOF` included.
Other lines and comments stay as they are, so a password given in the environment is not
copied into the file. ACL users are kept by `ACL SAVE`, not here.

### A file of Valkey's

A `valkey.conf` may be given as it is. Settings `mq-kv` has no setting for are treated by
name:

- What tunes something `mq-kv` has not got, such as `hz` or `hash-max-listpack-entries`, is
  ignored, and named in a warning at the start.
- What turns off something `mq-kv` has not got, such as `tls-port 0` or `unixsocket ""`,
  is taken. With it turned on the server does not start.
- A primary pings every second, so `repl-ping-replica-period` is ignored. `repl-timeout`
  is for the primary alone: a replica gives up after 10 seconds of silence from `mq-kv`, 60
  from Valkey or Redis.
- What would change what the server does is taken only with the value that means what
  `mq-kv` does: `daemonize no`, `databases 16`, `logfile ""`, `save ""`,
  `replica-read-only yes`, `replica-serve-stale-data yes`, `replica-priority 100` and
  `aof-load-truncated yes`, among others. With another value the server does not start.
- Any other name is refused, so that a misspelled one is not passed over.

The log is one file, not Valkey's `appendonlydir`. Where that directory holds a log,
`appendonly yes` does not start an empty one beside it: follow the Valkey server with
`--replicaof`, or load its dump with `--import-rdb`.

`CONFIG SET appendonly yes` turns the log on while running. The data is written to the file
between the commands, as for `BGREWRITEAOF`, and the log is there once
`INFO persistence` says `aof_rewrite_in_progress:0`; until then `WAITAOF` counts nothing as
on disk, and `SHUTDOWN` waits for it. A file already there is left alone until the new one
takes its place, and is then kept as `NAME.before-TIME`. It is refused in a transaction, on
a replica and in a group.

`CONFIG SET appendonly no` stops logging. The file keeps what was written until then, a
rewrite that is going on is dropped, and a `WAITAOF` waiting for the disk gets an error. A
log that is still being started is given up, leaving what was at its path.

`mq-kv` saves no snapshots, which `valkey-server` does unless told `save ""`. A file that
neither turns on the log or backups nor says `save ""` starts with a warning that a restart
loses all data.

## Socket file

Clients on the same machine can go through a file in place of the network, which costs less:

```sh
mq-kv --unixsocket /run/mq-kv/mq-kv.sock --unixsocketperm 770
mq-kv cli -s /run/mq-kv/mq-kv.sock     # or redis-cli -s, valkey-cli -s
```

It is served without TLS, also on a server with TLS, and protected mode lets it through. Passwords
and ACL rules hold as over the network. Who may connect is decided by the mode of the file and of
its directory. A socket that nothing answers on, as a killed server leaves, is replaced at the
start; any other file there stops the start. Not on Windows.
