# Persistence and Backups

## Append-only file

With `--aof PATH`, every change is appended to the file and replayed on start.
`--appendfsync` chooses when it reaches the disk: `always`, `everysec` or `no`.

The file is rewritten as it grows, or on `BGREWRITEAOF`. A write cut short by a crash is
dropped on load, as is an unfinished transaction and a tail of zeros, which a power cut can
leave where the length of the file reached the disk and what was written did not. A file
damaged anywhere else is refused, with the byte where it goes wrong: a server never starts
with part of the data and throws away the rest. See [below](#a-damaged-file) for what to do then.

On a server with replicas, or in a group, `always` also writes into the file how far the data
goes, so that the one wait for the disk makes both last. A version of mq-kv from before this
cannot read such a file.

Checksums are written between the commands, every 4 KB and a second after the last change, so
that a value that was damaged is noticed on start too. What was written in the last second before
a crash has none yet. Files without checksums are read as before, and get them with the first
change or rewrite; versions of mq-kv from before cannot read a file that has them.

### A damaged file

`mq-kv --check-aof FILE` looks over a log or a backup without starting a server or changing
anything. It tells what is wrong, and ends with status 1 if a server would not start with it. If
there is a replica or a backup, prefer that; else the file can be mended, with the server stopped:

| Option | What is lost |
|---|---|
| `--check-aof FILE --fix cut` | Everything from the damage on, or from the last checksum that holds if another one follows the damage |
| `--check-aof FILE --fix keep` | Nothing, but the damaged value stays wrong. Only if every command can still be read |

The original stays beside it as `FILE.damaged`, which is never overwritten. The check loads the
data as a start would, so it takes as much memory.

## When the file cannot be written

On a full disk, the server goes on answering reads, and refuses writes with `-MISCONF`. It
tries the file again every second, and takes writes again once it can. `INFO persistence`
says `aof_last_write_status:err` meanwhile. The write that met the failure was answered
`OK` and is kept in memory until it can be written: it is lost if the server ends first.

`DEL` is a write and is refused too. Free space on the disk, or run `BGREWRITEAOF`, which
needs room for the new, smaller file.

The server stops instead under `appendfsync always`, in a `--group`, where another member
takes over, and as a replica, which cannot refuse what its primary sends. It also stops when
the disk fails to sync, since what reached it is then unknown.

## Moving from Valkey or Redis

Save a dump there (`SAVE`, then take `dump.rdb`), and start an empty server with it, once:

```sh
mq-kv --aof data.aof --import-rdb dump.rdb
```

Strings, lists, sets, sorted sets, hashes, path hashes, streams with their groups, expiry
times and the databases come over, and are written to the AOF before the server listens.
Keys whose time has passed are left out. The next start takes `--aof` alone: with data
there already, `--import-rdb` is refused.

Dumps of Valkey up to 9.2 are read, and of Redis the types it shares with Valkey. Lua
functions, module data, the types particular to Redis, and the forms written before Redis
7.0 stop the load with an error, so that nothing is left out unnoticed; load an old dump
into Valkey and save it again. Writes made on the other server after the dump do not come
over. The whole file is held in memory while it loads, and `--maxmemory` is not applied
until the server runs.

### Single keys

`RESTORE` takes a `DUMP` payload of Valkey as well as one of `mq-kv`, so `MIGRATE` on a
Valkey server can send keys here. It does not go the other way: `DUMP` of `mq-kv` has a
form of its own.

### Without stopping writes

Follow the other server as its replica, and take over once it is caught up:

```sh
mq-kv --aof data.aof --primaryauth PASSWORD --replicaof HOST PORT
```

1. Wait for `master_link_status:up` in `INFO replication` here.
2. Stop the clients writing to the old server, and run `WAIT 1 10000` there: it answers `1`
   once this server has all of it.
3. Run `REPLICAOF NO ONE` here, and point the clients at this server.

It takes a full copy, and again after every lost connection. `mq-kv` stops following, and
says why in its log, at anything it cannot apply: `FUNCTION` and module commands among
them. `master_link_status` then stays `down`: check it before step 3. The
same data and forms come over as with a dump.

## Moving back to Valkey

`--export-rdb` writes what a log or backup holds as a dump that Valkey 9 loads, and exits. No
server is started and the log is not changed.

```sh
mq-kv --aof data.aof --export-rdb dump.rdb
valkey-server --dir . --dbfilename dump.rdb
```

Strings, hashes with their field expiries, path hashes, lists, sets, sorted sets and streams with
their groups are written. Markdown documents and agent memory are left out, and counted in what it
prints. The idempotent IDs of a stream are not in a dump either. Redis does not read these files.

## Backups

Set `--backup-dir`, then run `BGSAVE` or use `--backup-every`. Clients are
served meanwhile, though more slowly, and the backup holds the data as of when the last key
was taken. `SAVE` makes everyone wait. A backup is a
point-in-time AOF, with checksums. To restore, start with `--aof` pointing at a copy of it.

`BGSAVE CANCEL` stops one that is being written. What a killed server left unfinished, a
`.tmp` file, is removed by the next backup.
