# Persistence and Backups

## Append-only file

With `--aof PATH`, every change is appended to the file and replayed on start.
`--appendfsync` chooses when it reaches the disk: `always`, `everysec` or `no`.

The file is rewritten as it grows, or on `BGREWRITEAOF`. A write cut short by a crash is
dropped on load, as is an unfinished transaction. A file damaged anywhere else is refused, with
the byte where it goes wrong: a server never starts with part of the data and throws away the
rest. To start with what comes before that byte, keep a copy of the file and cut it off there
(`truncate -s BYTE file`).

## Backups

Set `--backup-dir`, then run `BGSAVE` or use `--backup-every`. Clients are
served meanwhile, though more slowly, and the backup holds the data as of when the last key
was taken. `SAVE` makes everyone wait. A backup is a
point-in-time AOF. To restore, start with `--aof` pointing at a copy of it.

`BGSAVE CANCEL` stops one that is being written. What a killed server left unfinished, a
`.tmp` file, is removed by the next backup.
