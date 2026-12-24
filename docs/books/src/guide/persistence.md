# Persistence and Backups

## Append-only file

With `--aof PATH`, every change is appended to the file and replayed on start.
`--appendfsync` chooses when it reaches the disk: `always`, `everysec` or `no`.

The file is rewritten as it grows, or on `BGREWRITEAOF`. A write cut short by a crash is
dropped on load, as is an unfinished transaction.

## Backups

Set `--backup-dir`, then run `BGSAVE` or use `--backup-every`. A backup is a
point-in-time AOF. To restore, start with `--aof` pointing at a copy of it.
