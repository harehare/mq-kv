# Terminal UI

`mq-kv tui` opens a full-screen view of a running server: its keys on the left, what the selected one holds on the right, and a line to run commands below.

```bash
mq-kv tui                        # 127.0.0.1:6380
mq-kv tui 10.0.0.5:6380          # another server
mq-kv tui --user admin --pass secret
MQKV_PASSWORD=secret mq-kv tui   # the password is not in the list of processes
```

## Without a running server

```bash
mq-kv tui --local                  # an empty server, gone on quitting
mq-kv tui --local --aof data.aof   # the data is kept in this log
```

`--local` starts a server inside the same process and stops it on quitting. It listens on a free port of `127.0.0.1` under a password made for that run, so no other program is meant to use it: start `mq-kv` itself for that. A log that a running server has open is refused.

## Connecting

It connects as any client does, so ACL rules apply to it. TLS is not supported yet.

## Keys

| Key | Action |
| --- | --- |
| `↑` / `↓` (or `k` / `j`) | Select a key |
| `Home` / `End` (or `g` / `G`) | First or last key |
| `→` / `←` (or `l` / `h`, `Tab`) | Move to what is shown on the right, where `↑` / `↓` scroll it, and back |
| `d` / `u` (or PageDown / PageUp) | Scroll what is shown on the right |
| `/` | Filter by name: a word is looked for anywhere, `*`, `?` and `[` make it a pattern |
| `:` | Type a command; `←` / `→` move in it, `↑` / `↓` recall earlier ones |
| `r` | Read the keys, what is shown and the figures at the top again |
| `Esc` | Drop the filter, or go back from a reply to the selected key |
| `q` / `Ctrl+C` | Quit |

## What is read

The server is asked only when a key is pressed: nothing is read again by itself, so a screen left open costs the server nothing. Press `r` to see what others have changed, or how long a key has left.

Keys are listed with `SCAN`, 500 at a time, and more as you move past the last one. A `+` after the count says that there are more. Of a collection the first 200 items are shown (of a stream the newest), of a string the first 64 KiB, and of an agent memory the notes with IDs up to 200.

Looking does not count as using a key: the connection says `CLIENT NO-TOUCH ON`. The command line is not a whole client: commands that reply more than once, such as `SUBSCRIBE` and `MONITOR`, are refused, and so are `MULTI` and `HELLO`, which would change what the screen itself reads. Use `valkey-cli` for those.

## Without it

The terminal UI is the `tui` cargo feature, which is on by default:

```bash
cargo build --release --no-default-features
```
