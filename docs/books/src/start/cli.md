# Command-line Client

`mq-kv cli` runs commands on a server: one from the command line, each line piped in, or typed at a prompt. Its options are those of `redis-cli` and `valkey-cli`, which work with mq-kv too.

```bash
mq-kv cli                          # a prompt, on 127.0.0.1:6380
mq-kv cli GET user:1               # one command
echo "PING" | mq-kv cli            # each line piped in
mq-kv cli -h 10.0.0.5 -p 7000 -n 2
MQKV_PASSWORD=secret mq-kv cli     # the password is not in the list of processes
```

| Option | Meaning |
| --- | --- |
| `-h`, `--host` | The server's host, `127.0.0.1` |
| `-p`, `--port` | Its port, `6380` |
| `-s`, `--socket PATH` | A [socket file](options.md#socket-file) of the server, in place of host and port |
| `-a`, `--pass` | The password, also `MQKV_PASSWORD` |
| `--user` | The user, with a password |
| `-n`, `--db` | The database |
| `-c`, `--cluster` | Follow the redirections of a cluster |
| `-3` | Speak RESP3, as `HELLO 3` does |
| `--tls` | Connect over TLS |
| `--cacert FILE` | The certificate that signed the server's, if not one the system trusts |
| `--cert FILE`, `--key FILE` | A certificate to show the server, and its key |
| `--sni NAME` | The name the server's certificate is for, if not the host |
| `-x` | Read the last argument from standard input |
| `--raw` | Write replies as they are |
| `--local` | Start a server of its own |
| `--aof PATH` | With `--local`, keep the data in this log |

## The prompt

`Tab` completes command names, `↑` / `↓` recall earlier lines and `Ctrl+R` searches them. `help` tells this, and `exit`, `quit` or `Ctrl+D` leave. The prompt tells the database, and `(TX)` while commands are queued by `MULTI`.

Lines are kept in `~/.mq-kv_history`, but for those that may hold a password: `AUTH`, `HELLO`, `MIGRATE`, `ACL SETUSER` and settings of passwords.

## Binary values and files

In quotes, `\xff` is a byte and `\n` a new line, as with `redis-cli`. `-x` takes the last argument from standard input, byte for byte:

```bash
mq-kv cli -x MD.SET docs:readme < README.md
mq-kv cli --raw GET image > copy.png   # a line break is added at the end
```

## Replies

On a terminal they are shown as `redis-cli` shows them. The text of `INFO`, `MD.GET`, `MD.SECTION` and `MEM.SEARCH` is shown line by line, and control characters that are stored are not passed to the terminal. When the output is piped, or with `--raw`, the bytes are written as they are, one item to a line.

A command given on the command line or piped in that gets an error makes `mq-kv cli` exit with status 1.

## TLS

```bash
mq-kv cli --tls -h db.example.com -p 6380        # a certificate the system trusts
mq-kv cli --tls --cacert ca.pem -h db.internal   # one it does not
mq-kv cli --tls --cacert ca.pem --cert client.pem --key client.key
```

## Clusters

With `-c`, a `MOVED` reply moves the client to the node that has the key, and `ASK` sends that one command there, as `redis-cli -c` does. Inside `MULTI` nothing is followed, as what is queued would be left behind.

## Without a running server

```bash
mq-kv cli --local                  # an empty server, gone on leaving
mq-kv cli --local --aof data.aof   # the data is kept in this log
```

`--local` starts a server inside the same process and stops it on leaving. It listens on a free port of `127.0.0.1` under a password made for that run, so no other program is meant to use it: start `mq-kv` itself for that. A log that a running server has open is refused.

## Limits

Without `--cacert`, the certificate authorities of the system are trusted, or those of `SSL_CERT_FILE` or `SSL_CERT_DIR` if one is set. After `SUBSCRIBE` or `MONITOR`, `Ctrl+C` ends the client.

The client is the `cli` cargo feature, which is on by default:

```bash
cargo build --release --no-default-features
```
