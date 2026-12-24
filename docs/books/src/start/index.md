# Getting Started

Build and install from a checkout:

```sh
cargo install --path .
```

Start a server that keeps its data in `data.aof`:

```sh
mq-kv --aof data.aof
```

It listens on `127.0.0.1:6380`. Connect with `redis-cli`, `valkey-cli` or a client library:

```
$ redis-cli -p 6380
127.0.0.1:6380> SET greeting hello EX 60
OK
127.0.0.1:6380> GET greeting
"hello"
```

Without `--aof`, data is lost on exit.
