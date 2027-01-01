# Getting Started

Build and install with a [Rust toolchain](https://rustup.rs) and a C compiler:

```sh
cargo install --git https://github.com/harehare/mq-kv
cargo install --path .    # or from a checkout
```

Start a server that keeps its data in `data.aof`:

```sh
mq-kv --aof data.aof
```

It listens on `127.0.0.1:6380`. Connect with [`mq-kv cli`](cli.md), `redis-cli`, `valkey-cli` or a
client library:

```
$ redis-cli -p 6380
127.0.0.1:6380> SET greeting hello EX 60
OK
127.0.0.1:6380> GET greeting
"hello"
```

Without `--aof`, data is lost on exit.

## Container

The `Dockerfile` of the checkout builds an image that keeps its data in `/data`:

```sh
docker build -t mq-kv .
docker run -d --name mq-kv -p 127.0.0.1:6380:6380 -e MQKV_PASSWORD="a long password" \
  -v mq-kv:/data mq-kv
```

Inside the container it listens on every interface. Set a password: without one,
[protected mode](../guide/security.md#protected-mode) refuses what comes from outside. Publish
the port to more than `127.0.0.1` only with TLS. `docker stop` syncs the log and stops it.

## Service with systemd

`packaging/` holds a unit and its [configuration file](options.md#configuration-file):

```sh
cargo build --release
sudo install -m 755 target/release/mq-kv /usr/local/bin/
sudo useradd --system --user-group --no-create-home --shell /usr/sbin/nologin mq-kv
sudo install -d -m 750 -o mq-kv -g mq-kv /etc/mq-kv
sudo install -m 640 -o mq-kv -g mq-kv packaging/mq-kv.conf /etc/mq-kv/
sudo install -m 644 packaging/mq-kv.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mq-kv
```

The data and backups are in `/var/lib/mq-kv`, and the log in `journalctl -u mq-kv`.

