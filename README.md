<div align="center">
  <img src="assets/logo.svg" width="96" height="96" alt="mq-kv logo" />

  <h1>mq-kv</h1>

  <p>An in-memory key-value store for Markdown and agent memory.</p>

[![ci](https://img.shields.io/github/actions/workflow/status/harehare/mq-kv/ci.yml?style=flat-square&labelColor=14110a&logo=github-actions&label=ci&color=F8C200)](https://github.com/harehare/mq-kv/actions/workflows/ci.yml)
[![audit](https://img.shields.io/github/actions/workflow/status/harehare/mq-kv/audit.yml?style=flat-square&labelColor=14110a&logo=github-actions&label=audit&color=F8C200)](https://github.com/harehare/mq-kv/actions/workflows/audit.yml)
[![license](https://img.shields.io/badge/license-MIT-F8C200.svg?style=flat-square&labelColor=14110a)](LICENSE)

</div>

![mq-kv demo](assets/demo.gif)

`mq-kv` speaks the Redis protocol (RESP2 and RESP3), so existing clients work. On top of the usual
types it stores **Markdown** documents, queryable with [mq](https://github.com/harehare/mq),
and **agent memory** that can be searched within a token budget.

> [!WARNING]
> `mq-kv` is under active development and the API may change.

## Features

- Strings, hashes, path hashes, lists, sets, sorted sets and streams, with expiry, and
  geospatial, HyperLogLog and bitmap commands
- `MD.*`: sections, appends and mq queries on Markdown
- `MEM.*`: notes ranked by word match, importance, recency and use
- Transactions, Pub/Sub and blocking pops for queues
- Scripts in the mq language (experimental)
- Append-only file and backups
- Replication, with automatic failover in a group
- A cluster over hash slots, made with `valkey-cli --cluster create` (replicas, failover and
  resharding)
- Moving over from Valkey or Redis: from a dump, or by following the server
- Moving back to Valkey with a dump
- Passwords, ACLs, TLS and `maxmemory` eviction

## Installation

With a [Rust toolchain](https://rustup.rs) and a C compiler:

```sh
cargo install --git https://github.com/harehare/mq-kv
cargo install --path .    # or from a checkout
```

Writing replies on more than one thread is experimental and left out unless asked for. Build with
`--features io-threads` and start with `--io-threads 4`. Commands still run on one thread, and TLS
connections are not shared out. Measure before relying on it: with few cores it is slower.

To run it in a container or as a service, see
[Getting started](docs/books/src/start/index.md).

## Usage

```sh
mq-kv --aof data.aof          # 127.0.0.1:6380
mq-kv cli                     # or redis-cli -p 6380, valkey-cli -p 6380
```

```
SET greeting hello EX 60
MD.SET doc "# Title\n\n## Todo\n\n- write docs"
MD.SECTION doc Todo
MEM.ADD proj "the release goes out on Friday" IMPORTANCE 8 TAG rule
MEM.SEARCH proj "release" BUDGET 500
```

Without `--aof`, data is lost on exit.

To bring data from Valkey or Redis, start an empty server with a dump, or follow the old one
until you switch over; see
[Moving from Valkey or Redis](docs/books/src/guide/persistence.md#moving-from-valkey-or-redis).

```sh
mq-kv --aof data.aof --import-rdb dump.rdb
```

## Command-line client

`mq-kv cli` is a client with a prompt, used like `redis-cli`.

```bash
mq-kv cli                       # a prompt, on 127.0.0.1:6380
mq-kv cli GET user:1            # one command
mq-kv cli --local --aof a.aof   # no server needed: starts one of its own
```

## Playground

The data commands also run in a browser, as WebAssembly, with no server:

```sh
rustup target add wasm32-unknown-unknown
just playground   # builds with wasm-pack, then serves http://127.0.0.1:8765
```

It needs [wasm-pack](https://github.com/drager/wasm-pack) and [pnpm](https://pnpm.io), which
fetches the Node it names. `playground/` is React and TypeScript, built by Vite.
`just build-playground` makes static files in `playground/dist`,
`just build-site` puts them and the book beside the page in `docs`, and `just test-playground`
checks the types and runs the tests.

What needs a server, such as pub/sub, transactions, persistence, replication and access
control, is not there. The page colours what is typed, and completes command names,
options and keys (Tab or Enter, Ctrl+Space to ask).

## Documentation

The book is in [`docs/books`](docs/books/src/index.md); build it with `mdbook build docs/books`.

- [Getting started](docs/books/src/start/index.md) and [options](docs/books/src/start/options.md)
- [Commands](docs/books/src/reference/commands.md), [Markdown](docs/books/src/guide/markdown.md) and [memory](docs/books/src/guide/memory.md)
- [Persistence](docs/books/src/guide/persistence.md), [replication](docs/books/src/guide/replication.md), [cluster](docs/books/src/guide/cluster.md) and [security](docs/books/src/guide/security.md)

## License

MIT
