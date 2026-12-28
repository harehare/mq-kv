<div align="center">
  <img src="assets/logo.svg" width="96" height="96" alt="mq-kv logo" />

  <h1>mq-kv</h1>

  <p>An in-memory key-value store for Markdown, prompts and agent memory.</p>
</div>

`mq-kv` speaks the Redis protocol (RESP2 and RESP3), so existing clients work. On top of the usual
types it stores **Markdown** documents, queryable with [mq](https://github.com/harehare/mq),
and **agent memory** that can be searched within a token budget.

> [!WARNING]
> `mq-kv` is under active development and the API may change.

## Features

- Strings, hashes, path hashes, lists, sets and sorted sets, with expiry
- `MD.*`: sections, appends and mq queries on Markdown
- `MEM.*`: notes ranked by word match, importance, recency and use
- Transactions, Pub/Sub and blocking pops for queues
- Scripts in the mq language (experimental)
- Append-only file, backups and asynchronous replication
- Passwords, ACLs, TLS and `maxmemory` eviction

## Installation

```sh
cargo install --path .
```

To run it in a container or as a service, see
[Getting started](docs/books/src/start/index.md).

## Usage

```sh
mq-kv --aof data.aof          # 127.0.0.1:6380
redis-cli -p 6380             # or valkey-cli
```

```
SET greeting hello EX 60
MD.SET doc "# Title\n\n## Todo\n\n- write docs"
MD.SECTION doc Todo
MEM.ADD proj "the release goes out on Friday" IMPORTANCE 8 TAG rule
MEM.SEARCH proj "release" BUDGET 500
```

Without `--aof`, data is lost on exit.

## Documentation

The book is in [`docs/books`](docs/books/src/index.md); build it with `mdbook build docs/books`.

- [Getting started](docs/books/src/start/index.md) and [options](docs/books/src/start/options.md)
- [Commands](docs/books/src/reference/commands.md), [Markdown](docs/books/src/guide/markdown.md) and [memory](docs/books/src/guide/memory.md)
- [Persistence](docs/books/src/guide/persistence.md), [replication](docs/books/src/guide/replication.md) and [security](docs/books/src/guide/security.md)

## License

MIT
