# mq-kv

<img src="logo.svg" width="72" height="72" alt="mq-kv logo">

`mq-kv` is an in-memory key-value store for Markdown, prompts and agent memory. It speaks
the Redis protocol (RESP2 and RESP3), so existing clients work.

- The usual types: strings, hashes, path hashes, lists, sets and sorted sets
- [Markdown documents](guide/markdown.md), queryable with mq
- [Agent memory](guide/memory.md), searched within a token budget

The API may still change. A [cluster](guide/cluster.md) spreads keys over servers, with
replicas and failover, but no moving of slots so far. Not supported: Lua scripts and a prompt type.
