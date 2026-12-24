# Agent Memory

A memory is a set of short notes under one key.

| Command | Does |
| --- | --- |
| `MEM.ADD key text [IMPORTANCE 1-10] [TTL time] [TAG tag]...` | Adds a note and returns its id |
| `MEM.SEARCH key query [BUDGET tokens] [LIMIT n] [TAG tag] [WITHIDS]` | Finds the best notes |
| `MEM.GET key id` | Returns a note |
| `MEM.DEL key id...` | Forgets notes |
| `MEM.LEN key` | Counts notes |

```
MEM.ADD proj "commit messages have no signature" IMPORTANCE 9 TAG rule
MEM.ADD proj "working on the WAL" TTL 7d
MEM.SEARCH proj "commit" BUDGET 500
MEM.SEARCH proj "" WITHIDS
```

`TTL` takes seconds, or a number with an `s`, `m`, `h` or `d` suffix.

## Ranking

Notes are matched on whole words, so "release" does not find "releases". They are
ranked by word match, importance, how recently and how often they were
returned. With an empty query they are ranked by weight alone. The reply is a Markdown
list that fits the budget (2000 tokens and 20 notes by default).

## Limits

A key holds 10,000 notes of up to 16 KiB each; past that the weakest is forgotten.
