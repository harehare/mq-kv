# Markdown

A Markdown value is parsed once, with its headings indexed.

| Command | Does |
| --- | --- |
| `MD.SET key source` | Stores a document |
| `MD.GET key` | Returns the source |
| `MD.TOC key` | Lists the headings |
| `MD.SECTION key name` | Returns a section with its subsections |
| `MD.APPEND key section text` | Appends to a section, creating it if needed |
| `MD.QUERY key program` | Runs an [mq](https://github.com/harehare/mq) query |

```
MD.SET doc "# Title\n\n## Todo\n\n- write docs"
MD.APPEND doc Todo "- release"
MD.SECTION doc "## Todo"
MD.QUERY doc ".h"
```

`## Todo` requires that heading level; `Todo` matches any level.

Limits: 4 MiB per document, 4096 bytes per query, and a second per query run. Queries cannot
reach files, the environment, the network or processes.

## Large documents

What takes long runs on threads of its own, so other clients are served meanwhile:

- `MD.QUERY` reads the document as it was when the query came.
- `MD.SET` and `MD.APPEND` of 16 KB or more parse the document there, and store it all at
  once when that is done. Until then others see what was there before. If the document
  changed in between, `MD.APPEND` parses it again while the others wait.

In a transaction or a script all of it holds up everyone, and a query has 100 ms. Parsing
takes about 2 ms for 100 KB and 20 ms for 1 MB on an Apple M4, so split documents that are
large and written often.
