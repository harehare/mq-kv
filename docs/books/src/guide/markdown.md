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

Limits: 4 MiB per document, 4096 bytes per query, 100 ms per query run. Queries cannot
reach files, the environment, the network or processes.
