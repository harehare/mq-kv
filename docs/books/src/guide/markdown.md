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

`MD.QUERY` runs on a thread of its own, on the document as it was when the query came, so
other clients are served meanwhile. In a transaction or a script it holds up everyone, and
has 100 ms.

`MD.SET` and `MD.APPEND` parse the whole document while other clients wait: about 2 ms for
100 KB and 20 ms for 1 MB on an Apple M4. Split documents that are large and written often.
