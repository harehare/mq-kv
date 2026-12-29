// Each runs on empty data.
export type Example = { name: string; about: string; script: string };

export const categories: { name: string; examples: Example[] }[] = [
  {
    name: "Data types",
    examples: [
  {
    name: "Basics",
    about: "Strings, counters, expiry and key patterns",
    script: `SET greeting "hello, world"
GET greeting
INCR visits
INCR visits
SET session abc EX 60
TTL session
MSET user:1 alice user:2 bob
KEYS user:*
`,
  },
  {
    name: "Lists, sets and sorted sets",
    about: "A queue, unique tags and a ranking",
    script: `RPUSH queue build test deploy
LPOP queue
LRANGE queue 0 -1

SADD tags rust kv rust
SMEMBERS tags

ZADD scores 80 alice 95 bob 70 carol
ZRANGE scores 0 -1 REV WITHSCORES
ZRANK scores alice
`,
  },
  {
    name: "Hashes and path hashes",
    about: "Fields of an object, and values found by path prefix",
    script: `HSET user:1 name alice lang rust
HGETALL user:1

# A path hash: fields kept at paths, found by prefix
PHSET routes /api FIELDS 1 handler api
PHSET routes /api/users FIELDS 1 handler users
PHGETALL routes /api/users
PHPREFIXES routes /api/users/42 WITHVALUES
`,
  },
  {
    name: "Streams and consumer groups",
    about: "An event log read by a group of workers",
    script: `XADD events * type signup user alice
XADD events * type login user alice
XRANGE events - +

XGROUP CREATE events workers 0
XREADGROUP GROUP workers w1 COUNT 1 STREAMS events >
XPENDING events workers
`,
  },
    ],
  },
  {
    name: "Documents and memory",
    examples: [
  {
    name: "Markdown documents",
    about: "Sections of a document, read and written by heading",
    script: `MD.SET notes "# Project

## Todo

- write the docs

## Done

- add the playground
"
MD.TOC notes
MD.APPEND notes Todo "- release"
MD.SECTION notes "## Todo"
MD.QUERY notes ".h | to_text()"
`,
  },
  {
    name: "Agent memory",
    about: "Notes recalled by meaning, weight and age",
    script: `MEM.ADD project "commit messages have no signature" IMPORTANCE 9 TAG rule
MEM.ADD project "the next release adds a playground" TTL 7d
MEM.ADD project "lunch was good" IMPORTANCE 1
MEM.SEARCH project "release playground"
MEM.SEARCH project "" LIMIT 2
`,
  },
    ],
  },
  {
    name: "Scripts",
    examples: [
  {
    name: "Scripts in mq",
    about: "Several commands with nothing running in between",
    script: `SET stock 5

# Takes one if any is left, with nothing running in between
MQ.EVAL 'if (to_number(kv_get(KEYS[0])) > 0): kv_call("DECR", [KEYS[0]]) else: -1' 1 stock
GET stock
`,
  },
  {
    name: "Status and error replies",
    about: "A rate limit that answers as a command of its own would",
    script: `# Allows 2 calls a minute, and says why when it refuses the next
MQ.EVAL 'let n = kv_incr(KEYS[0]) | if (n == 1): kv_call("EXPIRE", [KEYS[0], 60]) else: 0 | if (n > 2): {"err": "LIMITED try again later"} else: {"ok": "ALLOWED"}' 1 rate:alice
MQ.EVAL 'let n = kv_incr(KEYS[0]) | if (n == 1): kv_call("EXPIRE", [KEYS[0], 60]) else: 0 | if (n > 2): {"err": "LIMITED try again later"} else: {"ok": "ALLOWED"}' 1 rate:alice
MQ.EVAL 'let n = kv_incr(KEYS[0]) | if (n == 1): kv_call("EXPIRE", [KEYS[0], 60]) else: 0 | if (n > 2): {"err": "LIMITED try again later"} else: {"ok": "ALLOWED"}' 1 rate:alice
TTL rate:alice
`,
  },
  {
    name: "Kept scripts",
    about: "Load a script once, then run it by its SHA1",
    script: `SET stock 5
MQ.SCRIPT LOAD 'if (to_number(kv_get(KEYS[0])) >= to_number(ARGV[0])): kv_call("DECRBY", [KEYS[0], ARGV[0]]) else: {"err": "SHORT not enough left"}'
# Takes as many as asked for, if there are that many
MQ.EVALSHA 40352061971358f26fbea53854204418b31b439d 1 stock 3
MQ.EVALSHA 40352061971358f26fbea53854204418b31b439d 1 stock 3
GET stock
`,
  },
    ],
  },
];

export const first = categories[0]!.examples[0]!;
