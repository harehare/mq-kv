// Each runs on empty data.
export const examples: { name: string; script: string }[] = [
  {
    name: "Basics",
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
    script: `XADD events * type signup user alice
XADD events * type login user alice
XRANGE events - +

XGROUP CREATE events workers 0
XREADGROUP GROUP workers w1 COUNT 1 STREAMS events >
XPENDING events workers
`,
  },
  {
    name: "Markdown documents",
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
    script: `MEM.ADD project "commit messages have no signature" IMPORTANCE 9 TAG rule
MEM.ADD project "the next release adds a playground" TTL 7d
MEM.ADD project "lunch was good" IMPORTANCE 1
MEM.SEARCH project "release playground"
MEM.SEARCH project "" LIMIT 2
`,
  },
  {
    name: "Scripts in mq",
    script: `SET stock 5

# Takes one if any is left, with nothing running in between
MQ.EVAL 'if (to_number(kv_get(KEYS[0])) > 0): kv_call("DECR", [KEYS[0]]) else: -1' 1 stock
GET stock
`,
  },
];
