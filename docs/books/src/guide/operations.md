# Operations

| Need | How |
| --- | --- |
| Find slow commands | `SLOWLOG GET`, `INFO commandstats` |
| Change settings | `CONFIG SET`; lasts until restart, and paths cannot be changed |
| Limit memory | `--maxmemory` with `--maxmemory-policy` |
| See what memory is used for | `INFO memory`, `MEMORY STATS`, `MEMORY DOCTOR` |
| Give back memory left between data after many deletes | `CONFIG SET activedefrag yes`, or `--activedefrag yes` |
| See how long commands take | `LATENCY HISTOGRAM`, `INFO latencystats` |
| Limit connections | `--maxclients`, `--timeout` |
| Move keys to another mq-kv | `MIGRATE host port "" db timeout KEYS key...`; other clients wait meanwhile, so move some at a time |

Eviction policies: `noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`,
`volatile-lru`, `volatile-lfu`, `volatile-random` and `volatile-ttl`.

Timing each command costs about a tenth of pipelined read throughput on Apple silicon.
`--slowlog-log-slower-than -1` turns off both the slow log and the times in
`INFO commandstats`, `INFO latencystats` and `LATENCY HISTOGRAM`.
