# Operations

| Need | How |
| --- | --- |
| Find slow commands | `SLOWLOG GET`, `INFO commandstats` |
| Stop the server | `SHUTDOWN`, `SIGTERM` or `SIGINT`: replicas are [waited for](replication.md#stopping-a-primary) and the log is synced first; a second signal ends it at once |
| Change settings | `CONFIG SET`; `CONFIG REWRITE` keeps it in the [configuration file](../start/options.md#configuration-file). Paths cannot be changed |
| See what a setting takes | `CONFIG INFO pattern`: its type, range or values, and whether it can be changed |
| Limit memory | `--maxmemory` with `--maxmemory-policy` |
| See what memory is used for | `INFO memory`, `MEMORY STATS`, `MEMORY DOCTOR` |
| Give back memory left between data after many deletes | `CONFIG SET activedefrag yes`, or `--activedefrag yes` |
| See how long commands take | `LATENCY HISTOGRAM`, `INFO latencystats` |
| Monitor | Tools that read `INFO`, such as `redis_exporter`, work as with Valkey; what mq-kv has not got is left out |
| Limit connections | `--maxclients`, `--timeout` |
| Move keys to another mq-kv | `MIGRATE host port "" db timeout KEYS key...`; other clients wait meanwhile, so move some at a time |

Eviction policies: `noeviction`, `allkeys-lru`, `allkeys-lfu`, `allkeys-random`,
`volatile-lru`, `volatile-lfu`, `volatile-random` and `volatile-ttl`.

Timing each command costs about a tenth of pipelined read throughput on Apple silicon.
`--slowlog-log-slower-than -1` turns off both the slow log and the times in
`INFO commandstats`, `INFO latencystats` and `LATENCY HISTOGRAM`.

## Bringing data in from another server

While keys are copied from another server, this one must not delete them by its own clock:
only the source knows whether their time was extended. `CONFIG SET import-mode yes` stops
that. An expired key then stays until it is deleted or written over. Other clients do not
see it, and one that writes to it starts afresh. A connection that said `CLIENT
IMPORT-SOURCE ON` sees it and works on it as if its time had not passed. Set it back to `no`
once the source has stopped. Fields of a hash still expire.
