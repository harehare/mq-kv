//! Settings of `valkey.conf` that mq-kv has no setting of its own for. They are
//! named one by one, so that a misspelled name is still refused.

/// What becomes of such a setting.
#[derive(Debug, PartialEq)]
pub enum Verdict {
    /// It asks for what mq-kv does anyway.
    Accepted,
    /// It tunes what mq-kv has not got.
    Ignored,
    /// It asks for what mq-kv does not do: what it does is as with one of these.
    Only(&'static [&'static str]),
    /// Not a setting that is known.
    Unknown,
}

/// Taken only with a value that means what mq-kv does.
const AS_HERE: [(&str, &[&str]); 11] = [
    ("aof-load-truncated", &["yes"]),
    ("daemonize", &["no"]),
    ("databases", &["16"]),
    ("logfile", &[""]),
    ("oom-score-adj", &["no"]),
    ("replica-priority", &["100"]),
    ("replica-read-only", &["yes"]),
    ("replica-serve-stale-data", &["yes"]),
    ("save", &[""]),
    ("supervised", &["no", "auto"]),
    ("syslog-enabled", &["no"]),
];

/// Ignored whatever the value: none changes what is kept or what is replied.
const TUNING: [&str; 55] = [
    "acllog-max-len",
    "activerehashing",
    "always-show-logo",
    "aof-rewrite-incremental-fsync",
    "aof-timestamp-enabled",
    "aof-use-rdb-preamble",
    "client-output-buffer-limit",
    "dbfilename",
    "disable-thp",
    "dual-channel-replication-enabled",
    "hash-max-listpack-entries",
    "hash-max-listpack-value",
    "hide-user-data-from-log",
    "hll-sparse-max-bytes",
    "hz",
    "jemalloc-bg-thread",
    "lazyfree-lazy-eviction",
    "lazyfree-lazy-expire",
    "lazyfree-lazy-server-del",
    "lazyfree-lazy-user-del",
    "lazyfree-lazy-user-flush",
    "list-compress-depth",
    "list-max-listpack-size",
    "locale-collate",
    "loglevel",
    "no-appendfsync-on-rewrite",
    "oom-score-adj-values",
    "pidfile",
    "proc-title-template",
    "rdb-del-sync-files",
    "rdb-save-incremental-fsync",
    "rdb-version-check",
    "rdbchecksum",
    "rdbcompression",
    "repl-compression",
    "repl-disable-tcp-nodelay",
    "repl-diskless-load",
    "repl-diskless-sync",
    "repl-diskless-sync-delay",
    "repl-diskless-sync-max-replicas",
    "repl-throttling-enabled",
    "replica-lazy-flush",
    "set-max-intset-entries",
    "set-max-listpack-entries",
    "set-max-listpack-value",
    "set-proc-title",
    "stop-writes-on-bgsave-error",
    "stream-node-max-bytes",
    "stream-node-max-entries",
    "syslog-facility",
    "syslog-ident",
    "tcp-backlog",
    "tcp-keepalive",
    "zset-max-listpack-entries",
    "zset-max-listpack-value",
];

/// Settings whose lines have more than one word of a value.
pub const SEVERAL_WORDS: [&str; 4] = [
    "bind",
    "client-output-buffer-limit",
    "oom-score-adj-values",
    "save",
];

pub fn judge(name: &str, value: &str) -> Verdict {
    let name = name.to_ascii_lowercase();

    if let Some((_, values)) = AS_HERE.iter().find(|(known, _)| *known == name) {
        match values.iter().any(|v| v.eq_ignore_ascii_case(value)) {
            true => Verdict::Accepted,
            false => Verdict::Only(values),
        }
    } else if TUNING.contains(&name.as_str()) {
        Verdict::Ignored
    } else {
        Verdict::Unknown
    }
}
