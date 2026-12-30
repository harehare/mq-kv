//! `CONFIG`. Changes last until restart, and paths cannot be changed from the
//! network.

use crate::config_file::{self, Change};
use crate::db::DbIndex;
use std::fs::{self, File};
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::{Store, bulk, error, subcommand, text};
use crate::db::{Bytes, Lookups};
use crate::eviction::{self, LFU_LOG_FACTOR, Policy};
use crate::glob::matches;
use crate::resp::{self, Reply};
use crate::server::connection::query_limit;
use crate::server::hotkeys::Settings;
use crate::server::notify;
use crate::stats::LogKind;

type Apply = Box<dyn FnOnce(&mut Store)>;

/// What a setting takes, for `CONFIG INFO`.
#[derive(Clone, Copy)]
enum Kind {
    Bool,
    /// From the first to the second.
    Number(i128, i128),
    Policy,
    Fsync,
    /// Text with a form of its own.
    Special,
    /// Told of, but not to be changed by `CONFIG SET` or `CONFIG REWRITE`.
    Fixed,
}

/// Most that a number which may also be -1 goes up to.
const MOST: i128 = i64::MAX as i128;
/// Any number that is not negative.
const ANY: Kind = Kind::Number(0, u64::MAX as i128);
const DATABASES: i128 = DbIndex::COUNT as i128;

/// Names that stand for one setting, the older of each pair first.
const ALIASES: [(&str, &str); 4] = [
    (
        "slowlog-log-slower-than",
        "commandlog-execution-slower-than",
    ),
    ("slowlog-max-len", "commandlog-slow-execution-max-len"),
    ("min-replicas-to-write", "min-slaves-to-write"),
    ("min-replicas-max-lag", "min-slaves-max-lag"),
];

/// Settings that cannot change, so that `CONFIG REWRITE` leaves their lines be.
const OF_THE_START: [&str; 4] = ["appendfilename", "bind", "dir", "port"];

/// Each pair names one setting in the file, the one `CONFIG REWRITE` writes
/// first.
const SAME_IN_FILE: [(&str, &str); 7] = [
    ALIASES[0],
    ALIASES[1],
    ALIASES[2],
    ALIASES[3],
    ("auto-aof-rewrite-min-size", "aof-rewrite-min-size"),
    ("auto-aof-rewrite-percentage", "aof-rewrite-percentage"),
    ("replicaof", "slaveof"),
];

/// A setting and its values, none for one that is not written.
type Setting = (&'static str, Vec<String>);

/// The configuration file the server was started with.
pub(in crate::server) struct ConfigFile {
    path: PathBuf,
    /// The settings as last written, or as they were at the start.
    written: Vec<Setting>,
}

/// Puts `text` in place of the file, keeping who may read it.
fn replace(path: &Path, text: &str) -> io::Result<()> {
    let mut temp = path.as_os_str().to_owned();
    temp.push(format!(".{}.tmp", std::process::id()));
    let temp = PathBuf::from(temp);
    let permissions = fs::metadata(path)?.permissions();
    let written = File::create(&temp).and_then(|mut file| {
        // Before anything is in it, as it may hold passwords.
        file.set_permissions(permissions)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()
    });
    let replaced = written.and_then(|()| fs::rename(&temp, path));

    if replaced.is_err() {
        let _ = fs::remove_file(&temp);
    }

    replaced
}

/// What `CONFIG INFO` says of the setting `name`.
fn describe(name: &str, kind: Kind, fixed: bool) -> Reply {
    let words = |words: &[&str]| Reply::Array(words.iter().map(|w| bulk(*w)).collect());
    let (type_name, takes) = match kind {
        Kind::Bool => ("bool", None),
        Kind::Special | Kind::Fixed => ("special", None),
        Kind::Number(from, to) => {
            let range = words(&[&from.to_string(), &to.to_string()]);
            ("numeric", Some(("range", range)))
        }
        Kind::Policy => ("enum", Some(("values", words(&Policy::names())))),
        Kind::Fsync => {
            let values = words(&["everysec", "always", "no"]);
            ("enum", Some(("values", values)))
        }
    };
    let older = ALIASES.iter().find(|(old, _)| *old == name);
    let newer = ALIASES.iter().find(|(_, new)| *new == name);
    let mut flags = Vec::new();

    if fixed || matches!(kind, Kind::Fixed) {
        flags.push("immutable");
    }

    if older.is_some() {
        flags.push("alias");
    }

    let mut out = vec![
        bulk("name"),
        bulk(name),
        bulk("type"),
        bulk(type_name),
        bulk("flags"),
        words(&flags),
    ];

    let other = older.map(|(_, new)| new).or(newer.map(|(old, _)| old));

    if let Some(other) = other {
        out.extend([bulk("alias"), bulk(*other)]);
    }

    if let Some((word, takes)) = takes {
        out.extend([bulk(word), takes]);
    }

    Reply::Map(out)
}

/// `123`, `10kb`, `100mb` or `2gb`.
pub fn parse_bytes(text: &str) -> Option<usize> {
    let lower = text.to_ascii_lowercase();
    let (number, unit) = [("kb", 1 << 10), ("mb", 1 << 20), ("gb", 1 << 30)]
        .iter()
        .find_map(|&(suffix, unit)| Some((lower.strip_suffix(suffix)?, unit)))
        .unwrap_or((&lower, 1));
    number.parse::<usize>().ok()?.checked_mul(unit)
}

// How `CONFIG` spells what is not set.

fn size(n: Option<NonZeroUsize>) -> usize {
    n.map_or(0, NonZeroUsize::get)
}

fn seconds(time: Option<Duration>) -> String {
    time.map_or(0, |d| d.as_secs()).to_string()
}

fn signed(limit: Option<u64>) -> String {
    limit.map_or_else(|| "-1".to_string(), |n| n.to_string())
}

fn micros(time: Option<Duration>) -> String {
    time.map_or_else(|| "-1".to_string(), |d| d.as_micros().to_string())
}

/// A time, where 0 means none.
fn time(n: u64, unit: fn(u64) -> Duration) -> Option<Duration> {
    (n > 0).then(|| unit(n))
}

/// A number, where a negative one means none.
fn limit(text: &str) -> Option<Option<u64>> {
    let n: i64 = text.parse().ok()?;
    Some(u64::try_from(n).ok())
}

fn yes_or_no(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "yes" => Some(true),
        "no" => Some(false),
        _ => None,
    }
}

/// Whether one of `patterns` is for the setting `name`.
fn asked(patterns: &[Bytes], name: &str) -> bool {
    patterns
        .iter()
        .any(|p| matches(&p.to_ascii_lowercase(), name.as_bytes()))
}

impl Store {
    /// Applies a setting as `CONFIG SET` does. False if there is no such
    /// setting, or it cannot take the value.
    pub fn configure(&mut self, name: &str, value: &str) -> bool {
        let change = self.change(&name.to_ascii_lowercase(), value);
        change.map(|change| change(self)).is_some()
    }

    /// Lets `CONFIG REWRITE` write to `path`. To be called once all the settings
    /// of the start are in place.
    pub fn use_config_file(&mut self, path: PathBuf) {
        let written = self.settings();
        self.config_file = Some(ConfigFile { path, written });
    }

    /// The file `CONFIG REWRITE` writes, or nothing.
    pub(super) fn config_file_path(&self) -> String {
        let file = self.config_file.as_ref();
        file.map_or(String::new(), |f| f.path.display().to_string())
    }

    /// What `CONFIG REWRITE` keeps track of.
    fn settings(&self) -> Vec<Setting> {
        let mut out: Vec<Setting> = self
            .parameters()
            .into_iter()
            // Those of the start only: what the file says of them stands.
            .filter(|(name, ..)| !OF_THE_START.contains(name))
            .filter(|(_, kind, _)| !matches!(kind, Kind::Fixed))
            // The same settings under their other names.
            .filter(|(name, ..)| ALIASES.iter().all(|(_, other)| other != name))
            .map(|(name, _, value)| (name, vec![value]))
            .collect();
        let password = self.config.password.clone().unwrap_or_default();
        out.push(("requirepass", vec![password]));

        // A group chooses its primary itself.
        if self.group.is_none() {
            let primary = self.primary.iter();
            let primary = primary.flat_map(|p| [p.host.clone(), p.port.to_string()]);
            out.push(("replicaof", primary.collect()));
        }

        out
    }

    /// Writes what has changed since the start, or the last time, to the file.
    fn rewrite_config(&mut self) -> Reply {
        let now = self.settings();
        let Some(file) = &mut self.config_file else {
            return error("ERR The server is running without a config file");
        };
        let changes: Vec<Change> = now
            .iter()
            .filter(|setting| !file.written.contains(setting))
            .map(|(name, values)| {
                let other = SAME_IN_FILE.iter().find(|(first, _)| first == name);
                let names = [Some(*name), other.map(|(_, other)| *other)];
                let line = (!values.is_empty()).then(|| {
                    let words = values.iter().map(|v| config_file::quote(v));
                    format!("{name} {}", words.collect::<Vec<_>>().join(" "))
                });

                Change {
                    names: names.into_iter().flatten().collect(),
                    line,
                }
            })
            .collect();

        if !changes.is_empty() {
            let written = fs::read_to_string(&file.path)
                .and_then(|text| replace(&file.path, &config_file::rewrite(&text, &changes)));

            if let Err(e) = written {
                return error(format!("ERR Rewriting config file: {e}"));
            }

            file.written = now;
        }

        Reply::ok()
    }

    fn parameters(&self) -> Vec<(&'static str, Kind, String)> {
        let c = &self.config;
        let mut out = vec![
            ("maxmemory", ANY, size(c.max_memory).to_string()),
            (
                "maxmemory-policy",
                Kind::Policy,
                c.policy.name().to_string(),
            ),
            (
                "maxmemory-samples",
                Kind::Number(1, 64),
                c.samples.to_string(),
            ),
            (
                "activedefrag",
                Kind::Bool,
                if c.defrag { "yes" } else { "no" }.into(),
            ),
            (
                "active-defrag-ignore-bytes",
                Kind::Number(1, MOST),
                c.defrag_from.bytes.to_string(),
            ),
            (
                "active-defrag-threshold-lower",
                Kind::Number(0, 1000),
                c.defrag_from.percent.to_string(),
            ),
            (
                "maxclients",
                Kind::Number(1, u64::MAX as i128),
                c.max_clients.to_string(),
            ),
            (
                "tracking-table-max-keys",
                ANY,
                size(c.tracked_keys).to_string(),
            ),
            ("timeout", ANY, seconds(c.idle_timeout)),
            (
                "proto-max-bulk-len",
                Kind::Number(
                    resp::BulkLimit::MIN.get() as i128,
                    resp::BulkLimit::MAX.get() as i128,
                ),
                c.max_bulk.get().to_string(),
            ),
            (
                "tcp-keepalive",
                Kind::Number(0, i32::MAX.into()),
                seconds(c.tcp_keepalive),
            ),
            (
                "slowlog-log-slower-than",
                Kind::Number(-1, MOST),
                micros(c.slower_than),
            ),
            (
                "slowlog-max-len",
                Kind::Number(0, 100_000),
                c.slowlog_max.to_string(),
            ),
            (
                "hotkeys-top-k",
                Kind::Number(0, 1000),
                c.hot_keys.top.to_string(),
            ),
            (
                "hotkeys-sampling-percentage",
                Kind::Number(1, 100),
                c.hot_keys.percent.to_string(),
            ),
            (
                "hotkeys-window-seconds",
                Kind::Number(1, 300),
                c.hot_keys.window.as_secs().to_string(),
            ),
            (
                "commandlog-execution-slower-than",
                Kind::Number(-1, MOST),
                micros(c.slower_than),
            ),
            (
                "commandlog-slow-execution-max-len",
                Kind::Number(0, 100_000),
                c.slowlog_max.to_string(),
            ),
            (
                "commandlog-request-larger-than",
                Kind::Number(-1, MOST),
                signed(c.request_larger_than),
            ),
            (
                "commandlog-large-request-max-len",
                Kind::Number(0, 100_000),
                c.large_request_max.to_string(),
            ),
            (
                "commandlog-reply-larger-than",
                Kind::Number(-1, MOST),
                signed(c.reply_larger_than),
            ),
            (
                "commandlog-large-reply-max-len",
                Kind::Number(0, 100_000),
                c.large_reply_max.to_string(),
            ),
            (
                "latency-monitor-threshold",
                ANY,
                c.latency_threshold.map_or(0, |d| d.as_millis()).to_string(),
            ),
            (
                "notify-keyspace-events",
                Kind::Special,
                notify::describe(c.notify),
            ),
            ("save", Kind::Special, String::new()),
            (
                "import-mode",
                Kind::Bool,
                if c.import_mode { "yes" } else { "no" }.into(),
            ),
            (
                "protected-mode",
                Kind::Bool,
                if c.protected_mode { "yes" } else { "no" }.into(),
            ),
            (
                "databases",
                Kind::Number(DATABASES, DATABASES),
                DbIndex::COUNT.to_string(),
            ),
            // A cluster has database 0 alone.
            ("cluster-databases", Kind::Number(1, 1), "1".into()),
            ("min-replicas-to-write", ANY, c.min_replicas.to_string()),
            ("min-replicas-max-lag", ANY, seconds(c.min_replicas_max_lag)),
            ("min-slaves-to-write", ANY, c.min_replicas.to_string()),
            ("min-slaves-max-lag", ANY, seconds(c.min_replicas_max_lag)),
            ("sync-replicas", ANY, c.sync_replicas.to_string()),
            ("repl-backlog-size", ANY, c.backlog_size.to_string()),
            (
                "sync-timeout",
                ANY,
                c.sync_timeout.map_or(0, |d| d.as_millis()).to_string(),
            ),
            ("group-size", ANY, size(c.group_size).to_string()),
            ("bind", Kind::Special, c.bind.clone()),
            (
                "port",
                Kind::Special,
                self.port.map_or(String::new(), |p| p.to_string()),
            ),
            (
                "appendfilename",
                Kind::Special,
                c.log
                    .path
                    .file_name()
                    .map_or(String::new(), |n| n.to_string_lossy().into_owned()),
            ),
            (
                "dir",
                Kind::Special,
                std::env::current_dir().map_or(String::new(), |d| d.display().to_string()),
            ),
            (
                "appendonly",
                Kind::Bool,
                if self.aof.is_some() { "yes" } else { "no" }.into(),
            ),
        ];

        // Those of the log there is, or of the one that may be turned on.
        let (policy, auto) = match &self.aof {
            Some(aof) => (aof.policy(), aof.auto),
            None => (c.log.policy, c.log.auto),
        };
        out.extend([
            ("appendfsync", Kind::Fsync, policy.name().to_string()),
            ("auto-aof-rewrite-min-size", ANY, auto.min_size.to_string()),
            (
                "auto-aof-rewrite-percentage",
                ANY,
                auto.percentage.to_string(),
            ),
        ]);
        out.extend(
            self.fixed_parameters()
                .into_iter()
                .map(|(name, value)| (name, Kind::Fixed, value)),
        );

        out
    }

    /// What clients and tools ask after that is as it is: how this server
    /// behaves, under the names Valkey has for it.
    fn fixed_parameters(&self) -> Vec<(&'static str, String)> {
        let replica_of = self.primary.as_ref();
        let replica_of = replica_of.map_or(String::new(), |p| format!("{} {}", p.host, p.port));
        let acl_file = self.config.acl_file.as_ref();
        let told = [
            (
                "aclfile",
                acl_file.map_or(String::new(), |f| f.display().to_string()),
            ),
            ("aof-load-truncated", "yes".into()),
            (
                "client-query-buffer-limit",
                query_limit(self.config.max_bulk).to_string(),
            ),
            ("daemonize", "no".into()),
            ("io-threads", "1".into()),
            ("lfu-log-factor", LFU_LOG_FACTOR.to_string()),
            ("logfile", String::new()),
            ("maxmemory-clients", "0".into()),
            ("replica-ignore-maxmemory", "yes".into()),
            ("replica-priority", "100".into()),
            ("slave-priority", "100".into()),
            ("replica-read-only", "yes".into()),
            ("slave-read-only", "yes".into()),
            ("replicaof", replica_of),
            ("supervised", "no".into()),
            ("syslog-enabled", "no".into()),
        ];
        let mut out = told.to_vec();
        out.extend(self.cluster_parameters());
        out
    }

    /// Checks one setting, returning what applies it.
    fn change(&self, name: &str, value: &str) -> Option<Apply> {
        let number = || value.parse::<u64>().ok();
        Some(match name {
            "notify-keyspace-events" => {
                let flags = notify::parse(value)?;
                Box::new(move |s| s.config.notify = flags)
            }
            "min-replicas-to-write" | "min-slaves-to-write" => {
                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| s.config.min_replicas = n)
            }
            "min-replicas-max-lag" | "min-slaves-max-lag" => {
                let n = time(number()?, Duration::from_secs);
                Box::new(move |s| s.config.min_replicas_max_lag = n)
            }
            "sync-replicas" => {
                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| {
                    // Writes made so far were not tracked.
                    if s.sync_needed() == 0 && n > 0 {
                        s.unsynced.cover_all(s.offset());
                    }

                    s.config.sync_replicas = n;
                })
            }
            "group-size" => {
                // Follows from the members.
                if self.group.is_some() {
                    return None;
                }

                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| {
                    // Writes made so far were not tracked.
                    if s.sync_needed() == 0 && n > 1 {
                        s.unsynced.cover_all(s.offset());
                    }

                    s.config.group_size = NonZeroUsize::new(n);
                })
            }
            "sync-timeout" => {
                let n = time(number()?, Duration::from_millis);
                Box::new(move |s| s.config.sync_timeout = n)
            }
            "repl-backlog-size" => {
                let bytes = parse_bytes(value)?;
                Box::new(move |s| {
                    s.config.backlog_size = bytes;

                    if let Some(backlog) = &mut s.backlog {
                        backlog.limit = bytes;
                    }
                })
            }
            "maxmemory" => {
                let bytes = parse_bytes(value)?;
                Box::new(move |s| s.config.max_memory = NonZeroUsize::new(bytes))
            }
            "maxmemory-policy" => {
                let policy: Policy = value.parse().ok()?;
                Box::new(move |s| s.config.policy = policy)
            }
            "activedefrag" => {
                let on = yes_or_no(value)?;
                Box::new(move |s| s.config.defrag = on)
            }
            "import-mode" => {
                let on = yes_or_no(value)?;
                Box::new(move |s| s.config.import_mode = on)
            }
            "protected-mode" => {
                let on = yes_or_no(value)?;
                Box::new(move |s| s.config.protected_mode = on)
            }
            "active-defrag-ignore-bytes" => {
                let bytes = parse_bytes(value).filter(|&n| n > 0)?;
                Box::new(move |s| s.config.defrag_from.bytes = bytes)
            }
            "active-defrag-threshold-lower" => {
                let percent = usize::try_from(number()?).ok().filter(|&n| n <= 1000)?;
                Box::new(move |s| s.config.defrag_from.percent = percent)
            }
            "maxmemory-samples" => {
                let n = eviction::samples(number()?)?;
                Box::new(move |s| s.config.samples = n)
            }
            "maxclients" => {
                let n = usize::try_from(number()?).ok().filter(|&n| n > 0)?;
                Box::new(move |s| s.config.max_clients = n)
            }
            "tracking-table-max-keys" => {
                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| s.config.tracked_keys = NonZeroUsize::new(n))
            }
            "timeout" => {
                let n = time(number()?, Duration::from_secs);
                Box::new(move |s| s.config.idle_timeout = n)
            }
            "proto-max-bulk-len" => {
                let limit = resp::BulkLimit::new(parse_bytes(value)?)?;
                Box::new(move |s| s.config.max_bulk = limit)
            }
            // Of connections from now on, as in Valkey.
            "tcp-keepalive" => {
                let n = number().filter(|&n| n <= i32::MAX as u64)?;
                let n = time(n, Duration::from_secs);
                Box::new(move |s| s.config.tcp_keepalive = n)
            }
            "slowlog-log-slower-than" | "commandlog-execution-slower-than" => {
                let n = limit(value)?.map(Duration::from_micros);
                Box::new(move |s| s.config.slower_than = n)
            }
            "slowlog-max-len" | "commandlog-slow-execution-max-len" => {
                let n = usize::try_from(number()?).ok().filter(|&n| n <= 100_000)?;
                Box::new(move |s| {
                    s.config.slowlog_max = n;
                    s.stats.log(LogKind::Slow).entries.truncate(n);
                })
            }
            "hotkeys-top-k" => {
                let top = usize::try_from(number()?).ok().filter(|&n| n <= 1000)?;
                Box::new(move |s| {
                    s.set_hot_keys(Settings {
                        top,
                        ..s.config.hot_keys
                    });
                })
            }
            "hotkeys-sampling-percentage" => {
                let percent = u8::try_from(number()?).ok();
                let percent = percent.filter(|n| (1..=100).contains(n))?;
                Box::new(move |s| {
                    s.set_hot_keys(Settings {
                        percent,
                        ..s.config.hot_keys
                    });
                })
            }
            "hotkeys-window-seconds" => {
                let seconds = number().filter(|n| (1..=300).contains(n))?;
                Box::new(move |s| {
                    s.set_hot_keys(Settings {
                        window: Duration::from_secs(seconds),
                        ..s.config.hot_keys
                    });
                })
            }
            "commandlog-request-larger-than" => {
                let n = limit(value)?;
                Box::new(move |s| s.config.request_larger_than = n)
            }
            "commandlog-reply-larger-than" => {
                let n = limit(value)?;
                Box::new(move |s| s.config.reply_larger_than = n)
            }
            "commandlog-large-request-max-len" => {
                let n = usize::try_from(number()?).ok().filter(|&n| n <= 100_000)?;
                Box::new(move |s| {
                    s.config.large_request_max = n;
                    s.stats.log(LogKind::LargeRequest).entries.truncate(n);
                })
            }
            "commandlog-large-reply-max-len" => {
                let n = usize::try_from(number()?).ok().filter(|&n| n <= 100_000)?;
                Box::new(move |s| {
                    s.config.large_reply_max = n;
                    s.stats.log(LogKind::LargeReply).entries.truncate(n);
                })
            }
            "latency-monitor-threshold" => {
                let n = time(number()?, Duration::from_millis);
                Box::new(move |s| s.config.latency_threshold = n)
            }
            "requirepass" => {
                let password = value.to_string();
                Box::new(move |s| {
                    s.acl.set_default_password(&password);
                    // `ACL LOAD` applies it again.
                    s.config.password = Some(password).filter(|p| !p.is_empty());
                })
            }
            "appendfsync" => {
                let fsync = value.parse().ok()?;
                Box::new(move |s| {
                    s.config.log.policy = fsync;

                    if let Some(aof) = &mut s.aof {
                        aof.set_policy(fsync);
                    }
                })
            }
            "auto-aof-rewrite-min-size" => {
                let n = parse_bytes(value)? as u64;
                Box::new(move |s| {
                    s.config.log.auto.min_size = n;

                    if let Some(aof) = &mut s.aof {
                        aof.auto.min_size = n;
                    }
                })
            }
            "auto-aof-rewrite-percentage" => {
                let n = number()?;
                Box::new(move |s| {
                    s.config.log.auto.percentage = n;

                    if let Some(aof) = &mut s.aof {
                        aof.auto.percentage = n;
                    }
                })
            }
            _ => return None,
        })
    }

    /// `CONFIG`
    pub(super) fn config_command(&mut self, args: &[Bytes]) -> Reply {
        let (sub, rest) = subcommand(args);

        match (sub.as_slice(), rest) {
            (b"GET", patterns) if !patterns.is_empty() => Reply::Array(
                self.parameters()
                    .into_iter()
                    .filter(|(name, ..)| asked(patterns, name))
                    .flat_map(|(name, _, value)| [bulk(name), bulk(value)])
                    .collect(),
            ),
            (b"INFO", patterns) if !patterns.is_empty() => {
                let mut found = self.parameters();
                found.retain(|(name, ..)| asked(patterns, name));
                found.sort_by_key(|&(name, ..)| name);
                let fixed = |name: &str| match name {
                    "appendfilename" | "bind" | "cluster-databases" | "databases" | "dir"
                    | "port" | "save" => true,
                    // Follows from the members.
                    "group-size" => self.group.is_some(),
                    _ => false,
                };
                let all = found.into_iter();
                Reply::Array(
                    all.map(|(name, kind, _)| describe(name, kind, fixed(name)))
                        .collect(),
                )
            }
            (b"SET", pairs) if !pairs.is_empty() && pairs.len() % 2 == 0 => {
                let mut changes = Vec::new();
                let mut log_on = None;

                // All or nothing.
                for pair in pairs.chunks(2) {
                    let name = text(&pair[0]).to_ascii_lowercase();

                    // Apart from the rest, as it can fail.
                    if name == "appendonly" {
                        log_on = match text(&pair[1]).to_ascii_lowercase().as_str() {
                            "yes" => Some(true),
                            "no" => Some(false),
                            _ => return error("ERR CONFIG SET failed for 'appendonly'"),
                        };

                        continue;
                    }

                    match self.change(&name, &text(&pair[1])) {
                        Some(change) => changes.push(change),
                        None => return error(format!("ERR CONFIG SET failed for '{name}'")),
                    }
                }

                let switched = match log_on {
                    Some(true) => self.enable_aof(),
                    Some(false) => self.disable_aof(),
                    None => Ok(()),
                };

                if let Err(why) = switched {
                    return error(format!("ERR CONFIG SET failed for 'appendonly': {why}"));
                }

                changes.into_iter().for_each(|change| change(self));
                Reply::ok()
            }
            (b"REWRITE", []) => self.rewrite_config(),
            (b"RESETSTAT", []) => {
                self.stats.reset();

                for index in DbIndex::all() {
                    self.dbs[index].expired = 0;
                    self.dbs[index].lookups = Lookups::default();
                }

                Reply::ok()
            }
            _ => error("ERR CONFIG takes GET, SET, INFO, REWRITE or RESETSTAT"),
        }
    }
}
