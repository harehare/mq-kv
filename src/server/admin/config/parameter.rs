//! The settings `CONFIG` knows that are not simply told of. Each says what it
//! takes, what it is now and how it changes, so that the compiler sees to it
//! that none is without one of these.

use crate::server::ClientMemory;
use std::num::NonZeroUsize;
use std::time::Duration;

use super::{Apply, Kind, parse_bytes};
use crate::db::DbIndex;
use crate::eviction::{self, Policy};
use crate::resp;
use crate::server::Store;
use crate::server::hotkeys::Settings;
use crate::server::notify;
use crate::stats::LogKind;

/// Most that a number which may also be -1 goes up to.
const MOST: i128 = i64::MAX as i128;
/// Any number that is not negative.
const ANY: Kind = Kind::Number(0, u64::MAX as i128);
const DATABASES: i128 = DbIndex::COUNT as i128;
/// Most entries a log of commands keeps.
const LOG_ENTRIES: usize = 100_000;

/// Makes the list of settings, so that there is none that the list leaves out.
macro_rules! parameters {
    ($($variant:ident => $name:literal,)*) => {
        /// A setting. Older names of one are settings of their own.
        #[derive(Debug, Clone, Copy, PartialEq)]
        pub(super) enum Parameter {
            $($variant,)*
        }

        impl Parameter {
            /// In the order `CONFIG GET` tells of them.
            pub(super) const ALL: &[Self] = &[$(Self::$variant,)*];

            pub(super) fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $name,)*
                }
            }
        }
    };
}

parameters! {
    Maxmemory => "maxmemory",
    MaxmemoryPolicy => "maxmemory-policy",
    MaxmemorySamples => "maxmemory-samples",
    Activedefrag => "activedefrag",
    ActiveDefragIgnoreBytes => "active-defrag-ignore-bytes",
    ActiveDefragThresholdLower => "active-defrag-threshold-lower",
    Maxclients => "maxclients",
    MaxmemoryClients => "maxmemory-clients",
    TrackingTableMaxKeys => "tracking-table-max-keys",
    Timeout => "timeout",
    ProtoMaxBulkLen => "proto-max-bulk-len",
    TcpKeepalive => "tcp-keepalive",
    ShutdownTimeout => "shutdown-timeout",
    ReplTimeout => "repl-timeout",
    SlowlogLogSlowerThan => "slowlog-log-slower-than",
    SlowlogMaxLen => "slowlog-max-len",
    HotkeysTopK => "hotkeys-top-k",
    HotkeysSamplingPercentage => "hotkeys-sampling-percentage",
    HotkeysWindowSeconds => "hotkeys-window-seconds",
    CommandlogExecutionSlowerThan => "commandlog-execution-slower-than",
    CommandlogSlowExecutionMaxLen => "commandlog-slow-execution-max-len",
    CommandlogRequestLargerThan => "commandlog-request-larger-than",
    CommandlogLargeRequestMaxLen => "commandlog-large-request-max-len",
    CommandlogReplyLargerThan => "commandlog-reply-larger-than",
    CommandlogLargeReplyMaxLen => "commandlog-large-reply-max-len",
    LatencyMonitorThreshold => "latency-monitor-threshold",
    NotifyKeyspaceEvents => "notify-keyspace-events",
    Save => "save",
    ImportMode => "import-mode",
    ProtectedMode => "protected-mode",
    Databases => "databases",
    ClusterDatabases => "cluster-databases",
    MinReplicasToWrite => "min-replicas-to-write",
    MinReplicasMaxLag => "min-replicas-max-lag",
    MinSlavesToWrite => "min-slaves-to-write",
    MinSlavesMaxLag => "min-slaves-max-lag",
    SyncReplicas => "sync-replicas",
    ReplBacklogSize => "repl-backlog-size",
    SyncTimeout => "sync-timeout",
    GroupSize => "group-size",
    Bind => "bind",
    Port => "port",
    Appendfilename => "appendfilename",
    Dir => "dir",
    Appendonly => "appendonly",
    Appendfsync => "appendfsync",
    AutoAofRewriteMinSize => "auto-aof-rewrite-min-size",
    AutoAofRewritePercentage => "auto-aof-rewrite-percentage",
    Requirepass => "requirepass",
}

impl Parameter {
    pub(super) fn named(name: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|p| p.name() == name)
    }

    pub(super) fn kind(self) -> Kind {
        match self {
            Self::Activedefrag | Self::ImportMode | Self::ProtectedMode | Self::Appendonly => {
                Kind::Bool
            }
            Self::MaxmemoryPolicy => Kind::Policy,
            Self::Appendfsync => Kind::Fsync,
            Self::NotifyKeyspaceEvents
            | Self::Save
            | Self::Bind
            | Self::Port
            | Self::Appendfilename
            | Self::Dir
            | Self::Requirepass
            | Self::MaxmemoryClients => Kind::Special,
            Self::MaxmemorySamples => Kind::Number(1, 64),
            Self::ActiveDefragIgnoreBytes => Kind::Number(1, MOST),
            Self::ActiveDefragThresholdLower => Kind::Number(0, 1000),
            Self::Maxclients => Kind::Number(1, u64::MAX as i128),
            Self::ProtoMaxBulkLen => Kind::Number(
                resp::BulkLimit::MIN.get() as i128,
                resp::BulkLimit::MAX.get() as i128,
            ),
            Self::TcpKeepalive => Kind::Number(0, i32::MAX.into()),
            // More than the time between two `PING`s.
            Self::ReplTimeout => Kind::Number(2, i32::MAX.into()),
            Self::SlowlogLogSlowerThan
            | Self::CommandlogExecutionSlowerThan
            | Self::CommandlogRequestLargerThan
            | Self::CommandlogReplyLargerThan => Kind::Number(-1, MOST),
            Self::SlowlogMaxLen
            | Self::CommandlogSlowExecutionMaxLen
            | Self::CommandlogLargeRequestMaxLen
            | Self::CommandlogLargeReplyMaxLen => Kind::Number(0, LOG_ENTRIES as i128),
            Self::HotkeysTopK => Kind::Number(0, 1000),
            Self::HotkeysSamplingPercentage => Kind::Number(1, 100),
            Self::HotkeysWindowSeconds => Kind::Number(1, 300),
            Self::Databases => Kind::Number(DATABASES, DATABASES),
            // A cluster has database 0 alone.
            Self::ClusterDatabases => Kind::Number(1, 1),
            Self::Maxmemory
            | Self::TrackingTableMaxKeys
            | Self::Timeout
            | Self::ShutdownTimeout
            | Self::LatencyMonitorThreshold
            | Self::MinReplicasToWrite
            | Self::MinReplicasMaxLag
            | Self::MinSlavesToWrite
            | Self::MinSlavesMaxLag
            | Self::SyncReplicas
            | Self::ReplBacklogSize
            | Self::SyncTimeout
            | Self::GroupSize
            | Self::AutoAofRewriteMinSize
            | Self::AutoAofRewritePercentage => ANY,
        }
    }

    /// What it is now, or nothing for one that is not told of.
    pub(super) fn value(self, store: &Store) -> Option<String> {
        let c = &store.config;
        // Of the log there is, or of the one that may be turned on.
        let log = || match &store.aof {
            Some(aof) => (aof.policy(), aof.auto),
            None => (c.log.policy, c.log.auto),
        };

        Some(match self {
            Self::Maxmemory => size(c.max_memory),
            Self::MaxmemoryPolicy => c.policy.name().to_string(),
            Self::MaxmemorySamples => c.samples.to_string(),
            Self::Activedefrag => yes_or_no(c.defrag),
            Self::ActiveDefragIgnoreBytes => c.defrag_from.bytes.to_string(),
            Self::ActiveDefragThresholdLower => c.defrag_from.percent.to_string(),
            Self::Maxclients => c.max_clients.to_string(),
            Self::MaxmemoryClients => c.client_memory.to_string(),
            Self::TrackingTableMaxKeys => size(c.tracked_keys),
            Self::Timeout => seconds(c.idle_timeout),
            Self::ProtoMaxBulkLen => c.max_bulk.get().to_string(),
            Self::TcpKeepalive => seconds(c.tcp_keepalive),
            Self::ShutdownTimeout => seconds(c.shutdown_timeout),
            Self::ReplTimeout => c.repl_timeout.as_secs().to_string(),
            Self::SlowlogLogSlowerThan | Self::CommandlogExecutionSlowerThan => {
                micros(c.slower_than)
            }
            Self::SlowlogMaxLen | Self::CommandlogSlowExecutionMaxLen => c.slowlog_max.to_string(),
            Self::HotkeysTopK => c.hot_keys.top.to_string(),
            Self::HotkeysSamplingPercentage => c.hot_keys.percent.to_string(),
            Self::HotkeysWindowSeconds => seconds(Some(c.hot_keys.window)),
            Self::CommandlogRequestLargerThan => signed(c.request_larger_than),
            Self::CommandlogLargeRequestMaxLen => c.large_request_max.to_string(),
            Self::CommandlogReplyLargerThan => signed(c.reply_larger_than),
            Self::CommandlogLargeReplyMaxLen => c.large_reply_max.to_string(),
            Self::LatencyMonitorThreshold => millis(c.latency_threshold),
            Self::NotifyKeyspaceEvents => notify::describe(c.notify),
            Self::Save => String::new(),
            Self::ImportMode => yes_or_no(c.import_mode),
            Self::ProtectedMode => yes_or_no(c.protected_mode),
            Self::Databases => DbIndex::COUNT.to_string(),
            Self::ClusterDatabases => "1".into(),
            Self::MinReplicasToWrite | Self::MinSlavesToWrite => c.min_replicas.to_string(),
            Self::MinReplicasMaxLag | Self::MinSlavesMaxLag => seconds(c.min_replicas_max_lag),
            Self::SyncReplicas => c.sync_replicas.to_string(),
            Self::ReplBacklogSize => c.backlog_size.to_string(),
            Self::SyncTimeout => millis(c.sync_timeout),
            Self::GroupSize => size(c.group_size),
            Self::Bind => c.bind.clone(),
            Self::Port => store.port.map_or(String::new(), |p| p.to_string()),
            Self::Appendfilename => c
                .log
                .path
                .file_name()
                .map_or(String::new(), |n| n.to_string_lossy().into_owned()),
            Self::Dir => std::env::current_dir().map_or(String::new(), |d| d.display().to_string()),
            Self::Appendonly => yes_or_no(store.aof.is_some()),
            Self::Appendfsync => log().0.name().to_string(),
            Self::AutoAofRewriteMinSize => log().1.min_size.to_string(),
            Self::AutoAofRewritePercentage => log().1.percentage.to_string(),
            Self::Requirepass => return None,
        })
    }

    /// Whether it cannot change while the server runs.
    pub(super) fn is_immutable(self, store: &Store) -> bool {
        match self {
            // Follows from the members.
            Self::GroupSize => store.group.is_some(),
            Self::Save | Self::Databases | Self::ClusterDatabases => true,
            _ => self.is_of_the_start(),
        }
    }

    /// Whether it is set as the server starts and then stays, so that `CONFIG
    /// REWRITE` leaves its lines be.
    pub(super) fn is_of_the_start(self) -> bool {
        matches!(
            self,
            Self::Appendfilename | Self::Bind | Self::Dir | Self::Port
        )
    }

    /// Checks `value`, returning what applies it.
    pub(super) fn change(self, store: &Store, value: &str) -> Option<Apply> {
        let number = || value.parse::<u64>().ok();

        Some(match self {
            Self::NotifyKeyspaceEvents => {
                let flags = notify::parse(value)?;
                Box::new(move |s| s.config.notify = flags)
            }
            Self::MinReplicasToWrite | Self::MinSlavesToWrite => {
                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| s.config.min_replicas = n)
            }
            Self::MinReplicasMaxLag | Self::MinSlavesMaxLag => {
                let n = time(number()?, Duration::from_secs);
                Box::new(move |s| s.config.min_replicas_max_lag = n)
            }
            Self::SyncReplicas => {
                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| {
                    // Writes made so far were not tracked.
                    if s.sync_needed() == 0 && n > 0 {
                        s.unsynced.cover_all(s.offset());
                    }

                    s.config.sync_replicas = n;
                })
            }
            Self::GroupSize => {
                // Follows from the members.
                if store.group.is_some() {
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
            Self::SyncTimeout => {
                let n = time(number()?, Duration::from_millis);
                Box::new(move |s| s.config.sync_timeout = n)
            }
            Self::ReplBacklogSize => {
                let bytes = parse_bytes(value)?;
                Box::new(move |s| {
                    s.config.backlog_size = bytes;

                    if let Some(backlog) = &mut s.backlog {
                        backlog.limit = bytes;
                    }
                })
            }
            Self::MaxmemoryClients => {
                let limit = ClientMemory::parse(value)?;
                Box::new(move |s| s.config.client_memory = limit)
            }
            Self::Maxmemory => {
                let bytes = parse_bytes(value)?;
                Box::new(move |s| s.config.max_memory = NonZeroUsize::new(bytes))
            }
            Self::MaxmemoryPolicy => {
                let policy: Policy = value.parse().ok()?;
                Box::new(move |s| s.config.policy = policy)
            }
            Self::Activedefrag => {
                let on = parse_yes_or_no(value)?;
                Box::new(move |s| s.config.defrag = on)
            }
            Self::ImportMode => {
                let on = parse_yes_or_no(value)?;
                Box::new(move |s| s.config.import_mode = on)
            }
            Self::ProtectedMode => {
                let on = parse_yes_or_no(value)?;
                Box::new(move |s| s.config.protected_mode = on)
            }
            Self::ActiveDefragIgnoreBytes => {
                let bytes = parse_bytes(value).filter(|&n| n > 0)?;
                Box::new(move |s| s.config.defrag_from.bytes = bytes)
            }
            Self::ActiveDefragThresholdLower => {
                let percent = usize::try_from(number()?).ok().filter(|&n| n <= 1000)?;
                Box::new(move |s| s.config.defrag_from.percent = percent)
            }
            Self::MaxmemorySamples => {
                let n = eviction::samples(number()?)?;
                Box::new(move |s| s.config.samples = n)
            }
            Self::Maxclients => {
                let n = usize::try_from(number()?).ok().filter(|&n| n > 0)?;
                Box::new(move |s| s.config.max_clients = n)
            }
            Self::TrackingTableMaxKeys => {
                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| s.config.tracked_keys = NonZeroUsize::new(n))
            }
            Self::Timeout => {
                let n = time(number()?, Duration::from_secs);
                Box::new(move |s| s.config.idle_timeout = n)
            }
            Self::ProtoMaxBulkLen => {
                let limit = resp::BulkLimit::new(parse_bytes(value)?)?;
                Box::new(move |s| s.config.max_bulk = limit)
            }
            // Of connections from now on, as in Valkey.
            Self::ReplTimeout => {
                let n = Duration::from_secs(number().filter(|&n| (2..=i32::MAX as u64).contains(&n))?);
                Box::new(move |s| s.config.repl_timeout = n)
            }
            Self::ShutdownTimeout => {
                let n = time(number()?, Duration::from_secs);
                Box::new(move |s| s.config.shutdown_timeout = n)
            }
            Self::TcpKeepalive => {
                let n = number().filter(|&n| n <= i32::MAX as u64)?;
                let n = time(n, Duration::from_secs);
                Box::new(move |s| s.config.tcp_keepalive = n)
            }
            Self::SlowlogLogSlowerThan | Self::CommandlogExecutionSlowerThan => {
                let n = limit(value)?.map(Duration::from_micros);
                Box::new(move |s| s.config.slower_than = n)
            }
            Self::SlowlogMaxLen | Self::CommandlogSlowExecutionMaxLen => {
                let n = usize::try_from(number()?).ok().filter(|&n| n <= LOG_ENTRIES)?;
                Box::new(move |s| {
                    s.config.slowlog_max = n;
                    s.stats.log(LogKind::Slow).entries.truncate(n);
                })
            }
            Self::HotkeysTopK => {
                let top = usize::try_from(number()?).ok().filter(|&n| n <= 1000)?;
                Box::new(move |s| {
                    s.set_hot_keys(Settings {
                        top,
                        ..s.config.hot_keys
                    });
                })
            }
            Self::HotkeysSamplingPercentage => {
                let percent = u8::try_from(number()?).ok();
                let percent = percent.filter(|n| (1..=100).contains(n))?;
                Box::new(move |s| {
                    s.set_hot_keys(Settings {
                        percent,
                        ..s.config.hot_keys
                    });
                })
            }
            Self::HotkeysWindowSeconds => {
                let seconds = number().filter(|n| (1..=300).contains(n))?;
                Box::new(move |s| {
                    s.set_hot_keys(Settings {
                        window: Duration::from_secs(seconds),
                        ..s.config.hot_keys
                    });
                })
            }
            Self::CommandlogRequestLargerThan => {
                let n = limit(value)?;
                Box::new(move |s| s.config.request_larger_than = n)
            }
            Self::CommandlogReplyLargerThan => {
                let n = limit(value)?;
                Box::new(move |s| s.config.reply_larger_than = n)
            }
            Self::CommandlogLargeRequestMaxLen => {
                let n = usize::try_from(number()?).ok().filter(|&n| n <= LOG_ENTRIES)?;
                Box::new(move |s| {
                    s.config.large_request_max = n;
                    s.stats.log(LogKind::LargeRequest).entries.truncate(n);
                })
            }
            Self::CommandlogLargeReplyMaxLen => {
                let n = usize::try_from(number()?).ok().filter(|&n| n <= LOG_ENTRIES)?;
                Box::new(move |s| {
                    s.config.large_reply_max = n;
                    s.stats.log(LogKind::LargeReply).entries.truncate(n);
                })
            }
            Self::LatencyMonitorThreshold => {
                let n = time(number()?, Duration::from_millis);
                Box::new(move |s| s.config.latency_threshold = n)
            }
            Self::Requirepass => {
                let password = value.to_string();
                Box::new(move |s| {
                    s.acl.set_default_password(&password);
                    // `ACL LOAD` applies it again.
                    s.config.password = Some(password).filter(|p| !p.is_empty());
                })
            }
            Self::Appendfsync => {
                let fsync = value.parse().ok()?;
                Box::new(move |s| {
                    s.config.log.policy = fsync;

                    if let Some(aof) = &mut s.aof {
                        aof.set_policy(fsync);
                    }
                })
            }
            Self::AutoAofRewriteMinSize => {
                let n = parse_bytes(value)? as u64;
                Box::new(move |s| {
                    s.config.log.auto.min_size = n;

                    if let Some(aof) = &mut s.aof {
                        aof.auto.min_size = n;
                    }
                })
            }
            Self::AutoAofRewritePercentage => {
                let n = number()?;
                Box::new(move |s| {
                    s.config.log.auto.percentage = n;

                    if let Some(aof) = &mut s.aof {
                        aof.auto.percentage = n;
                    }
                })
            }
            // It can fail, so `CONFIG SET` sees to it apart from the rest.
            Self::Appendonly
            // Only told of.
            | Self::Save
            | Self::Databases
            | Self::ClusterDatabases
            | Self::Bind
            | Self::Port
            | Self::Appendfilename
            | Self::Dir => return None,
        })
    }
}

// How `CONFIG` spells values.

fn yes_or_no(on: bool) -> String {
    if on { "yes" } else { "no" }.into()
}

fn parse_yes_or_no(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "yes" => Some(true),
        "no" => Some(false),
        _ => None,
    }
}

fn size(n: Option<NonZeroUsize>) -> String {
    n.map_or(0, NonZeroUsize::get).to_string()
}

fn seconds(time: Option<Duration>) -> String {
    time.map_or(0, |d| d.as_secs()).to_string()
}

fn millis(time: Option<Duration>) -> String {
    time.map_or(0, |d| d.as_millis()).to_string()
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
