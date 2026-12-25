//! `CONFIG`. Changes last until restart, and paths cannot be changed from the
//! network.

use super::{Store, bulk, error, subcommand, text};
use crate::db::Bytes;
use crate::eviction::Policy;
use crate::glob::matches;
use crate::resp::Reply;
use crate::server::notify;

type Change = Box<dyn FnOnce(&mut Store)>;

/// `123`, `10kb`, `100mb` or `2gb`.
pub fn parse_bytes(text: &str) -> Option<usize> {
    let lower = text.to_ascii_lowercase();
    let (number, unit) = [("kb", 1 << 10), ("mb", 1 << 20), ("gb", 1 << 30)]
        .iter()
        .find_map(|&(suffix, unit)| Some((lower.strip_suffix(suffix)?, unit)))
        .unwrap_or((&lower, 1));
    number.parse::<usize>().ok()?.checked_mul(unit)
}

impl Store {
    fn parameters(&self) -> Vec<(&'static str, String)> {
        let c = &self.config;
        let mut out = vec![
            ("maxmemory", c.max_memory.to_string()),
            ("maxmemory-policy", c.policy.name().to_string()),
            ("maxclients", c.max_clients.to_string()),
            ("timeout", c.idle_timeout.to_string()),
            ("slowlog-log-slower-than", c.slower_than.to_string()),
            ("slowlog-max-len", c.slowlog_max.to_string()),
            ("notify-keyspace-events", notify::describe(c.notify)),
            ("save", String::new()),
            ("min-replicas-to-write", c.min_replicas.to_string()),
            ("min-replicas-max-lag", c.min_replicas_max_lag.to_string()),
            ("sync-replicas", c.sync_replicas.to_string()),
            ("repl-backlog-size", c.backlog_size.to_string()),
            ("sync-timeout", c.sync_timeout.to_string()),
            ("group-size", c.group_size.to_string()),
            (
                "appendonly",
                if self.aof.is_some() { "yes" } else { "no" }.into(),
            ),
        ];

        if let Some(aof) = &self.aof {
            out.extend([
                ("appendfsync", aof.policy().name().to_string()),
                ("auto-aof-rewrite-min-size", aof.auto.min_size.to_string()),
                (
                    "auto-aof-rewrite-percentage",
                    aof.auto.percentage.to_string(),
                ),
            ]);
        }

        out
    }

    /// Checks one setting, returning what applies it.
    fn change(&self, name: &str, value: &str) -> Option<Change> {
        let number = || value.parse::<u64>().ok();
        let has_aof = self.aof.is_some();
        Some(match name {
            "notify-keyspace-events" => {
                let flags = notify::parse(value)?;
                Box::new(move |s| s.config.notify = flags)
            }
            "min-replicas-to-write" => {
                let n = usize::try_from(number()?).ok()?;
                Box::new(move |s| s.config.min_replicas = n)
            }
            "min-replicas-max-lag" => {
                let n = number()?;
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

                    s.config.group_size = n;
                })
            }
            "sync-timeout" => {
                let n = number()?;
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
                Box::new(move |s| s.config.max_memory = bytes)
            }
            "maxmemory-policy" => {
                let policy: Policy = value.parse().ok()?;
                Box::new(move |s| s.config.policy = policy)
            }
            "maxclients" => {
                let n = usize::try_from(number()?).ok().filter(|&n| n > 0)?;
                Box::new(move |s| s.config.max_clients = n)
            }
            "timeout" => {
                let n = number()?;
                Box::new(move |s| s.config.idle_timeout = n)
            }
            "slowlog-log-slower-than" => {
                let n: i64 = value.parse().ok()?;
                Box::new(move |s| s.config.slower_than = n)
            }
            "slowlog-max-len" => {
                let n = usize::try_from(number()?).ok().filter(|&n| n <= 100_000)?;
                Box::new(move |s| {
                    s.config.slowlog_max = n;
                    s.stats.slow.truncate(n);
                })
            }
            "requirepass" => {
                let password = value.to_string();
                Box::new(move |s| s.acl.set_default_password(&password))
            }
            "appendfsync" if has_aof => {
                let fsync = value.parse().ok()?;
                Box::new(move |s| {
                    if let Some(aof) = &mut s.aof {
                        aof.set_policy(fsync);
                    }
                })
            }
            "auto-aof-rewrite-min-size" if has_aof => {
                let n = parse_bytes(value)? as u64;
                Box::new(move |s| {
                    if let Some(aof) = &mut s.aof {
                        aof.auto.min_size = n;
                    }
                })
            }
            "auto-aof-rewrite-percentage" if has_aof => {
                let n = number()?;
                Box::new(move |s| {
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
                    .filter(|(name, _)| {
                        patterns
                            .iter()
                            .any(|p| matches(&p.to_ascii_lowercase(), name.as_bytes()))
                    })
                    .flat_map(|(name, value)| [bulk(name), bulk(value)])
                    .collect(),
            ),
            (b"SET", pairs) if !pairs.is_empty() && pairs.len() % 2 == 0 => {
                let mut changes = Vec::new();

                // All or nothing.
                for pair in pairs.chunks(2) {
                    let name = text(&pair[0]).to_ascii_lowercase();

                    match self.change(&name, &text(&pair[1])) {
                        Some(change) => changes.push(change),
                        None => return error(format!("ERR CONFIG SET failed for '{name}'")),
                    }
                }

                changes.into_iter().for_each(|change| change(self));
                Reply::ok()
            }
            (b"RESETSTAT", []) => {
                self.stats.reset();
                Reply::ok()
            }
            _ => error("ERR CONFIG takes GET, SET or RESETSTAT"),
        }
    }
}
