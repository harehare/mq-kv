//! `INFO`.

use crate::db::Db;
use crate::server::event_loop::CRON_PERIOD;
use std::fmt::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

use super::Store;
use crate::aof::Aof;
use crate::db::now_ms;
use crate::eviction::Policy;
use crate::resp::Reply;

/// A number of bytes, short enough to read.
fn human(bytes: usize) -> String {
    const UNITS: [&str; 5] = ["K", "M", "G", "T", "P"];
    let mut n = bytes as f64;
    let mut name = "B";

    for unit in UNITS {
        if n < 1024.0 {
            break;
        }

        n /= 1024.0;
        name = unit;
    }

    if name == "B" {
        format!("{bytes}B")
    } else {
        format!("{n:.2}{name}")
    }
}

/// Whose time on the processor.
#[derive(Clone, Copy)]
enum Of {
    Itself,
    Children,
}

/// In seconds.
#[derive(Default)]
struct CpuTime {
    system: f64,
    user: f64,
}

#[cfg(unix)]
#[allow(unsafe_code)]
fn cpu_seconds(of: Of) -> CpuTime {
    let who = match of {
        Of::Itself => libc::RUSAGE_SELF,
        Of::Children => libc::RUSAGE_CHILDREN,
    };
    // SAFETY: all zeros is a `rusage`, which the call then fills in.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a `rusage` that may be written to.
    if unsafe { libc::getrusage(who, &raw mut usage) } != 0 {
        return CpuTime::default();
    }
    let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    CpuTime {
        system: seconds(usage.ru_stime),
        user: seconds(usage.ru_utime),
    }
}

#[cfg(not(unix))]
fn cpu_seconds(_: Of) -> CpuTime {
    CpuTime::default()
}

/// As `INFO` tells how often what is due is seen to.
const HZ: u128 = 1000 / CRON_PERIOD.as_millis();

/// How many keys that expire are asked for the time they have left.
const TTL_SAMPLES: u64 = 20;

/// The time keys that expire have left, on average, in ms: judged from a few,
/// so that asking does not hold up clients.
fn average_ttl(db: &Db, now: u64) -> u64 {
    // Far apart, however many keys there are.
    let left = (0..TTL_SAMPLES).filter_map(|n| {
        let key = db.random_expiring(n.wrapping_mul(0x9E37_79B9_7F4A_7C15))?;
        Some(db.expiry(key)?.get().saturating_sub(now))
    });
    let (sum, seen) = left.fold((0_u64, 0), |(sum, seen), ms| {
        (sum.saturating_add(ms), seen + 1)
    });
    sum.checked_div(seen).unwrap_or(0)
}

impl Store {
    fn server_info(&self) -> String {
        let uptime = now_ms().saturating_sub(self.stats.started) / 1000;
        format!(
            "redis_version:7.2.0\r\nmq_kv_version:{}\r\nredis_mode:standalone\r\n\
             os:{} {}\r\narch_bits:{}\r\nprocess_id:{}\r\ntcp_port:{}\r\n\
             uptime_in_seconds:{uptime}\r\nuptime_in_days:{}\r\nrun_id:{}\r\n\
             server_time_usec:{}\r\nexecutable:{}\r\nconfig_file:{}\r\nhz:{HZ}\r\nconfigured_hz:{HZ}\r\n",
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH,
            usize::BITS,
            std::process::id(),
            self.port.unwrap_or(0),
            uptime / 86_400,
            self.run_id,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |t| t.as_micros()),
            std::env::current_exe().map_or(String::new(), |p| p.display().to_string()),
            self.config_file_path()
        )
    }

    fn clients_info(&self) -> String {
        format!(
            "connected_clients:{}\r\nmaxclients:{}\r\nblocked_clients:{}\r\n\
             tracking_clients:{}\r\npubsub_clients:{}\r\nwatching_clients:{}\r\n\
             total_blocking_keys:{}\r\n",
            self.sessions.len() - self.replicas.len(),
            self.config.max_clients,
            self.sessions
                .values()
                .filter(|s| s.blocked.is_some())
                .count(),
            self.tracking.clients(),
            self.sessions
                .values()
                .filter(|s| s.subscriptions.count() + s.subscriptions.shards.len() > 0)
                .count(),
            self.sessions
                .values()
                .filter(|s| !s.watch.keys.is_empty())
                .count(),
            self.blocking.keys(),
        )
    }

    fn memory_info(&self) -> String {
        let (used, max) = (
            self.used_memory(),
            self.config.max_memory.map_or(0, |n| n.get()),
        );
        let peak = self.stats.peak_memory.max(used);
        let resident = crate::memory::resident().unwrap_or(0);
        let ratio = resident as f64 / crate::memory::used().max(1) as f64;
        format!(
            "used_memory:{used}\r\nused_memory_human:{}\r\n\
             used_memory_rss:{resident}\r\nused_memory_rss_human:{}\r\n\
             mem_fragmentation_ratio:{ratio:.2}\r\nactive_defrag_running:{}\r\n\
             active_defrag_key_hits:{}\r\nused_memory_peak:{peak}\r\n\
             used_memory_peak_human:{}\r\nmaxmemory:{max}\r\nmaxmemory_human:{}\r\n\
             maxmemory_policy:{}\r\nused_memory_peak_perc:{:.2}%\r\nmem_clients_normal:{}\r\n\
             mem_aof_buffer:{}\r\nmem_replication_backlog:{}\r\n",
            human(used),
            human(resident),
            u8::from(self.defrag.is_running()),
            self.defrag.moved,
            human(peak),
            human(max),
            self.config.policy.name(),
            used as f64 * 100.0 / peak.max(1) as f64,
            self.client_bytes + self.pubsub.pending_bytes(),
            self.aof.as_ref().map_or(0, Aof::buffered),
            self.backlog.as_ref().map_or(0, |b| b.size()),
        )
    }

    /// `MEMORY DOCTOR`: what stands out, and what can be done about it.
    pub(in crate::server) fn memory_report(&self) -> String {
        const MB: usize = 1024 * 1024;

        let (used, all) = (self.used_memory(), crate::memory::used());
        let peak = self.stats.peak_memory.max(used);
        let resident = crate::memory::resident().unwrap_or(0);
        let clients = self.client_bytes + self.pubsub.pending_bytes();
        let mut found = Vec::new();

        if let Some(max) = self.config.max_memory
            && used > max.get() / 10 * 9
            && self.config.policy == Policy::NoEviction
        {
            found.push(format!(
                "Nearly full: {} of {} are used, and maxmemory-policy is noeviction, so \
                 writes are about to be refused. Raise maxmemory, or choose a policy.",
                human(used),
                human(max.get())
            ));
        }

        // The rest is about what matters only once there is something.
        if resident > all.saturating_add(10 * MB) && resident > all / 10 * 14 {
            let mut text = format!(
                "Freed but kept: {} are in use, and the system has given {}.",
                human(all),
                human(resident)
            );

            if peak > used / 2 * 3 {
                text.push_str(&format!(" At its peak {} were used.", human(peak)));
            }

            text.push_str(
                " It is used again when data comes in. MEMORY PURGE gives back what it can, \
                 but not pages that still hold something; those need activedefrag, or a restart.",
            );
            found.push(text);
        }

        let connected = self.sessions.len().max(1);

        if clients > 10 * MB && clients / connected > 200 * 1024 {
            found.push(format!(
                "Large client buffers: {} for {connected} clients. Some may ask for more than \
                 they read; see tot-mem in CLIENT LIST.",
                human(clients)
            ));
        }

        let replicas: usize = self.replicas.values().map(|r| r.stream.capacity()).sum();

        if replicas > 10 * MB {
            found.push(format!(
                "Slow replicas: {} wait to be sent to them.",
                human(replicas)
            ));
        }

        if found.is_empty() {
            return "Nothing stands out in the use of memory.".into();
        }

        found.join("\n")
    }

    /// `MEMORY STATS`: what is known here, under the names Valkey has for it.
    pub(in crate::server) fn memory_stats(&self) -> Reply {
        let keys: usize = self.dbs.iter().map(|(_, db)| db.dict.len()).sum();
        let (all, data) = (crate::memory::used(), self.used_memory());
        let peak = self.stats.peak_memory.max(data);
        let parts = [
            ("total.allocated", all),
            (
                "replication.backlog",
                self.backlog.as_ref().map_or(0, |b| b.size()),
            ),
            (
                "replicas.repl.buffer",
                self.replicas.values().map(|r| r.stream.capacity()).sum(),
            ),
            (
                "clients.normal",
                self.client_bytes + self.pubsub.pending_bytes(),
            ),
            ("aof.buffer", self.aof.as_ref().map_or(0, Aof::buffered)),
            ("keys.count", keys),
            ("keys.bytes-per-key", data.checked_div(keys).unwrap_or(0)),
            ("dataset.bytes", data),
            ("peak.allocated", peak),
        ];
        let share = |n: usize, of: usize| n as f64 * 100.0 / of.max(1) as f64;
        let shares = [
            ("dataset.percentage", share(data, all)),
            ("peak.percentage", share(data, peak)),
        ];
        let numbers = parts.map(|(name, n)| [Reply::Bulk(name.into()), Reply::count(n as u64)]);
        let shares = shares.map(|(name, n)| {
            [
                Reply::Bulk(name.into()),
                Reply::Double(n.to_string().into()),
            ]
        });
        let fields = numbers.into_iter().chain(shares);
        Reply::Map(fields.flatten().collect())
    }

    fn persistence_info(&self) -> String {
        let mut out = format!(
            "loading:0\r\naof_enabled:{}\r\nrdb_last_save_time:{}\r\nrdb_bgsave_in_progress:{}\r\n\
             rdb_last_bgsave_status:{}\r\naof_last_bgrewrite_status:{}\r\n",
            u8::from(self.aof.is_some()),
            self.last_saved() / 1000,
            u8::from(self.backups.is_running()),
            if self.backups.last_failed() {
                "err"
            } else {
                "ok"
            },
            // Of the log there is, or of the one that could not be started.
            if self.log_start_failed || self.aof.as_ref().is_some_and(|a| a.rewrite_failed()) {
                "err"
            } else {
                "ok"
            }
        );

        // Told with no log too, as what watches a server looks for them.
        let aof = self.aof.as_ref();
        let _ = write!(
            out,
            "aof_rewrite_in_progress:{}\r\naof_last_write_status:{}\r\n",
            u8::from(aof.is_some_and(Aof::is_rewriting)),
            if aof.is_some_and(|a| a.write_error().is_some()) {
                "err"
            } else {
                "ok"
            }
        );

        if let Some(aof) = aof {
            let _ = write!(
                out,
                "aof_current_size:{}\r\naof_base_size:{}\r\n",
                aof.size(),
                aof.base_size()
            );
        }

        out
    }

    fn stats_info(&self) -> String {
        let [channels, patterns, shards] = self.pubsub.subscribed();
        format!(
            "total_connections_received:{}\r\nrejected_connections:{}\r\n\
             total_commands_processed:{}\r\ninstantaneous_ops_per_sec:{}\r\ntotal_error_replies:{}\r\nexpired_keys:{}\r\nevicted_keys:{}\r\nevicted_clients:{}\r\n\
             keyspace_hits:{}\r\nkeyspace_misses:{}\r\n\
             sync_full:{}\r\nsync_partial_ok:{}\r\ntracking_total_keys:{}\r\n\
             total_net_input_bytes:{}\r\ntotal_net_output_bytes:{}\r\n\
             instantaneous_input_kbps:{:.2}\r\ninstantaneous_output_kbps:{:.2}\r\n\
             total_net_repl_output_bytes:{}\r\n\
             total_reads_processed:{}\r\ntotal_writes_processed:{}\r\n\
             client_query_buffer_limit_disconnections:{}\r\n\
             client_output_buffer_limit_disconnections:{}\r\n\
             acl_access_denied_auth:{}\r\nacl_access_denied_cmd:{}\r\n\
             acl_access_denied_key:{}\r\nacl_access_denied_channel:{}\r\n\
             acl_access_denied_db:{}\r\n\
             pubsub_channels:{channels}\r\npubsub_patterns:{patterns}\r\n\
             pubsubshard_channels:{shards}\r\ntotal_watched_keys:{}\r\n",
            self.stats.connections,
            self.stats.rejected,
            self.stats.commands,
            self.stats.rate.per_second,
            self.stats.errors,
            self.dbs.iter().map(|(_, db)| db.expired).sum::<u64>(),
            self.stats.evicted,
            self.stats.evicted_clients,
            self.dbs.iter().map(|(_, db)| db.lookups.hits).sum::<u64>(),
            self.dbs
                .iter()
                .map(|(_, db)| db.lookups.misses)
                .sum::<u64>(),
            self.stats.sync_full,
            self.stats.sync_partial,
            self.tracking.keys(),
            self.stats.net_input,
            self.stats.net_output,
            self.stats.input_rate.per_second as f64 / 1024.0,
            self.stats.output_rate.per_second as f64 / 1024.0,
            self.stats.net_repl_output,
            self.stats.reads,
            self.stats.writes,
            self.stats.query_overflows,
            self.stats.output_overflows,
            self.stats.denied.auth,
            self.stats.denied.command,
            self.stats.denied.key,
            self.stats.denied.channel,
            self.stats.denied.database,
            self.sessions
                .values()
                .map(|s| s.watch.keys.len())
                .sum::<usize>()
        )
    }

    fn cpu_info(&self) -> String {
        let own = cpu_seconds(Of::Itself);
        let children = cpu_seconds(Of::Children);
        format!(
            "used_cpu_sys:{:.6}\r\nused_cpu_user:{:.6}\r\n\
             used_cpu_sys_children:{:.6}\r\nused_cpu_user_children:{:.6}\r\n",
            own.system, own.user, children.system, children.user
        )
    }

    fn error_info(&self) -> String {
        let codes = self.stats.errors_by_code.iter();
        codes
            .map(|(code, count)| format!("errorstat_{code}:count={count}\r\n"))
            .collect()
    }

    fn command_info(&self) -> String {
        self.stats
            .commands_called()
            .map(|(name, calls)| {
                let (count, micros) = (calls.count, calls.micros);
                // None, where every one was refused.
                let each = micros as f64 / count.max(1) as f64;
                let (rejected, failed) = (calls.rejected, calls.failed);
                format!(
                    "cmdstat_{name}:calls={count},usec={micros},usec_per_call={each:.2},\
                     rejected_calls={rejected},failed_calls={failed}\r\n"
                )
            })
            .collect()
    }

    fn latency_info(&self) -> String {
        let timed = self.stats.commands_called();
        let timed = timed.filter_map(|(name, calls)| Some((name, calls.times.as_ref()?)));
        timed
            .map(|(name, times)| {
                let [p50, p99, p999] = [50.0, 99.0, 99.9].map(|p| times.percentile(p));
                format!(
                    "latency_percentiles_usec_{name}:p50={p50}.000,p99={p99}.000,p99.9={p999}.000\r\n"
                )
            })
            .collect()
    }

    fn keyspace_info(&self) -> String {
        let now = now_ms();
        self.dbs
            .iter()
            .filter(|(_, db)| !db.dict.is_empty())
            .map(|(i, db)| {
                let (keys, expires) = (db.dict.len(), db.expiring());
                let (ttl, fields) = (average_ttl(db, now), db.expiring_hashes());
                format!(
                    "db{i}:keys={keys},expires={expires},avg_ttl={ttl},\
                     keys_with_volatile_items={fields}\r\n"
                )
            })
            .collect()
    }

    /// `sections` limit the output; command statistics appear only on request.
    pub(super) fn info(&self, sections: &[String]) -> String {
        const ON_REQUEST: [&str; 2] = ["Commandstats", "Latencystats"];
        type Section = (&'static str, fn(&Store) -> String);
        const SECTIONS: [Section; 12] = [
            ("Server", Store::server_info),
            ("Clients", Store::clients_info),
            ("Memory", Store::memory_info),
            ("Persistence", Store::persistence_info),
            ("Stats", Store::stats_info),
            ("Replication", Store::replication_info),
            ("CPU", Store::cpu_info),
            ("Cluster", Store::cluster_section),
            ("Errorstats", Store::error_info),
            ("Commandstats", Store::command_info),
            ("Latencystats", Store::latency_info),
            ("Keyspace", Store::keyspace_info),
        ];
        let names = |name: &str| {
            sections
                .iter()
                .any(|s| match s.to_ascii_lowercase().as_str() {
                    "default" => !ON_REQUEST.contains(&name),
                    "all" | "everything" => true,
                    s => name.eq_ignore_ascii_case(s),
                })
        };
        SECTIONS
            .iter()
            .filter(|(name, _)| names(name) || (sections.is_empty() && !ON_REQUEST.contains(name)))
            .map(|(name, body)| format!("# {name}\r\n{}\r\n", body(self)))
            .collect()
    }
}
