//! `INFO`.

use std::fmt::Write as _;

use super::Store;
use crate::aof::Aof;
use crate::db::now_ms;
use crate::resp::Reply;

impl Store {
    fn server_info(&self) -> String {
        format!(
            "redis_version:7.2.0\r\nmq_kv_version:{}\r\nredis_mode:standalone\r\n\
             process_id:{}\r\nuptime_in_seconds:{}\r\n",
            env!("CARGO_PKG_VERSION"),
            std::process::id(),
            now_ms().saturating_sub(self.stats.started) / 1000
        )
    }

    fn clients_info(&self) -> String {
        format!(
            "connected_clients:{}\r\nmaxclients:{}\r\nblocked_clients:{}\r\n\
             tracking_clients:{}\r\n",
            self.sessions.len() - self.replicas.len(),
            self.config.max_clients,
            self.sessions
                .values()
                .filter(|s| s.blocked.is_some())
                .count(),
            self.tracking.clients(),
        )
    }

    fn memory_info(&self) -> String {
        format!(
            "used_memory:{}\r\nmaxmemory:{}\r\nmaxmemory_policy:{}\r\n",
            self.used_memory(),
            self.config.max_memory.map_or(0, |n| n.get()),
            self.config.policy.name()
        )
    }

    /// `MEMORY STATS`: what is known here, under the names Valkey has for it.
    pub(in crate::server) fn memory_stats(&self) -> Reply {
        let keys: usize = self.dbs.iter().map(|(_, db)| db.dict.len()).sum();
        let data = self.used_memory();
        let parts = [
            ("total.allocated", crate::memory::used()),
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
        ];
        let fields = parts.into_iter();
        Reply::Map(
            fields
                .flat_map(|(name, n)| [Reply::Bulk(name.into()), Reply::count(n as u64)])
                .collect(),
        )
    }

    fn persistence_info(&self) -> String {
        let mut out = format!(
            "aof_enabled:{}\r\nrdb_last_save_time:{}\r\nrdb_bgsave_in_progress:{}\r\n\
             rdb_last_bgsave_status:{}\r\n",
            u8::from(self.aof.is_some()),
            self.backups.last_saved() / 1000,
            u8::from(self.backups.is_running()),
            if self.backups.last_failed() {
                "err"
            } else {
                "ok"
            }
        );

        if let Some(aof) = &self.aof {
            let _ = write!(
                out,
                "aof_rewrite_in_progress:{}\r\naof_current_size:{}\r\naof_base_size:{}\r\n",
                u8::from(aof.is_rewriting()),
                aof.size(),
                aof.base_size()
            );
        }

        out
    }

    fn stats_info(&self) -> String {
        format!(
            "total_connections_received:{}\r\nrejected_connections:{}\r\n\
             total_commands_processed:{}\r\nexpired_keys:{}\r\nevicted_keys:{}\r\n\
             sync_full:{}\r\nsync_partial_ok:{}\r\ntracking_total_keys:{}\r\n",
            self.stats.connections,
            self.stats.rejected,
            self.stats.commands,
            self.dbs.iter().map(|(_, db)| db.expired).sum::<u64>(),
            self.stats.evicted,
            self.stats.sync_full,
            self.stats.sync_partial,
            self.tracking.keys()
        )
    }

    fn command_info(&self) -> String {
        self.stats
            .commands_called()
            .map(|(name, calls, micros)| {
                format!(
                    "cmdstat_{}:calls={calls},usec={micros},usec_per_call={:.2}\r\n",
                    name.to_lowercase(),
                    micros as f64 / calls as f64
                )
            })
            .collect()
    }

    fn keyspace_info(&self) -> String {
        self.dbs
            .iter()
            .filter(|(_, db)| !db.dict.is_empty())
            .map(|(i, db)| {
                let (keys, expires) = (db.dict.len(), db.expiring());
                format!("db{i}:keys={keys},expires={expires}\r\n")
            })
            .collect()
    }

    /// `section` limits the output; command statistics appear only on request.
    pub(super) fn info(&self, section: Option<String>) -> String {
        type Section = (&'static str, fn(&Store) -> String);
        const SECTIONS: [Section; 8] = [
            ("Server", Store::server_info),
            ("Clients", Store::clients_info),
            ("Memory", Store::memory_info),
            ("Persistence", Store::persistence_info),
            ("Stats", Store::stats_info),
            ("Replication", Store::replication_info),
            ("Commandstats", Store::command_info),
            ("Keyspace", Store::keyspace_info),
        ];
        let wanted = section.map(|s| s.to_ascii_lowercase());
        SECTIONS
            .iter()
            .filter(|(name, _)| match wanted.as_deref() {
                None | Some("default") => *name != "Commandstats",
                Some("all" | "everything") => true,
                Some(s) => name.eq_ignore_ascii_case(s),
            })
            .map(|(name, body)| format!("# {name}\r\n{}\r\n", body(self)))
            .collect()
    }
}
