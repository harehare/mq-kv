//! Single-threaded server: one thread does I/O and runs every command.
//!
//! - `event_loop`: sockets and buffers
//! - `dispatch`: the checks every command passes, and where it goes
//! - `admin`, `pubsub`, `transaction`, `replica`: commands about the server

mod admin;
mod backlog;
mod blocking;
mod clock;
mod copy;
mod dispatch;
mod election;
mod event_loop;
mod notify;
mod pubsub;
mod quorum;
mod replica;
mod resp3;
mod session;
mod sync;
mod term;
mod transaction;
mod wait;

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use mio::Waker;

pub use admin::config::parse_bytes;
pub use event_loop::run;

use crate::acl::Acl;
use crate::aof::{Aof, Position};
use crate::backup::Backups;
use crate::command::table::{self, Command, PubSubCmd};
use crate::command::{Context, Log};
use crate::db::{Db, now_ms};
use crate::eviction::{self, Policy};
use crate::hash::Trusted;
use crate::memory;
use crate::replication::Credentials;
use crate::resp;
use crate::stats::Stats;
use blocking::Blocking;
use clock::Clock;
use pubsub::PubSub;
use session::{ClientId, Session};

const CRON_EXPIRE_BUDGET: Duration = Duration::from_millis(1);
const CRON_REHASH_BUDGET: Duration = Duration::from_millis(1);
const REPLICA_PING_MS: u64 = 1000;

/// Settings of a server.
pub struct Config {
    /// Password of the `default` user.
    pub password: Option<String>,
    /// Bytes; 0 means no limit.
    pub max_memory: usize,
    /// What to evict at `maxmemory`.
    pub policy: Policy,
    /// Set to serve TLS only.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Most clients connected at once.
    pub max_clients: usize,
    /// Seconds before an idle client is closed; 0 means never.
    pub idle_timeout: u64,
    /// Keys from which on commands sent together have theirs loaded at once.
    /// Fewer fit the CPU's cache, where that only costs time.
    pub prefetch_from: usize,
    /// Microseconds that make a command slow; negative turns the log off.
    pub slower_than: i64,
    /// Slow commands remembered.
    pub slowlog_max: usize,
    /// Bytes from which a command is logged for what it was sent with, or -1.
    pub request_larger_than: i64,
    /// Entries of that log.
    pub large_request_max: usize,
    /// Bytes from which a command is logged for its reply, or -1.
    pub reply_larger_than: i64,
    /// Entries of that log.
    pub large_reply_max: usize,
    /// Milliseconds from which the latency monitor notes something, or 0.
    pub latency_threshold: u64,
    /// Where `ACL SAVE` writes.
    pub acl_file: Option<PathBuf>,
    /// How to authenticate to a primary.
    pub primary: Credentials,
    /// Writes are refused with fewer replicas answering; 0 to not check.
    pub min_replicas: usize,
    /// Seconds without a report after which a replica does not count.
    pub min_replicas_max_lag: u64,
    /// Replicas that must have a write before anyone hears of it; 0 to not
    /// wait.
    pub sync_replicas: usize,
    /// Bytes of the replication stream kept for replicas that were away.
    pub backlog_size: usize,
    /// Servers in the replication group, this one included, or 0 for none.
    pub group_size: usize,
    /// Milliseconds a reply is held before its client is closed; 0 means for
    /// ever.
    pub sync_timeout: u64,
    /// Which keyspace events to publish, as bits; 0 for none. Set with
    /// [`Config::set_notify`].
    pub notify: u16,
}

impl Config {
    /// Sets the keyspace events to publish, such as `KEA`. False if `flags`
    /// has a letter that is not one.
    pub fn set_notify(&mut self, flags: &str) -> bool {
        let parsed = notify::parse(flags);
        self.notify = parsed.unwrap_or(self.notify);
        parsed.is_some()
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            password: None,
            max_memory: 0,
            policy: Policy::default(),
            tls: None,
            max_clients: 10_000,
            idle_timeout: 0,
            prefetch_from: 200_000,
            slower_than: 10_000,
            slowlog_max: 128,
            request_larger_than: 1024 * 1024,
            large_request_max: 128,
            reply_larger_than: 1024 * 1024,
            large_reply_max: 128,
            latency_threshold: 0,
            acl_file: None,
            primary: Credentials::default(),
            min_replicas: 0,
            min_replicas_max_lag: 10,
            sync_replicas: 0,
            backlog_size: 32 * 1024 * 1024,
            group_size: 0,
            sync_timeout: 5000,
            notify: 0,
        }
    }
}

struct Replica {
    stream: Vec<u8>,
    /// The initial copy, until it is finished.
    copying: Option<copy::Copying>,
    /// The offset from which it counts what it has applied.
    start: u64,
    /// The offsets it has applied and fsynced, once it says.
    acked: Option<u64>,
    synced: Option<u64>,
    /// When it last reported.
    heard: Option<u64>,
    /// When the newest `PING` it has applied was sent.
    confirmed: Option<std::time::Instant>,
    /// Which server of the group it is.
    member: Option<String>,
}

/// The data, its log and everything shared between connections.
pub struct Store {
    /// The data set.
    pub db: Db,
    /// The append-only file, if persistence is on.
    pub aof: Option<Aof>,
    /// Current settings.
    pub config: Config,
    /// Users and their rules.
    pub acl: Acl,
    /// Backup state.
    pub backups: Backups,
    stats: Stats,
    /// `SHUTDOWN` was run.
    stopping: bool,
    sessions: HashMap<ClientId, Session, Trusted>,
    /// Killed or timed out: closed at the end of this turn of the loop.
    doomed: Vec<ClientId>,
    pubsub: PubSub,
    blocking: Blocking,
    watchers: HashMap<Vec<u8>, Vec<ClientId>>,
    replicas: HashMap<ClientId, Replica>,
    /// Numbers the bytes sent to replicas.
    offset: u64,
    /// Someone started waiting for replicas, which should report.
    ask_acks: bool,
    /// How far the data got in a primary's stream, before the current link.
    held: u64,
    terms: term::Terms,
    /// What was last written to disk.
    saved: Position,
    /// The end of the stream. There is one exactly when it is known how far the
    /// data goes, and it goes as far.
    backlog: Option<backlog::Backlog>,
    file_copies: copy::FileCopies,
    group: Option<election::Group>,
    pings: quorum::Pings,
    unsynced: sync::Unsynced,
    /// The offset the reply being made must wait for.
    hold: Option<u64>,
    /// Held replies will never be confirmed.
    abandoned: bool,
    primary: Option<(String, u16)>,
    upstream: Option<replica::Upstream>,
    waker: Option<Arc<Waker>>,
    log: Log,
    /// Set while `EXEC` runs, so that its changes are sent as one.
    in_exec: bool,
    /// Held by client buffers, which `maxmemory` leaves out.
    client_bytes: usize,
    pinged: u64,
    clock: Clock,
}

impl Default for Store {
    fn default() -> Self {
        Self::new(Config::default())
    }
}

impl Store {
    /// A server with no data.
    pub fn new(config: Config) -> Self {
        let mut acl = Acl::default();

        if let Some(password) = &config.password {
            acl.set_default_password(password);
        }

        Self {
            db: Db::default(),
            aof: None,
            config,
            acl,
            backups: Backups::default(),
            stats: Stats::new(),
            stopping: false,
            sessions: HashMap::default(),
            doomed: Vec::new(),
            pubsub: PubSub::default(),
            blocking: Blocking::default(),
            watchers: HashMap::new(),
            replicas: HashMap::new(),
            offset: wait::first_offset(),
            ask_acks: false,
            held: 0,
            terms: Default::default(),
            saved: Position::default(),
            backlog: None,
            file_copies: Default::default(),
            group: None,
            pings: Default::default(),
            unsynced: Default::default(),
            hold: None,
            abandoned: false,
            primary: None,
            upstream: None,
            waker: None,
            log: Log::default(),
            in_exec: false,
            client_bytes: 0,
            pinged: 0,
            clock: Clock::new(),
        }
    }

    /// Logs to `aof` from now on, taking up what an earlier run kept beside it.
    pub fn set_aof(&mut self, aof: Aof) {
        if let Some(position) = aof.saved_position() {
            self.saved = position;
            self.held = position.offset;
            self.terms.data = position.term;
            self.terms.heard = position.term;

            // Otherwise it stopped between writing the one and the other.
            if position.history != 0 && position.size == aof.size() {
                self.offset = position.offset;
                self.backlog = Some(backlog::Backlog::new(
                    position.history,
                    position.term,
                    position.offset,
                    self.config.backlog_size,
                ));
            }
        }

        if let Some((heard, voted)) = aof.saved_vote()
            && heard >= self.terms.data
        {
            self.terms.heard = heard;
            self.terms.voted = voted;
        }

        self.aof = Some(aof);
    }

    /// With `sync-replicas`, holds back reads of data loaded from disk until
    /// replicas have it: some of it may never have reached them.
    pub fn confirm_loaded_data(&mut self) {
        if self.sync_needed() > 0 {
            self.unsynced.cover_all(self.offset());
        }
    }

    fn used_memory(&self) -> usize {
        let buffers = self.client_bytes
            + self.pubsub.pending_bytes()
            + self.aof.as_ref().map_or(0, Aof::buffered)
            + self.backlog.as_ref().map_or(0, backlog::Backlog::size)
            + self
                .replicas
                .values()
                .map(|r| r.stream.capacity())
                .sum::<usize>();
        memory::used().saturating_sub(buffers)
    }

    /// Evicts until under the limit. `false` if that was not possible.
    fn free_memory(&mut self) -> bool {
        while self.config.max_memory > 0 && self.used_memory() > self.config.max_memory {
            let now = now_ms();

            let Some(key) = eviction::victim(&mut self.db, self.config.policy, now) else {
                return false;
            };

            self.db.remove(&key);
            self.stats.evicted += 1;
            self.record_deletion(&key);
            self.log
                .removed(crate::command::EVICTED_EVENT, "evicted", &key);
            self.drain_log();
        }

        true
    }

    fn context(&mut self, now: u64) -> Context<'_> {
        self.log.set_enabled(self.logging());
        Context::new(&mut self.db, now, &mut self.log)
    }

    fn logging(&self) -> bool {
        self.aof.is_some()
            || !self.replicas.is_empty()
            // What is not counted now would be missed by those that come back.
            || self.backlog.is_some()
            || !self.file_copies.is_empty()
            || !self.watchers.is_empty()
            || !self.blocking.is_idle()
            || self.config.notify != 0
    }

    fn record_deletion(&mut self, key: &[u8]) {
        self.log.set_enabled(self.logging());
        self.log.del(key);
    }

    /// Passes changes on: to watchers, the AOF and the replicas. A replica's own
    /// changes, such as expiring a key, stay local.
    fn drain_log(&mut self) {
        // Those not announced by a command: found by the cycle, a watch or
        // eviction.
        self.publish_removals();

        if self.in_exec || self.log.is_empty() {
            return;
        }

        let commands = self.log.take();
        let replica = self.is_replica();

        for command in &commands {
            self.mark_watched(command);
            self.blocking.notice(command);

            if replica {
                continue;
            }

            // Messages reach replicas' subscribers but are not kept.
            let kept = !matches!(
                table::lookup(&command[0]).map(|s| s.command),
                Some(Command::PubSub(PubSubCmd::Publish | PubSubCmd::Spublish))
            );

            if let Some(aof) = &mut self.aof
                && kept
            {
                aof.append(command);
            }

            self.propagate(command);
            self.note_unsynced(command);
        }

        if !replica {
            self.follow_copies(&commands);
        }

        self.log.reuse(commands);
    }

    fn commit(&mut self) -> io::Result<()> {
        self.aof.as_mut().map_or(Ok(()), Aof::commit)?;
        self.save_position()
    }

    fn disconnect(&mut self, id: ClientId) {
        self.unwatch(id);
        self.unsubscribe_all(id);
        self.pubsub.set_protocol(id, resp::Protocol::Resp2);
        self.unblock(id);
        self.sessions.remove(&id);
        self.replicas.remove(&id);
    }

    /// Periodic work, about every 100 ms.
    fn cron(&mut self) -> io::Result<()> {
        let now = now_ms();

        if !self.is_replica() {
            for key in self.db.expire_cycle(now, CRON_EXPIRE_BUDGET) {
                self.record_deletion(&key);
                self.log
                    .removed(crate::command::EXPIRED_EVENT, "expired", &key);
            }

            for (key, fields) in self.db.field_expire_cycle(now, CRON_EXPIRE_BUDGET) {
                self.log.set_enabled(self.logging());
                self.log.hdel(&key, fields);
                self.log
                    .removed(crate::command::EXPIRED_EVENT, "hexpired", &key);

                if self.db.value(&key).is_none() {
                    self.log.removed(crate::command::GENERIC_EVENT, "del", &key);
                }
            }

            self.drain_log();
        }

        self.db.rehash_for(CRON_REHASH_BUDGET);
        self.commit()?;

        if let Some(aof) = &mut self.aof {
            aof.finish_rewrite()?;
        }

        let backup_due = self.backups.tick(now);
        self.drop_failed_copies();

        if self.aof.as_ref().is_some_and(Aof::wants_rewrite) {
            self.begin_rewrite();
        }

        if backup_due && let Err(e) = self.begin_backup(now) {
            eprintln!("mq-kv: backup failed: {e}");
        }

        let interval = match self.config.group_size {
            0 => REPLICA_PING_MS,
            _ => quorum::PING_MS,
        };

        if now.saturating_sub(self.pinged) >= interval {
            self.pinged = now;

            self.propagate(&vec![b"PING".to_vec()]);
            self.pings.sent(self.offset());
        }

        self.tend_group();

        // An fsync may have finished on a replica since it last reported.
        self.ask_acks |= !self.blocking.acks.is_empty();
        self.close_idle(now);
        Ok(())
    }

    fn close_idle(&mut self, now: u64) {
        let timeout = self.config.idle_timeout.saturating_mul(1000);

        if timeout == 0 {
            return;
        }

        for (id, session) in &self.sessions {
            // Replicas, subscribers and blocked clients are quiet by design.
            let listening = self.replicas.contains_key(id)
                || session.subscriptions.count() > 0
                || session.blocked.is_some();

            if !listening && now.saturating_sub(session.active) >= timeout {
                self.doomed.push(*id);
            }
        }
    }
}
