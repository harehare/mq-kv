//! Single-threaded server: one thread does I/O and runs every command.
//!
//! - `event_loop`: sockets and buffers
//! - `dispatch`: the checks every command passes, and where it goes
//! - `admin`, `pubsub`, `transaction`, `replica`: commands about the server

mod admin;
mod backlog;
mod blocking;
mod client_memory;
mod clock;
mod cluster;
mod connection;
mod copy;
pub mod defrag;
mod denials;
mod dispatch;
mod election;
mod event_loop;
mod failover;
pub mod hotkeys;
mod io_threads;
mod keepalive;
mod notify;
mod pause;
mod pubsub;
mod queries;
mod quorum;
mod replica;
mod resp3;
mod session;
mod shutdown;
mod sync;
mod term;
mod tracking;
mod transaction;
mod wait;

pub use client_memory::ClientMemory;

use crate::address::Address;
use crate::position::{HistoryId, Offset};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use mio::Waker;

pub use admin::config::parse_bytes;
pub use event_loop::{run, run_all};

use crate::acl::Acl;
use crate::aof::{Aof, AutoRewrite, Fsync, Position};
use crate::backup::Backups;
use crate::command::table::{self, Command, PubSubCmd};
use crate::command::{Context, Log, Logged};
use crate::db::{Databases, DbIndex, now_ms};
use crate::eviction::{self, Policy};
use crate::hash::Trusted;
use crate::memory;
use crate::rdb;
use crate::replication::Credentials;
use crate::resp;
use crate::stats::Stats;
use blocking::Blocking;
use clock::Clock;
use defrag::{Defrag, Threshold};
use pubsub::PubSub;
use session::{ClientId, Session};

/// How long clients may have to wait for expired keys, or fields, to be removed.
const EXPIRE_BUDGET: Duration = Duration::from_millis(1);
/// How long clients are served before more is removed, when much is left. With the
/// budget, that takes at most about a quarter of the time, or a third with fields.
const EXPIRE_PAUSE: Duration = Duration::from_millis(3);
const CRON_REHASH_BUDGET: Duration = Duration::from_millis(1);
const REPLICA_PING_MS: u64 = 1000;

/// A duration as the clocks here count.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The log as it is to be if `CONFIG SET appendonly yes` starts one.
#[derive(Clone)]
pub struct LogSettings {
    /// Where to write it.
    pub path: PathBuf,
    /// When writes reach the disk.
    pub policy: Fsync,
    /// When to rewrite it without being asked.
    pub auto: AutoRewrite,
}

impl Default for LogSettings {
    fn default() -> Self {
        Self {
            path: "appendonly.aof".into(),
            policy: Fsync::default(),
            auto: AutoRewrite::default(),
        }
    }
}

/// Settings of a server.
pub struct Config {
    /// Password of the `default` user.
    pub password: Option<String>,
    /// Bytes; `None` means no limit.
    pub max_memory: Option<NonZeroUsize>,
    /// What to evict at `maxmemory`.
    pub policy: Policy,
    /// Whether to pack data together when much memory lies free between it.
    pub defrag: bool,
    /// While data is brought in from another server: expired keys are left for it
    /// to delete.
    pub import_mode: bool,
    /// Without a password, only this machine may connect.
    pub protected_mode: bool,
    /// How much has to lie free for that.
    pub defrag_from: Threshold,
    /// Keys looked at for each that is evicted: more choose better, and take longer.
    pub samples: NonZeroUsize,
    /// Set to serve TLS only.
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Threads for I/O, the one that runs commands among them. More than one
    /// needs the `io-threads` feature.
    pub io_threads: NonZeroUsize,
    /// Most clients connected at once.
    pub max_clients: usize,
    /// Most keys for which it is remembered who read them, for `CLIENT TRACKING`;
    /// `None` for no limit.
    pub tracked_keys: Option<NonZeroUsize>,
    /// How long a connection may be quiet before its other end is asked whether
    /// it is there; `None` never asks.
    pub tcp_keepalive: Option<Duration>,
    /// What the buffers of all clients may take between them.
    pub client_memory: ClientMemory,
    /// How long a replica may say nothing before it is dropped.
    pub repl_timeout: Duration,
    /// How long a stop waits for replicas that lack writes; `None` not at all.
    pub shutdown_timeout: Option<Duration>,
    /// The longest argument a client may send, and string it may make.
    pub max_bulk: resp::BulkLimit,
    /// How long a client may be idle before it is closed; `None` for ever.
    pub idle_timeout: Option<Duration>,
    /// Keys from which on commands sent together have theirs loaded at once.
    /// Fewer fit the CPU's cache, where that only costs time.
    pub prefetch_from: usize,
    /// What makes a command slow; `None` turns the log off.
    pub slower_than: Option<Duration>,
    /// Slow commands remembered.
    pub slowlog_max: usize,
    /// What `HOTKEYS` tells of.
    pub hot_keys: hotkeys::Settings,
    /// Bytes from which a command is logged for what it was sent with; `None`
    /// turns the log off.
    pub request_larger_than: Option<u64>,
    /// Entries of that log.
    pub large_request_max: usize,
    /// Bytes from which a command is logged for its reply; `None` turns the log
    /// off.
    pub reply_larger_than: Option<u64>,
    /// Entries of that log.
    pub large_reply_max: usize,
    /// From how long on the latency monitor notes something; `None` turns it off.
    pub latency_threshold: Option<Duration>,
    /// Where `ACL SAVE` writes.
    pub acl_file: Option<PathBuf>,
    /// How to authenticate to a primary.
    pub primary: Credentials,
    /// Writes are refused with fewer replicas answering; 0 to not check.
    pub min_replicas: usize,
    /// How long without a report before a replica does not count; `None` for
    /// ever.
    pub min_replicas_max_lag: Option<Duration>,
    /// Replicas that must have a write before anyone hears of it; 0 to not
    /// wait.
    pub sync_replicas: usize,
    /// Bytes of the replication stream kept for replicas that were away.
    pub backlog_size: usize,
    /// Servers in the replication group, this one included, if in one.
    pub group_size: Option<NonZeroUsize>,
    /// How long a reply is held before its client is closed; `None` for ever.
    pub sync_timeout: Option<Duration>,
    /// Which keyspace events to publish, as bits; 0 for none. Set with
    /// [`Config::set_notify`].
    pub notify: u16,
    /// The hosts listened on, as `CONFIG GET bind` names them.
    pub bind: String,
    /// How to log, should it be turned on while running.
    pub log: LogSettings,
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
            log: LogSettings::default(),
            bind: String::new(),
            password: None,
            max_memory: None,
            policy: Policy::default(),
            defrag: false,
            import_mode: false,
            protected_mode: true,
            defrag_from: Threshold::default(),
            samples: eviction::SAMPLES,
            tls: None,
            io_threads: NonZeroUsize::MIN,
            max_clients: 10_000,
            tracked_keys: NonZeroUsize::new(1_000_000),
            idle_timeout: None,
            max_bulk: resp::BulkLimit::CLIENT,
            tcp_keepalive: Some(Duration::from_secs(300)),
            shutdown_timeout: Some(Duration::from_secs(10)),
            repl_timeout: Duration::from_secs(60),
            client_memory: ClientMemory::Unlimited,
            prefetch_from: 200_000,
            slower_than: Some(Duration::from_millis(10)),
            slowlog_max: 128,
            hot_keys: hotkeys::Settings::default(),
            request_larger_than: Some(1024 * 1024),
            large_request_max: 128,
            reply_larger_than: Some(1024 * 1024),
            large_reply_max: 128,
            latency_threshold: None,
            acl_file: None,
            primary: Credentials::default(),
            min_replicas: 0,
            min_replicas_max_lag: Some(Duration::from_secs(10)),
            sync_replicas: 0,
            backlog_size: 32 * 1024 * 1024,
            group_size: None,
            sync_timeout: Some(Duration::from_secs(5)),
            notify: 0,
        }
    }
}

struct Replica {
    stream: Vec<u8>,
    /// The initial copy, until it is finished.
    copying: Option<copy::Copying>,
    /// The offset from which it counts what it has applied.
    start: Offset,
    /// The offsets it has applied and fsynced, once it says.
    acked: Option<Offset>,
    synced: Option<Offset>,
    /// When it last reported.
    heard: Option<u64>,
    /// When it last got the data whole, or took a good part of what waits for it.
    moved: u64,
    /// When the newest `PING` it has applied was sent.
    confirmed: Option<std::time::Instant>,
    /// Which server of the group it is.
    member: Option<String>,
    /// Where it listens, once it says.
    address: Option<Address>,
}

/// The data, its log and everything shared between connections.
pub struct Store {
    /// The data sets.
    pub dbs: Databases,
    /// The append-only file, if persistence is on.
    pub aof: Option<Aof>,
    /// Current settings.
    pub config: Config,
    /// Set in cluster mode.
    cluster: Option<Box<cluster::Cluster>>,
    /// `None` while they are not counted.
    hot_keys: Option<hotkeys::HotKeys>,
    /// What may have to go next.
    eviction: eviction::Pool,
    /// Users and their rules.
    pub acl: Acl,
    /// Backup state.
    pub backups: Backups,
    stats: Stats,
    /// `SHUTDOWN` was run.
    stopping: bool,
    /// Set from outside, such as by a signal, to ask the server to stop.
    stop_asked: Option<Arc<AtomicBool>>,
    /// What `CONFIG REWRITE` writes to.
    config_file: Option<admin::config::ConfigFile>,
    sessions: HashMap<ClientId, Session, Trusted>,
    /// Killed or timed out: closed at the end of this turn of the loop.
    doomed: Vec<ClientId>,
    /// Databases with much left to remove that has expired.
    behind: VecDeque<DbIndex>,
    /// When some was last removed.
    expired_at: Instant,
    pubsub: PubSub,
    blocking: Blocking,
    queries: queries::Queries,
    watchers: HashMap<Vec<u8>, Vec<ClientId>>,
    replicas: HashMap<ClientId, Replica>,
    /// Numbers the bytes sent to replicas.
    offset: Offset,
    /// Someone started waiting for replicas, which should report.
    ask_acks: bool,
    /// How far the data got in a primary's stream, before the current link.
    held: Offset,
    terms: term::Terms,
    /// What was last written to disk.
    saved: Position,
    /// The end of the stream. There is one exactly when it is known how far the
    /// data goes, and it goes as far.
    backlog: Option<backlog::Backlog>,
    file_copies: copy::FileCopies,
    group: Option<election::Group>,
    pings: quorum::Pings,
    pauses: pause::Pauses,
    tracking: tracking::Tracking,
    denials: denials::Denials,
    /// Those whose use of a key does not count, by `CLIENT NO-TOUCH`.
    unseen: HashSet<ClientId>,
    /// `CLIENT IMPORT-SOURCE ON`.
    importing: HashSet<ClientId>,
    /// Whose command is running.
    running: Option<ClientId>,
    failover: Option<failover::Failover>,
    /// A stop that waits for replicas.
    leaving: Option<shutdown::Leaving>,
    /// Where this server listens, once it does.
    port: Option<u16>,
    unsynced: sync::Unsynced,
    /// The offset the reply being made must wait for.
    hold: Option<Offset>,
    /// The write of the node file the reply being made must wait for.
    saving: Option<u64>,
    /// The log asked for while running could not be started.
    log_start_failed: bool,
    /// Forty hex digits that tell this run of the server from any other.
    run_id: String,
    /// Held replies will never be confirmed.
    abandoned: bool,
    primary: Option<Address>,
    upstream: Option<replica::Upstream>,
    waker: Option<Arc<Waker>>,
    log: Log,
    /// Set while `EXEC` runs, so that its changes are sent as one.
    in_exec: bool,
    /// Held by client buffers, which `maxmemory` leaves out.
    client_bytes: usize,
    defrag: Defrag,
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
            dbs: Databases::default(),
            aof: None,
            cluster: None,
            hot_keys: hotkeys::HotKeys::new(config.hot_keys, None),
            config,
            eviction: eviction::Pool::default(),
            acl,
            backups: Backups::default(),
            stats: Stats::new(),
            stopping: false,
            stop_asked: None,
            config_file: None,
            sessions: HashMap::default(),
            doomed: Vec::new(),
            behind: VecDeque::new(),
            expired_at: Instant::now(),
            pubsub: PubSub::default(),
            blocking: Blocking::default(),
            queries: queries::Queries::default(),
            watchers: HashMap::new(),
            replicas: HashMap::new(),
            offset: wait::first_offset(),
            ask_acks: false,
            held: Offset::default(),
            terms: Default::default(),
            saved: Position::default(),
            backlog: None,
            file_copies: Default::default(),
            group: None,
            pings: Default::default(),
            pauses: Default::default(),
            tracking: Default::default(),
            denials: Default::default(),
            unseen: HashSet::new(),
            importing: HashSet::new(),
            running: None,
            failover: None,
            leaving: None,
            port: None,
            unsynced: Default::default(),
            hold: None,
            saving: None,
            run_id: {
                let [a, b, c] = [(); 3].map(|()| backlog::new_id().get());
                format!("{a:016x}{b:016x}{:08x}", c as u32)
            },
            log_start_failed: false,
            abandoned: false,
            primary: None,
            upstream: None,
            waker: None,
            log: Log::default(),
            in_exec: false,
            client_bytes: 0,
            defrag: Defrag::default(),
            pinged: 0,
            clock: Clock::new(),
        }
    }

    /// Logs to `aof` from now on, taking up what an earlier run kept beside it.
    pub fn set_aof(&mut self, aof: Aof) {
        let filed = aof.saved_position();
        self.saved = filed.unwrap_or_default();
        // Either may be behind the other, and the file is the fresher one if not.
        let newest = [aof.logged_position(), filed]
            .into_iter()
            .flatten()
            .max_by_key(|p| (p.term, p.offset));

        if let Some(position) = newest {
            self.held = position.offset;
            self.terms.data = position.term;
            self.terms.heard = position.term;

            // Otherwise it stopped between writing the one and the other.
            if position.history != HistoryId::default() && position.size == aof.size() {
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

    /// `CONFIG SET appendonly yes`: logs from now on. The data as it is gets
    /// copied to the file between the commands, as for a rewrite.
    fn enable_aof(&mut self) -> Result<(), String> {
        if self.aof.is_some() {
            return Ok(());
        }

        // Its writes so far would be in the file, and logged again after them.
        if self.in_exec {
            return Err("not in a transaction".into());
        }

        // The vote and the position of a group are kept beside the log.
        if self.group.is_some() || self.is_replica() {
            return Err("start a replica or a group member with it instead".into());
        }

        let log = &self.config.log;
        let mut aof = Aof::start(&log.path, log.policy, now_ms()).map_err(|e| e.to_string())?;
        aof.auto = log.auto;

        if let Some(waker) = &self.waker {
            aof.set_waker(waker.clone());
        }

        self.aof = Some(aof);
        self.log_start_failed = false;
        self.begin_rewrite();
        Ok(())
    }

    /// `CONFIG SET appendonly no`: logs no more. What is logged stays.
    fn disable_aof(&mut self) -> Result<(), String> {
        if self.aof.is_none() {
            return Ok(());
        }

        if self.in_exec {
            return Err("not in a transaction".into());
        }

        if self.group.is_some() || self.is_replica() {
            return Err("a replica and a group member go on with it".into());
        }

        // A log that cannot be written is a reason to turn it off, not to go on.
        self.drain_log();
        let written = self.commit();
        let Some(aof) = self.aof.take() else {
            return Ok(());
        };
        if let Err(e) = written.and(aof.close()) {
            eprintln!("mq-kv: the AOF was turned off with writes not on disk: {e}");
        }

        self.drop_failed_copies();
        self.forget_logged();
        Ok(())
    }

    /// Switches to a rewritten log once it is there. A log that could not be
    /// started is given up.
    fn finish_rewrite(&mut self) -> io::Result<()> {
        let Some(aof) = &mut self.aof else {
            return Ok(());
        };
        aof.finish_rewrite()?;

        if aof.start_failed() {
            eprintln!("mq-kv: the AOF could not be started, so nothing is logged");
            self.aof = None;
            self.log_start_failed = true;
            self.drop_failed_copies();
        }

        Ok(())
    }

    /// Waits for a log that is being started to be in place.
    fn complete_log(&mut self) -> io::Result<()> {
        while self.aof.as_ref().is_some_and(Aof::is_starting) {
            self.copy_more_to_files();
            self.finish_rewrite()?;
            std::thread::sleep(Duration::from_millis(1));
        }

        match self.aof {
            Some(_) => Ok(()),
            None => Err(io::Error::other("the AOF could not be started")),
        }
    }

    /// Fills an empty server from an RDB file of Valkey or Redis, and writes it
    /// all to the log. To be called before serving.
    pub fn import_rdb(&mut self, path: &Path) -> io::Result<rdb::Loaded> {
        if !self.dbs.is_empty() {
            return Err(io::Error::other(
                "there is data already: import into an empty server",
            ));
        }

        let data = std::fs::read(path)?;
        let now = now_ms();
        let (dbs, loaded) = rdb::load(&data, now).map_err(io::Error::other)?;
        self.dbs = dbs;

        if let Some(aof) = &mut self.aof {
            aof.rewrite_now(&self.dbs, now)?;
        }

        Ok(loaded)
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
        let Some(limit) = self.config.max_memory else {
            return true;
        };

        let mut freed = false;

        while self.used_memory() > limit.get() {
            let now = now_ms();

            let victim =
                self.eviction
                    .victim(&mut self.dbs, self.config.policy, self.config.samples, now);
            let Some((db, key)) = victim else {
                return false;
            };

            if let Some(cluster) = &mut self.cluster {
                let why = "A key was evicted as it came";
                cluster.transfers.spoil(Some(&key), why);
            }

            self.dbs[db].remove(&key);
            self.stats.evicted += 1;
            self.record_deletion(db, &key);
            self.log
                .removed(crate::command::EVICTED_EVENT, "evicted", &key);
            self.drain_log();
            freed = true;
        }

        if freed {
            self.eviction.rest();
        }

        true
    }

    /// The database a client is in.
    fn db_of(&self, id: ClientId) -> DbIndex {
        self.sessions.get(&id).map_or_default(|s| s.db)
    }

    fn context(&mut self, db: DbIndex, now: u64) -> Context<'_> {
        self.log.set_enabled(self.logging());
        self.log.set_db(db);
        Context::new(&mut self.dbs[db], now, &mut self.log)
    }

    fn logging(&self) -> bool {
        self.aof.is_some()
            || !self.replicas.is_empty()
            // What is not counted now would be missed by those that come back.
            || self.backlog.is_some()
            || !self.file_copies.is_empty()
            || self.cluster.as_ref().is_some_and(|c| c.transfers.is_exporting())
            || !self.watchers.is_empty()
            || !self.tracking.is_idle()
            || !self.blocking.is_idle()
            || self.config.notify != 0
    }

    fn record_deletion(&mut self, db: DbIndex, key: &[u8]) {
        self.log.set_enabled(self.logging());
        self.log.set_db(db);
        self.log.del(key);
    }

    /// Passes changes on: to watchers, the AOF and the replicas. A replica's own
    /// changes, such as expiring a key, stay local.
    fn drain_log(&mut self) {
        // Those not announced by a command: found by the cycle, a watch or
        // eviction.
        self.publish_removals();
        self.tell_changes(self.log.commands().len());

        if self.in_exec || self.log.is_empty() {
            return;
        }

        let commands = self.log.take();
        self.tracking.start_over();
        let replica = self.is_replica();

        for command in &commands {
            self.mark_watched(command);
            self.blocking.notice(command);

            if replica {
                continue;
            }

            // Messages reach replicas' subscribers but are not kept.
            let kept = !matches!(
                table::lookup(&command.args[0]).map(|s| s.command),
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
        if self.aof.is_some() {
            let position = self.reached();

            // A group has others to take over, and a replica cannot refuse what
            // its primary sends: they stop, as they would under `always`.
            let must_write = self.group.is_some() || self.is_replica();

            if let Some(aof) = &mut self.aof {
                aof.mark(position);
                aof.commit()?;

                if let Some(e) = aof.write_error() {
                    if must_write {
                        return Err(io::Error::other(e.to_string()));
                    }

                    // The position may not say more than the file holds.
                    return Ok(());
                }
            }
        }

        self.save_position()
    }

    fn disconnect(&mut self, id: ClientId) {
        self.unwatch(id);
        self.unsubscribe_all(id);
        self.pubsub.set_protocol(id, resp::Protocol::Resp2);
        self.unblock(id);
        self.abandon_import(id);
        self.sessions.remove(&id);
        self.replicas.remove(&id);
        self.drop_postponed(id);
        self.tracking.stop(id);
        self.unseen.remove(&id);
        self.importing.remove(&id);
    }

    /// Removes some of what has expired in one database.
    /// Removes some of what has expired in `db`, and notes whether much is left.
    fn expire_some(&mut self, db: DbIndex, now: u64) {
        // The source it imports from says what is to go.
        let taking = self.cluster.as_ref();

        if self.config.import_mode || taking.is_some_and(|c| c.transfers.is_importing()) {
            return;
        }

        let keys = self.dbs[db].expire_cycle(now, EXPIRE_BUDGET);
        let fields = self.dbs[db].field_expire_cycle(now, EXPIRE_BUDGET);

        if (keys.more || fields.more) && !self.behind.contains(&db) {
            self.behind.push_back(db);
        }

        for key in keys.removed {
            self.record_deletion(db, &key);
            self.log
                .removed(crate::command::EXPIRED_EVENT, "expired", &key);
        }

        for (key, fields) in fields.removed {
            self.log.set_enabled(self.logging());
            self.log.set_db(db);
            self.log.hdel(&key, fields);
            self.log
                .removed(crate::command::EXPIRED_EVENT, "hexpired", &key);

            if self.dbs[db].value(&key).is_none() {
                self.log.removed(crate::command::GENERIC_EVENT, "del", &key);
            }
        }
    }

    /// How long until more that has expired is to be removed, if much is left.
    fn expire_wait(&self) -> Option<Duration> {
        let pause = EXPIRE_PAUSE.saturating_sub(self.expired_at.elapsed());
        (!self.behind.is_empty() && !self.is_paused()).then_some(pause)
    }

    /// Goes on removing, between the turns of `cron`, while much is left: one
    /// database at a time.
    fn catch_up(&mut self) -> io::Result<()> {
        if self.expire_wait() != Some(Duration::ZERO) {
            return Ok(());
        }

        if let Some(db) = self.behind.pop_front()
            && !self.is_replica()
        {
            self.expire_some(db, now_ms());
            self.drain_log();
            self.commit()?;
        }

        self.expired_at = Instant::now();
        Ok(())
    }

    /// Periodic work, about every 100 ms.
    fn cron(&mut self) -> io::Result<()> {
        let now = now_ms();
        self.stats.rate.look(now, self.stats.commands);
        self.stats.input_rate.look(now, self.stats.net_input);
        self.stats.output_rate.look(now, self.stats.net_output);

        if let Some(hot) = &mut self.hot_keys {
            hot.turn();
        }

        self.stats.peak_memory = self.stats.peak_memory.max(self.used_memory());

        if !self.is_replica() && !self.is_paused() {
            for db in DbIndex::all() {
                self.expire_some(db, now);
            }

            self.expired_at = Instant::now();
            self.drain_log();
        }

        for db in DbIndex::all() {
            self.dbs[db].rehash_for(CRON_REHASH_BUDGET);
        }

        self.defragment();
        self.commit()?;

        self.finish_rewrite()?;

        if let Some(aof) = &mut self.aof {
            aof.seal_in_time()?;
        }

        let backup_due = self.backups.tick(now);
        self.drop_failed_copies();

        if self.aof.as_ref().is_some_and(Aof::wants_rewrite) {
            self.begin_rewrite();
        }

        if backup_due && let Err(e) = self.begin_backup(now) {
            eprintln!("mq-kv: backup failed: {e}");
        }

        self.drop_silent_replicas(now);

        let interval = match self.config.group_size {
            None => REPLICA_PING_MS,
            Some(_) => quorum::PING_MS,
        };

        if now.saturating_sub(self.pinged) >= interval {
            self.pinged = now;

            self.propagate(&Logged::first(vec![b"PING".to_vec()]));
            self.pings.sent(self.offset());
        }

        self.tend_group();
        self.tend_cluster();

        // An fsync may have finished on a replica since it last reported.
        self.ask_acks |= !self.blocking.acks.is_empty();
        self.close_idle(now);
        Ok(())
    }

    fn close_idle(&mut self, now: u64) {
        let Some(timeout) = self.config.idle_timeout.map(millis) else {
            return;
        };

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
