//! The path of every command: look it up, check it, then run or queue it.

use std::any::Any;
use std::collections::VecDeque;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use super::denials::Origin;
use super::pubsub::PubSub;
use super::session::Replies;
use super::{ClientId, Store, resp3};
use crate::acl::{Denial, Reason};
use crate::command;
use crate::command::markdown::{Deferral, Job};
use crate::command::script::{self, Gate, Publisher, Runner};
use crate::command::table::{
    self, Category, Command, ConnectionCmd, InspectCmd, KeyCmd, PubSubCmd, ScriptCmd, ServerCmd,
    Spec, TransactionCmd,
};
use crate::db::{Bytes, Databases, Db, DbIndex, Due};
use crate::migrate::{self, Parcel, Request};
use crate::resp::{Args, Protocol, Reply};
use crate::stats::{self, Entry, LogKind};

/// Commands looked at together, so that their keys are loaded at the same time.
const BATCH: usize = 16;
/// More keys would push the first ones out of the cache.
const MAX_PREFETCHED: usize = 64;

fn error(message: impl Into<String>) -> Reply {
    Reply::Error(message.into())
}

/// Loads what `commands` will read in `db`.
fn prefetch<'a>(db: &Db, commands: impl Iterator<Item = &'a Args>) {
    let mut keys = Vec::with_capacity(BATCH);

    for args in commands {
        if let Some(spec) = args.first().and_then(|name| table::lookup(name)) {
            keys.extend(spec.keys(args).take(MAX_PREFETCHED - keys.len()));
        }
    }

    db.prefetch(&keys);
}

impl Store {
    /// How many commands to look at together. Only worth more than one if the
    /// keys do not fit the CPU's cache anyway.
    pub(super) fn batch(&self, id: ClientId) -> usize {
        if self.dbs[self.db_of(id)].dict.len() < self.config.prefetch_from {
            1
        } else {
            BATCH
        }
    }

    /// Loads what commands about to run will read. One alone gains nothing, as
    /// there is nothing to do while waiting.
    pub(super) fn prefetch(&self, id: ClientId, commands: &VecDeque<(Args, usize)>) {
        if commands.len() >= 2 {
            prefetch(&self.dbs[self.db_of(id)], commands.iter().map(|(a, _)| a));
        }
    }

    /// Like `prefetch`, for the next of `commands` from the primary, which run in
    /// `dbs`. Returns how many of them that covers.
    pub(super) fn prefetch_replayed(&self, dbs: &Databases, commands: &[Args]) -> usize {
        // Those for other databases name another command, and are passed over.
        let db = &dbs[DbIndex::FIRST];
        let next = &commands[..commands.len().min(BATCH)];

        if next.len() >= 2 && db.dict.len() >= self.config.prefetch_from {
            prefetch(db, next.iter());
        }

        next.len()
    }

    /// Runs one non-empty command for a client. An error is fatal: the log could
    /// not be written. `None` means there is nothing to reply.
    pub(super) fn execute(&mut self, id: ClientId, mut args: Args) -> io::Result<Option<Reply>> {
        let Some(spec) = table::classify(&args) else {
            self.fail_transaction(id);
            let unknown = command::unknown(&args);
            self.stats.count_error(&unknown);
            return Ok(Some(unknown));
        };

        let now = self.clock.now_ms();
        self.running = Some(id);

        if let Some(session) = self.sessions.get_mut(&id) {
            session.last_command = spec.name;
            session.last_subcommand = spec.subcommand(&args);
            session.active = now;
        }

        let mut rejected = false;
        // Counted when `EXEC` runs it, not now.
        let mut queued = false;
        // The rest is done once a thread has done its part.
        let mut deferred = false;
        let reply = match self.check(id, &spec, &mut args) {
            Err(reply) => {
                rejected = true;
                Some(reply)
            }
            Ok(()) if self.queues(id, spec.command) => {
                let reply = self.queue(id, spec, args.clone());
                queued = !matches!(reply, Reply::Error(_));
                rejected = !queued;
                Some(reply)
            }
            Ok(()) => match self.run_deferring(id, &spec, &args, &mut deferred)? {
                // Nothing there yet: the reply may come later.
                Some(empty @ (Reply::Null | Reply::NullArray)) => {
                    // Already checked when the command ran.
                    let timeout = spec
                        .blocks
                        .and_then(|b| command::block_timeout(b, &args).ok().flatten());

                    match timeout {
                        Some(timeout) => {
                            self.block(id, spec, args.clone(), timeout, empty);
                            // There is no reply to hold yet.
                            self.hold = None;
                            None
                        }
                        None => Some(empty),
                    }
                }
                reply => reply,
            },
        };

        self.serve_blocked();
        self.running = None;

        // What it said is for the command after it.
        if spec.command != Command::Server(ServerCmd::Client) {
            self.end_caching(id);
        }

        // Reading the clock costs enough to skip when the slow log is off.
        let timed = self.config.slower_than.is_some() || self.config.latency_threshold.is_some();
        let micros = timed.then(|| self.clock.lap());

        if rejected {
            self.stats.reject(&spec);
        } else if !queued && !deferred {
            self.stats.count(&spec, micros);

            if matches!(reply, Some(Reply::Error(_))) {
                self.stats.fail(&spec);
            }
        }

        if let Some(reply) = &reply {
            self.stats.count_error(reply);
        }

        let micros = micros.unwrap_or_default();

        if !deferred {
            self.note_outliers(id, &spec, &args, reply.as_ref(), micros);
        }

        Ok(reply)
    }

    /// Everything that can refuse a command before it runs. A refusal inside
    /// `MULTI` makes `EXEC` fail too.
    fn check(&mut self, id: ClientId, spec: &Spec, args: &mut Args) -> Result<(), Reply> {
        let checked = if spec.accepts(args.len()) {
            self.authenticate(id, spec.command, args)
                .and_then(|()| self.check_subscribed(id, spec))
                .and_then(|()| self.check_access(id, spec, args))
                .and_then(|()| {
                    let routed = self.route(id, spec, args);

                    // Refused for where its keys are, a transaction is over.
                    if routed.is_err() && spec.command == Command::Transaction(TransactionCmd::Exec)
                    {
                        self.discard(id);
                    }

                    routed
                })
                .and_then(|()| self.check_memory(spec))
        } else {
            Err(command::wrong_arity(spec))
        };

        if checked.is_err() {
            self.fail_transaction(id);
        }

        checked
    }

    /// Handles `AUTH`, alone or inside `HELLO`. `Err` is a reply that ends the
    /// command; on `Ok`, `args` is the command to run.
    fn authenticate(
        &mut self,
        id: ClientId,
        command: Command,
        args: &mut Args,
    ) -> Result<(), Reply> {
        let hello = command == Command::Connection(ConnectionCmd::Hello);

        let credentials = if command == Command::Connection(ConnectionCmd::Auth) {
            match args.as_slice() {
                [_, password] => {
                    if self.acl.anonymous().is_some() {
                        return Err(error(
                            "ERR AUTH <password> called without any password configured for the \
                             default user. Are you sure your configuration is correct?",
                        ));
                    }

                    Some((b"default".to_vec(), password.clone()))
                }
                [_, user, password] => Some((user.clone(), password.clone())),
                _ => return Err(error("ERR syntax error")),
            }
        } else if hello && args.len() >= 5 && args[2].eq_ignore_ascii_case(b"AUTH") {
            let found = Some((args[3].clone(), args[4].clone()));
            args.drain(2..5);
            found
        } else {
            None
        };

        let Some(session) = self.sessions.get_mut(&id) else {
            return Err(error("ERR no session"));
        };

        if let Some((user, password)) = credentials {
            let user = String::from_utf8_lossy(&user).into_owned();

            if !self.acl.authenticate(&user, &password) {
                let denial = Denial {
                    reason: Reason::Auth,
                    object: if hello { b"hello" } else { &b"auth"[..] }.to_vec(),
                    message: String::new(),
                };
                self.note_denial(id, user.as_bytes(), &denial, Origin::Client);
                return Err(error(
                    "WRONGPASS invalid username-password pair or user is disabled.",
                ));
            }

            session.user = Some(user);

            if !hello {
                return Err(Reply::ok());
            }
        }

        // Leaving and starting over need no identity.
        let open = matches!(
            command,
            Command::Connection(ConnectionCmd::Quit | ConnectionCmd::Reset)
        );

        if session.user.is_none() && !open {
            return Err(error("NOAUTH Authentication required."));
        }

        Ok(())
    }

    /// The database a command of `id` will run in: within a transaction, the one
    /// that was selected in it.
    pub(super) fn db_ahead(&self, id: ClientId) -> DbIndex {
        let waiting = self.sessions.get(&id).and_then(|s| s.transaction.as_ref());
        waiting.and_then(|t| t.db).unwrap_or_else(|| self.db_of(id))
    }

    /// Whether the client's user may run this, here.
    pub(super) fn check_access(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
    ) -> Result<(), Reply> {
        // How someone becomes a user, or leaves, needs none.
        let open = matches!(
            spec.command,
            Command::Connection(
                ConnectionCmd::Auth
                    | ConnectionCmd::Hello
                    | ConnectionCmd::Quit
                    | ConnectionCmd::Reset
            )
        );

        if !open {
            let at = self.db_ahead(id);
            let user = self.sessions.get(&id).and_then(|s| s.user.as_deref());
            let user = user.unwrap_or_default();

            if let Err(denial) = self.acl.check(user, spec, at, args) {
                let user = user.to_string();
                let origin = if self.in_exec {
                    Origin::Transaction
                } else {
                    Origin::Client
                };
                self.note_denial(id, user.as_bytes(), &denial, origin);
                return Err(Reply::Error(denial.message));
            }
        }

        // What a primary cut off from its group holds may be out of date.
        if spec.command == Command::Transaction(TransactionCmd::Exec) {
            self.role_refusal(Category::Read)?;
        }

        // A replica of a cluster sends a command with keys on to whoever takes
        // it, rather than refusing it.
        let sent_on =
            self.cluster.is_some() && self.is_replica() && spec.keys(args).next().is_some();
        self.role_refusal(if sent_on {
            Category::Read
        } else {
            spec.category
        })
    }

    /// Why this server, as it stands, takes no command of `category`.
    fn role_refusal(&self, category: Category) -> Result<(), Reply> {
        if category == Category::Write && self.is_replaced() {
            return Err(error(
                "READONLY This primary has been replaced by a newer one.",
            ));
        }

        let data = matches!(category, Category::Read | Category::Write);

        if data && self.lacks_quorum() {
            return Err(error(
                "NOQUORUM This primary is not in touch with a majority of its group.",
            ));
        }

        if category == Category::Write
            && let Some(e) = self.aof.as_ref().and_then(crate::aof::Aof::write_error)
        {
            let why = format!("MISCONF Errors writing to the AOF file: {e}");
            return Err(Reply::Error(why));
        }

        if category == Category::Write && self.lacks_replicas() {
            return Err(error("NOREPLICAS Not enough good replicas to write."));
        }

        if category == Category::Write && self.is_replica() {
            let mut why = String::from("READONLY You can't write against a read only replica.");

            // Saves the client from asking around.
            if let Some(primary) = &self.primary {
                why += &format!(" The primary is {primary}.");
            }

            return Err(error(why));
        }

        Ok(())
    }

    /// Evicts if needed. A replica takes whatever its primary holds.
    pub(super) fn check_memory(&mut self, spec: &Spec) -> Result<(), Reply> {
        // A pause also ends what eviction would change.
        if !self.is_replica() && !self.is_paused() && !self.free_memory() && spec.grows {
            return Err(error(
                "OOM command not allowed when used memory > 'maxmemory'.",
            ));
        }

        Ok(())
    }

    /// Runs a command, leaving what takes long to a thread if it can be. `deferred` is
    /// then set, and there is no reply yet.
    fn run_deferring(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
        deferred: &mut bool,
    ) -> io::Result<Option<Reply>> {
        self.offer_deferral(id, spec);
        let reply = self.run_noting_writes(id, spec, args)?;
        *deferred = self.start_query(id, spec, args);
        Ok(reply.filter(|_| !*deferred))
    }

    /// Runs a command, remembering where its writes end for `WAIT`.
    fn run_noting_writes(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
    ) -> io::Result<Option<Reply>> {
        let before = self.position();
        let noted = self.unsynced.noted;
        let reply = self.run(id, spec, args)?;
        self.note_writes(id, before);

        if reply.is_some() {
            self.hold = self.hold_for(spec, args, noted);
        }
        Ok(reply)
    }

    /// Shows a command that ran to whoever is monitoring, but for those of
    /// administration.
    fn show_to_monitors(&mut self, id: ClientId, spec: &Spec, args: &[Bytes]) {
        if !self.pubsub.is_monitored() || spec.category == Category::Admin {
            return;
        }

        let addr = self.sessions.get(&id).map_or("", |s| s.addr.as_str());
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let line = stats::monitor_line(now.as_micros(), self.db_of(id), addr, spec, args);
        self.pubsub.show(&line);
    }

    /// Runs a checked command. `None` means there is nothing to reply.
    pub(super) fn run(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
    ) -> io::Result<Option<Reply>> {
        let reply = self.run_quietly(id, spec, args)?;
        self.show_to_monitors(id, spec, args);
        self.remember_reads(id, spec, args);
        Ok(reply)
    }

    fn run_quietly(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
    ) -> io::Result<Option<Reply>> {
        if let [_, sub] = args
            && sub.eq_ignore_ascii_case(b"HELP")
            && spec.command.subcommands().contains(&"HELP")
        {
            return Ok(Some(command::docs::help(spec)));
        }

        let reply = match spec.command {
            Command::Server(c) => {
                let reply = self.server_command(id, c, args)?;
                return Ok(reply.map(|r| self.shaped(id, spec.command, args, r)));
            }
            Command::PubSub(c) => self.pubsub_command(id, c, args),
            Command::Transaction(c) => return self.transaction_command(id, c, args),
            Command::Connection(ConnectionCmd::Quit) => {
                if let Some(session) = self.sessions.get_mut(&id) {
                    session.quit = true;
                }

                Reply::ok()
            }
            Command::Connection(ConnectionCmd::Reset) => self.reset(id),
            Command::Connection(ConnectionCmd::Cluster) => self.cluster_command(id, args),
            Command::Connection(ConnectionCmd::Asking) if self.cluster.is_some() => {
                if let Some(session) = self.sessions.get_mut(&id) {
                    session.asking = true;
                }

                Reply::ok()
            }
            Command::Connection(mode @ (ConnectionCmd::Readonly | ConnectionCmd::Readwrite))
                if self.cluster.is_some() =>
            {
                if let Some(session) = self.sessions.get_mut(&id) {
                    session.readonly = mode == ConnectionCmd::Readonly;
                }

                Reply::ok()
            }
            Command::Connection(ConnectionCmd::Select) => self.select(id, args),
            Command::Connection(ConnectionCmd::Ping)
                if self.is_subscribed(id) && self.protocol(id) == Protocol::Resp2 =>
            {
                let message = args.get(1).cloned().unwrap_or_default();
                Reply::Array(vec![Reply::Bulk(b"pong".to_vec()), Reply::Bulk(message)])
            }
            Command::Script(ScriptCmd::Eval | ScriptCmd::Evalsha) => self.run_script(id, args),
            Command::Keys(KeyCmd::Migrate) => self.migrate(self.db_of(id), args),
            Command::Inspect(InspectCmd::MemoryOf) if args.len() == 2 => {
                match args[1].to_ascii_uppercase().as_slice() {
                    b"STATS" => self.memory_stats(),
                    b"DOCTOR" => Reply::Bulk(self.memory_report().into()),
                    b"MALLOC-STATS" => {
                        Reply::Bulk(b"Stats not supported for the current allocator".to_vec())
                    }
                    b"PURGE" => {
                        crate::memory::purge();
                        Reply::ok()
                    }
                    _ => self.run_on_data(self.db_of(id), spec, args),
                }
            }
            Command::Connection(ConnectionCmd::Hello) => self.hello(id, spec, args),
            _ => self.run_on_data(self.db_of(id), spec, args),
        };

        Ok(Some(self.shaped(id, spec.command, args, reply)))
    }

    /// A script may only run what its caller could run directly.
    fn run_script(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
        let user = self.sessions.get(&id).and_then(|s| s.user.as_deref());
        let user = user.unwrap_or_default().to_string();
        let refusal = |category| match self.role_refusal(category) {
            Err(Reply::Error(why)) => Some(why),
            _ => None,
        };
        let gate = Gate {
            reads_refused: refusal(Category::Read),
            writes_refused: refusal(Category::Write),
            user: Some(Runner {
                acl: self.acl.only(&user),
                name: user.clone(),
                db: self.db_of(id),
            }),
            // A replica takes whatever its primary holds.
            max_memory: self.config.max_memory.filter(|_| !self.is_replica()),
        };
        let now = self.clock.now_ms();
        let mut calls = Vec::new();
        let db = self.db_of(id);
        let lent: Box<dyn Publisher> = Box::new(std::mem::take(&mut self.pubsub));
        let mut lent = Some(lent);
        self.listen();
        let mut ctx = self.context(db, now);
        let reply = script::eval(&mut ctx, args, gate, &mut calls, &mut lent)
            .unwrap_or_else(|e| Reply::Error(e.message().into()));
        let back: Option<Box<dyn Any>> = lent.map(|p| p as Box<dyn Any>);

        if let Some(Ok(pubsub)) = back.map(|b| b.downcast::<PubSub>()) {
            self.pubsub = *pubsub;
        }

        // What it ran is told of as if the client had run it.
        for call in calls {
            if let Some(denial) = &call.denied {
                self.note_denial(id, user.as_bytes(), denial, Origin::Script);
                continue;
            }

            if let (Command::PubSub(PubSubCmd::Publish), [_, channel, message]) =
                (call.spec.command, call.args.as_slice())
            {
                self.spread_message(channel, message);
            }

            self.notify_logged(
                db,
                call.spec.command,
                &call.args,
                &call.reply,
                call.logged.clone(),
            );
            self.stats.count(&call.spec, None);

            if let Some(hot) = &mut self.hot_keys {
                hot.note(db, &call.spec, &call.args, &call.reply);
            }

            self.show_to_monitors(id, &call.spec, &call.args);
            self.tell_changes(call.logged.end);
            self.remember_reads(id, &call.spec, &call.args);
        }

        // So that the writes are replayed together or not at all.
        if !self.in_exec {
            self.log.wrap_in_transaction();
        }

        self.drain_log();
        reply
    }

    /// Moves keys to another server. Like in Valkey, everyone waits meanwhile.
    fn migrate(&mut self, db: DbIndex, args: &[Bytes]) -> Reply {
        let request = match Request::parse(args) {
            Ok(request) => request,
            Err(why) => return error(why),
        };
        let run = |store: &mut Self, name: &str, mut keys: Vec<Bytes>| {
            keys.insert(0, name.as_bytes().to_vec());
            let spec = table::lookup(&keys[0]).expect("a command");
            store.run_on_data(db, spec, &keys)
        };
        let (from, count) = Request::keys_in(args);
        let mut parcels = Vec::new();

        for key in &args[from..from + count] {
            if let Reply::Bulk(payload) = run(self, "DUMP", vec![key.clone()]) {
                let now = self.clock.now_ms();
                let ttl = self.dbs[db].expiry(key);
                parcels.push(Parcel {
                    key: key.clone(),
                    payload,
                    ttl: ttl.map(|at| at.get().saturating_sub(now)),
                });
            }
        }

        if parcels.is_empty() {
            return Reply::Simple("NOKEY");
        }

        // A server of a cluster takes a key of a slot not yet its own only so.
        let asking = self.cluster.is_some();
        let (taken, refusal) = migrate::send(&request, &self.config.primary, &parcels, asking);

        // Also after an error: what has arrived must not be in two places.
        if !request.copy && !taken.is_empty() {
            run(self, "DEL", taken);
        }

        refusal.map_or_else(Reply::ok, error)
    }

    pub(super) fn run_on_data(&mut self, db: DbIndex, spec: &Spec, args: &[Bytes]) -> Reply {
        let now = self.clock.now_ms();
        self.log.set_enabled(self.logging());
        let from = self.log.commands().len();
        // Asked first, as nearly always no one wants it.
        let unseen =
            !self.unseen.is_empty() && self.running.is_some_and(|id| self.unseen.contains(&id));
        self.dbs[db].unseen = unseen;

        // What sends slots here says what of them is to go, as a source does.
        let transfers = self.cluster.as_ref().map(|c| &c.transfers);
        let sends_slots = self
            .running
            .is_some_and(|id| transfers.is_some_and(|t| t.is_sender(id)));
        let importing = self.config.import_mode || sends_slots;

        if importing {
            let source = sends_slots || self.running.is_some_and(|id| self.importing.contains(&id));
            let due = match spec.category {
                _ if source => Due::Keep,
                Category::Write => Due::Remove,
                _ => Due::Hide,
            };
            DbIndex::all().for_each(|db| self.dbs[db].due = due);
        }

        // Not of what a primary sends, which was taken once already.
        if self.running.is_some() {
            self.dbs[db].max_bulk = self.config.max_bulk;
        }

        self.listen();
        self.dbs[db].lookups.counting = spec.counts_lookups(args);
        let reply = command::run_in(&mut self.dbs, db, now, &mut self.log, spec.command, args);
        // What a replica is told to run does not count.
        self.dbs[db].lookups.counting = false;
        self.dbs[db].max_bulk = Default::default();

        if !sends_slots {
            self.spoil_imports_on_flush(spec);
        }

        if importing {
            for db in DbIndex::all() {
                self.dbs[db].unpark();
                self.dbs[db].due = Due::Remove;
            }
        }

        // One that is to run again is counted then.
        let again = matches!(self.dbs[db].deferral, Deferral::Taken(Job::Parse(_)));

        if let Some(hot) = self.hot_keys.as_mut().filter(|_| !again) {
            hot.note(db, spec, args, &reply);
        }

        self.notify(db, spec.command, args, &reply, from);
        self.drain_log();
        reply
    }

    /// `SELECT index`
    fn select(&mut self, id: ClientId, args: &[Bytes]) -> Reply {
        let index = args.get(1).map(Vec::as_slice).unwrap_or_default();

        if let Err(why) = crate::command::parse_int(index) {
            return error(why.message());
        }

        let Some(db) = DbIndex::parse(index) else {
            return error("ERR DB index is out of range");
        };

        if let Some(session) = self.sessions.get_mut(&id) {
            session.db = db;
        }

        Reply::ok()
    }

    /// The protocol a client speaks.
    pub(super) fn protocol(&self, id: ClientId) -> Protocol {
        self.sessions.get(&id).map_or_default(|s| s.protocol)
    }

    pub(super) fn shaped(
        &self,
        id: ClientId,
        command: Command,
        args: &[Bytes],
        reply: Reply,
    ) -> Reply {
        match self.protocol(id) {
            Protocol::Resp2 => reply,
            Protocol::Resp3 => resp3::shape(command, args, reply),
        }
    }

    fn set_protocol(&mut self, id: ClientId, protocol: Protocol) {
        if let Some(session) = self.sessions.get_mut(&id) {
            session.protocol = protocol;
        }

        self.pubsub.set_protocol(id, protocol);
    }

    /// `HELLO [2|3]`
    fn hello(&mut self, id: ClientId, spec: &Spec, args: &[Bytes]) -> Reply {
        let replica = self.is_replica() || self.primary.is_some();
        let mut reply = self.run_on_data(self.db_of(id), spec, args);

        // Not an error, so the version asked for is one we speak.
        if matches!(reply, Reply::Map(_)) {
            match args.get(1).map(Vec::as_slice) {
                Some(b"2") => self.set_protocol(id, Protocol::Resp2),
                Some(b"3") => self.set_protocol(id, Protocol::Resp3),
                _ => {}
            }
        }

        let version = match self.protocol(id) {
            Protocol::Resp2 => 2,
            Protocol::Resp3 => 3,
        };

        if let Reply::Map(fields) = &mut reply {
            if let Some(proto) = fields.get_mut(5) {
                *proto = Reply::Int(version);
            }

            if replica && let Some(role) = fields.last_mut() {
                *role = Reply::Bulk(b"replica".to_vec());
            }
        }

        reply
    }

    fn reset(&mut self, id: ClientId) -> Reply {
        self.unwatch(id);
        self.unsubscribe_all(id);
        self.set_protocol(id, Protocol::Resp2);
        let user = self.acl.anonymous().map(String::from);

        if let Some(session) = self.sessions.get_mut(&id) {
            session.transaction = None;
            session.name.clear();
            session.readonly = false;
            session.asking = false;
            session.user = user;
            session.db = DbIndex::FIRST;
            session.replies = Replies::On;
        }

        self.tracking.stop(id);
        self.unseen.remove(&id);
        self.importing.remove(&id);

        Reply::Simple("RESET")
    }

    /// Logs a command that took long or moved much.
    pub(super) fn note_outliers(
        &mut self,
        id: ClientId,
        spec: &Spec,
        args: &[Bytes],
        reply: Option<&Reply>,
        micros: u64,
    ) {
        let over = |limit: Option<u64>, value: u64| limit.is_some_and(|limit| value >= limit);
        let request = args.iter().map(|a| a.len() as u64).sum();
        let answer = reply.map_or(0, |r| r.payload() as u64);
        let config = &self.config;
        let logged = [
            (
                LogKind::Slow,
                over(config.slower_than.map(|d| d.as_micros() as u64), micros).then_some(micros),
                config.slowlog_max,
            ),
            (
                LogKind::LargeRequest,
                over(config.request_larger_than, request).then_some(request),
                config.large_request_max,
            ),
            (
                LogKind::LargeReply,
                over(config.reply_larger_than, answer).then_some(answer),
                config.large_reply_max,
            ),
        ];
        let ms = micros / 1000;

        let threshold = config.latency_threshold.map(|d| d.as_millis() as u64);

        if over(threshold, ms) {
            let second = self.clock.now_ms() / 1000;
            self.stats.add_latency("command", second, ms);
        }

        for (kind, value, keep) in logged {
            let Some(value) = value else { continue };
            let session = self.sessions.get(&id);
            let entry = Entry {
                id: 0,
                at: self.clock.now_ms(),
                value,
                args: stats::summarize(spec, args),
                addr: session.map_or(String::new(), |s| s.addr.clone()),
                name: session.map_or(String::new(), |s| s.name.clone()),
            };
            self.stats.add_entry(kind, entry, keep);
        }
    }
}
