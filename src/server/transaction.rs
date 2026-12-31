//! `MULTI`, `EXEC` and `WATCH`. Queued commands run back to back on the one
//! thread, and their changes are logged between `MULTI` and `EXEC`, so that a
//! restart or a replica sees all of them or none.

use std::io;
use std::time::Instant;

use super::connection::query_limit;
use super::denials::Origin;
use super::session::Transaction;
use super::{ClientId, Store};
use crate::acl::{Denial, NO_DATABASE, Reason};
use crate::command::Logged;
use crate::command::ReplySize;
use crate::command::table::{
    self, Command, ConnectionCmd, KeyCmd, MemoryCmd, PubSubCmd, ServerCmd, Spec, TransactionCmd,
};
use crate::db::{Bytes, DbIndex, Value, now_ms};
use crate::resp::{Args, Reply};

/// Replies up to this long are kept however large the others were.
const SMALL_REPLY: usize = 1024;

fn error(message: &str) -> Reply {
    Reply::Error(message.into())
}

fn not_in_transaction(name: &str) -> Reply {
    let name = name.to_lowercase();
    error(&format!(
        "ERR Command '{name}' not allowed inside a transaction"
    ))
}

fn queueable(command: Command) -> bool {
    match command {
        Command::Connection(c) => !matches!(c, ConnectionCmd::Hello | ConnectionCmd::Auth),
        // These block, change the server's role, or would log half a transaction.
        Command::Server(c) => !matches!(
            c,
            ServerCmd::Sync
                | ServerCmd::Save
                | ServerCmd::Replicaof
                | ServerCmd::Slaveof
                | ServerCmd::Failover
                | ServerCmd::Shutdown
                | ServerCmd::Monitor
                | ServerCmd::Bgrewriteaof
        ),
        Command::PubSub(c) => matches!(
            c,
            PubSubCmd::Publish | PubSubCmd::Spublish | PubSubCmd::Pubsub
        ),
        Command::Transaction(c) => c == TransactionCmd::Unwatch,
        Command::Keys(_)
        | Command::String(_)
        | Command::Hash(_)
        | Command::PathHash(_)
        | Command::List(_)
        | Command::Set(_)
        | Command::Hll(_)
        | Command::Geo(_)
        | Command::ZSet(_)
        | Command::Stream(_)
        | Command::Sort(_)
        | Command::Inspect(_)
        | Command::Bitmap(_)
        | Command::Markdown(_)
        | Command::Memory(_)
        | Command::Script(_) => true,
    }
}

/// What must hold of a key for `EXEC` to run anything.
#[derive(Clone, Copy)]
enum Wanted<'a> {
    Missing,
    Present,
    Equal(&'a [u8]),
    /// Or missing.
    Different(&'a [u8]),
}

struct Condition<'a> {
    key: &'a [u8],
    wanted: Wanted<'a>,
}

impl<'a> Condition<'a> {
    /// Reads `EXEC [NX key|XX key|IFEQ key value|IFNE key value]...`, or gives
    /// `None` if that is not what it is.
    fn parse_all(mut args: &'a [Bytes]) -> Option<Vec<Self>> {
        let mut conditions = Vec::new();

        while let [word, key, rest @ ..] = args {
            let (wanted, rest) = match (word.to_ascii_uppercase().as_slice(), rest) {
                (b"NX", rest) => (Wanted::Missing, rest),
                (b"XX", rest) => (Wanted::Present, rest),
                (b"IFEQ", [value, rest @ ..]) => (Wanted::Equal(value), rest),
                (b"IFNE", [value, rest @ ..]) => (Wanted::Different(value), rest),
                _ => return None,
            };
            conditions.push(Self { key, wanted });
            args = rest;
        }

        args.is_empty().then_some(conditions)
    }

    /// Whether it holds of what is at the key.
    fn holds(&self, value: Option<&Value>) -> Result<bool, Reply> {
        let same = |wanted: &[u8]| match value {
            None => Ok(false),
            Some(Value::Str(held)) => Ok(**held == *wanted),
            Some(_) => Err(aborted(
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            )),
        };

        match self.wanted {
            Wanted::Missing => Ok(value.is_none()),
            Wanted::Present => Ok(value.is_some()),
            Wanted::Equal(wanted) => same(wanted),
            Wanted::Different(unwanted) => same(unwanted).map(|same| !same),
        }
    }
}

fn aborted(why: &str) -> Reply {
    error(&format!(
        "EXECABORT Transaction discarded because of: {why}"
    ))
}

impl Store {
    /// Whether `command` should be queued rather than run now.
    pub(super) fn queues(&self, id: ClientId, command: Command) -> bool {
        let open = self
            .sessions
            .get(&id)
            .is_some_and(|s| s.transaction.is_some());
        let immediate = matches!(
            command,
            Command::Transaction(
                TransactionCmd::Multi
                    | TransactionCmd::Exec
                    | TransactionCmd::Discard
                    | TransactionCmd::Watch
            ) | Command::Connection(ConnectionCmd::Quit | ConnectionCmd::Reset)
        );
        open && !immediate
    }

    /// Adds a command to the open transaction.
    pub(super) fn queue(&mut self, id: ClientId, spec: Spec, args: Args) -> Reply {
        if !queueable(spec.command) {
            self.fail_transaction(id);
            return not_in_transaction(spec.name);
        }

        // As much as the input of a client may hold.
        let longest = query_limit(self.config.max_bulk);

        match self.transaction(id) {
            Some(transaction) => {
                if transaction.push(spec, args, longest) {
                    Reply::Simple("QUEUED")
                } else {
                    transaction.failed = true;
                    error("ERR transaction is too large")
                }
            }
            None => error("ERR no transaction"),
        }
    }

    fn transaction(&mut self, id: ClientId) -> Option<&mut Transaction> {
        self.sessions.get_mut(&id)?.transaction.as_mut()
    }

    /// Makes the coming `EXEC` abort.
    pub(super) fn fail_transaction(&mut self, id: ClientId) {
        if let Some(transaction) = self.transaction(id) {
            transaction.failed = true;
        }
    }

    /// `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH`.
    pub(super) fn transaction_command(
        &mut self,
        id: ClientId,
        command: TransactionCmd,
        args: &[Bytes],
    ) -> io::Result<Option<Reply>> {
        let open = self.transaction(id).is_some();

        let reply = match command {
            // As Valkey does, these also abort the transaction.
            TransactionCmd::Multi | TransactionCmd::Watch if open => {
                self.fail_transaction(id);
                not_in_transaction(match command {
                    TransactionCmd::Watch => "watch",
                    _ => "multi",
                })
            }
            TransactionCmd::Multi => {
                if let Some(session) = self.sessions.get_mut(&id) {
                    session.transaction = Some(Transaction::default());
                }

                Reply::ok()
            }
            TransactionCmd::Watch => {
                self.watch(id, &args[1..]);
                Reply::ok()
            }
            TransactionCmd::Unwatch => {
                self.unwatch(id);
                Reply::ok()
            }
            TransactionCmd::Discard if !open => error("ERR DISCARD without MULTI"),
            TransactionCmd::Discard => {
                self.discard(id);
                Reply::ok()
            }
            TransactionCmd::Exec => return self.exec(id, &args[1..]).map(Some),
        };

        Ok(Some(reply))
    }

    /// Forgets what `id` has queued and watches.
    pub(super) fn discard(&mut self, id: ClientId) {
        self.unwatch(id);

        if let Some(session) = self.sessions.get_mut(&id) {
            session.transaction = None;
        }
    }

    /// Refuses conditions on keys that the user may not read, as what `EXEC`
    /// does would tell of them.
    fn check_condition_keys(
        &mut self,
        id: ClientId,
        conditions: &[Condition<'_>],
    ) -> Result<(), Reply> {
        let user = self.sessions.get(&id).and_then(|s| s.user.clone());
        let user = user.unwrap_or_default();
        let db = self.db_of(id);

        if !conditions.is_empty() && !self.acl.allows_database(&user, db) {
            let denial = Denial {
                reason: Reason::Database,
                object: db.to_string().into_bytes(),
                message: NO_DATABASE.into(),
            };
            self.note_denial(id, user.as_bytes(), &denial, Origin::Client);
            return Err(aborted(&denial.message));
        }

        let mut keys = conditions.iter().map(|c| c.key);

        let Some(refused) = keys.find(|key| !self.acl.may_read(&user, db, key)) else {
            return Ok(());
        };

        let denial = Denial {
            reason: Reason::Key,
            object: refused.to_vec(),
            message: "NOPERM No permissions to access a key".into(),
        };
        self.note_denial(id, user.as_bytes(), &denial, Origin::Client);
        Err(aborted(&denial.message))
    }

    /// Whether all hold. Asking does not count as a use of the keys.
    fn all_hold(&mut self, id: ClientId, conditions: &[Condition<'_>]) -> Result<bool, Reply> {
        let db = self.db_of(id);

        for condition in conditions {
            self.expire_now(db, &[condition.key.to_vec()]);

            if !condition.holds(self.dbs[db].value(condition.key))? {
                return Ok(false);
            }
        }

        Ok(true)
    }

    fn exec(&mut self, id: ClientId, conditions: &[Bytes]) -> io::Result<Reply> {
        let Some(session) = self.sessions.get_mut(&id) else {
            return Ok(error("ERR no session"));
        };

        let Some(transaction) = session.transaction.take() else {
            return Ok(error("ERR EXEC without MULTI"));
        };

        let conditions = Condition::parse_all(conditions);

        if let Err(refused) = self.check_condition_keys(id, conditions.as_deref().unwrap_or(&[])) {
            self.unwatch(id);
            return Ok(refused);
        }

        if transaction.failed {
            self.unwatch(id);
            return Ok(error(
                "EXECABORT Transaction discarded because of previous errors.",
            ));
        }

        // A watched key that expired counts as changed.
        let watched = self
            .sessions
            .get(&id)
            .map_or_else(Vec::new, |s| s.watch.keys.clone());

        for (db, key) in watched {
            self.expire_now(db, std::slice::from_ref(&key));
        }

        let changed = self.sessions.get(&id).is_some_and(|s| s.watch.changed);
        self.unwatch(id);

        if changed {
            return Ok(Reply::NullArray);
        }

        let Some(conditions) = conditions else {
            return Ok(aborted("invalid check condition syntax"));
        };

        match self.all_hold(id, &conditions) {
            Ok(true) => {}
            Ok(false) => return Ok(Reply::NullArray),
            Err(refused) => return Ok(refused),
        }

        self.in_exec = true;
        let timed = self.config.slower_than.is_some() || self.config.latency_threshold.is_some();
        let mut replies = Vec::with_capacity(transaction.queued.len());
        let mut size = ReplySize::default();

        for (spec, args) in transaction.queued {
            // Permissions and the server's role may have changed since queueing.
            let reply = match self.check_access(id, &spec, &args) {
                Ok(()) => {
                    // Not the clock of the server, which is timing `EXEC`.
                    let started = timed.then(Instant::now);
                    let reply = self.run(id, &spec, &args)?;
                    let micros = started.map(|at| at.elapsed().as_micros() as u64);
                    self.stats.count(&spec, micros);

                    if matches!(reply, Some(Reply::Error(_))) {
                        self.stats.fail(&spec);
                    }

                    reply
                }
                Err(refused) => {
                    self.stats.reject(&spec);
                    Some(refused)
                }
            };

            let reply = reply.unwrap_or(Reply::Null);
            self.stats.count_error(&reply);
            // Every command runs, but past the limit the large replies are not
            // kept.
            let bytes = reply.payload();
            replies.push(match size.add(bytes) {
                Err(too_large) if bytes > SMALL_REPLY => error(too_large.message()),
                _ => reply,
            });
        }

        self.tell_changes(self.log.commands().len());
        self.in_exec = false;
        self.log.wrap_in_transaction();
        self.tracking.skip_to(self.log.commands().len());
        self.drain_log();
        Ok(Reply::Array(replies))
    }

    fn expire_now(&mut self, db: DbIndex, keys: &[Bytes]) {
        let mut ctx = self.context(db, now_ms());

        for key in keys {
            ctx.expire_if_due(key);
        }

        self.drain_log();
    }

    fn watch(&mut self, id: ClientId, keys: &[Bytes]) {
        let db = self.db_of(id);
        // So that a key already expired is not a change later.
        self.expire_now(db, keys);

        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };

        for key in keys {
            if !session.watches(db, key) {
                session.watch.keys.push((db, key.clone()));
                let ids = self.watchers.entry(key.clone()).or_default();

                // Once, though it may watch the name in several databases.
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
        }
    }

    /// Forgets the keys a client watches.
    pub(super) fn unwatch(&mut self, id: ClientId) {
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };

        session.watch.changed = false;

        for (_, key) in session.watch.keys.drain(..) {
            if let Some(ids) = self.watchers.get_mut(&key) {
                ids.retain(|&other| other != id);

                if ids.is_empty() {
                    self.watchers.remove(&key);
                }
            }
        }
    }

    /// Flags whoever watches a key that `command`, a logged change, touches.
    pub(super) fn mark_watched(&mut self, command: &Logged) {
        if self.watchers.is_empty() {
            return;
        }

        let Some(spec) = command.args.first().and_then(|name| table::lookup(name)) else {
            return;
        };

        match spec.command {
            Command::Keys(KeyCmd::Flushall) => self.mark_all_watched(),
            Command::Keys(KeyCmd::Flushdb) => self.mark_databases_watched(&[command.db]),
            Command::Keys(KeyCmd::Swapdb) => {
                let named: Vec<_> = command.args[1..]
                    .iter()
                    .filter_map(|n| DbIndex::parse(n))
                    .collect();
                self.mark_databases_watched(&named);
            }
            // Recording that a note was read changes nothing a client can see.
            Command::Memory(MemoryCmd::Touch) => {}
            _ => {
                for (db, key) in command.changed_keys(spec) {
                    for id in self.watchers.get(key).into_iter().flatten() {
                        if let Some(session) = self.sessions.get_mut(id)
                            && session.watches(db, key)
                        {
                            session.watch.changed = true;
                        }
                    }
                }
            }
        }
    }

    /// Counts every key watched in `databases` as changed.
    fn mark_databases_watched(&mut self, databases: &[DbIndex]) {
        for session in self.sessions.values_mut() {
            session.watch.changed |= session
                .watch
                .keys
                .iter()
                .any(|(db, _)| databases.contains(db));
        }
    }

    /// Counts every watched key as changed.
    pub(super) fn mark_all_watched(&mut self) {
        for session in self.sessions.values_mut() {
            session.watch.changed |= !session.watch.keys.is_empty();
        }
    }
}
