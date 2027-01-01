//! Clients waiting for a list, sorted set or stream to get something. A blocking command
//! first runs like any other; if it finds nothing, its client waits, and it is
//! run again when one of its keys is written.

use crate::position::Offset;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::time::{Duration, Instant};

use super::session::Blocked;
use super::{ClientId, Store};
use crate::command::Logged;
use crate::command::table::{self, Command, KeyCmd, ListCmd, Spec, StreamCmd};
use crate::command::{self, Timeout};
use crate::db::{Bytes, DbIndex, Value};
use crate::resp::{Args, Reply};

/// How long a retry that falls in a pause is put off.
const PAUSED_RETRY: Duration = Duration::from_millis(100);

/// Who waits for which key, and what they are owed.
#[derive(Default)]
pub(super) struct Blocking {
    /// Longest waiting first.
    waiting: HashMap<Bytes, VecDeque<ClientId>>,
    /// When those with a timeout give up, soonest first, so that the loop need
    /// not look at every client each time round.
    pub(super) deadlines: BTreeSet<(Instant, ClientId)>,
    /// When those are run again that time alone may give something.
    retries: BTreeSet<(Instant, ClientId)>,
    /// Keys written since waiters were last served.
    ready: VecDeque<(DbIndex, Bytes)>,
    /// Replies not yet handed to their connections.
    pub(super) replies: Vec<(ClientId, Reply)>,
    /// For those of `replies` that must wait for replicas, the offset.
    pub(super) holds: HashMap<ClientId, Offset>,
    /// Waiting for replicas or the disk, longest first.
    pub(super) acks: Vec<ClientId>,
}

impl Blocking {
    /// How many keys someone waits for.
    pub fn keys(&self) -> usize {
        self.waiting.len()
    }

    /// Whether no client is waiting.
    pub fn is_idle(&self) -> bool {
        self.waiting.is_empty() && self.acks.is_empty()
    }

    /// Notes the keys a logged command wrote.
    pub fn notice(&mut self, command: &Logged) {
        if self.waiting.is_empty() {
            return;
        }

        let Some(spec) = command.args.first().and_then(|name| table::lookup(name)) else {
            return;
        };

        // Any key waited for may be there after an exchange.
        if spec.command == Command::Keys(KeyCmd::Swapdb) {
            for db in command.args[1..].iter().filter_map(|n| DbIndex::parse(n)) {
                let keys = self.waiting.keys().map(|key| (db, key.clone()));
                self.ready.extend(keys);
            }

            return;
        }

        for (db, key) in command.changed_keys(spec) {
            if self.waiting.contains_key(key) {
                self.ready.push_back((db, key.to_vec()));
            }
        }
    }
}

/// The keys that can wake a blocked command: for a move, only its source.
fn sources(spec: &Spec, args: &[Bytes]) -> Vec<Bytes> {
    let moves = matches!(
        spec.command,
        Command::List(ListCmd::Blmove | ListCmd::Brpoplpush)
    );

    let count = if moves { 1 } else { usize::MAX };
    let mut keys: Vec<Bytes> = spec.keys(args).take(count).map(<[u8]>::to_vec).collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

impl Store {
    /// Whether the client is waiting, and so runs nothing else.
    pub(super) fn is_blocked(&self, id: ClientId) -> bool {
        let blocked = self.sessions.get(&id).is_some_and(|s| s.blocked.is_some());
        blocked || self.asked_to_leave(id)
    }

    /// Makes a client wait. `empty` is what it gets if it times out.
    pub(super) fn block(
        &mut self,
        id: ClientId,
        spec: Spec,
        mut args: Args,
        timeout: Timeout,
        empty: Reply,
    ) {
        command::settle(&self.dbs[self.db_of(id)], spec.command, &mut args);
        let keys = sources(&spec, &args);

        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };

        for key in &keys {
            let queue = self.blocking.waiting.entry(key.clone()).or_default();
            queue.push_back(id);
        }

        let deadline = match timeout {
            Timeout::Never => None,
            Timeout::After(time) => Some(Instant::now() + time),
        };
        self.blocking.deadlines.extend(deadline.map(|at| (at, id)));
        session.blocked = Some(Blocked {
            spec,
            args,
            keys,
            empty,
            wait: None,
            query: None,
            deadline,
            retry: None,
        });
        self.schedule_retry(id);
    }

    /// Notes when a waiting command is next to run, if time alone may give it
    /// something.
    fn schedule_retry(&mut self, id: ClientId) {
        let db = self.db_of(id);
        let Some(session) = self.sessions.get_mut(&id) else {
            return;
        };
        let Some(blocked) = &mut session.blocked else {
            return;
        };

        if blocked.spec.command != Command::Stream(StreamCmd::Xreadgroup) {
            return;
        }

        if let Some(at) = blocked.retry.take() {
            self.blocking.retries.remove(&(at, id));
        }

        let now = self.clock.now_ms();
        blocked.retry = command::retry_after(&self.dbs[db], &blocked.args, now)
            .and_then(|ms| Instant::now().checked_add(Duration::from_millis(ms)));
        self.blocking
            .retries
            .extend(blocked.retry.map(|at| (at, id)));
    }

    /// Runs again those whose time to look again has come.
    fn retry_blocked(&mut self, now: Instant) {
        let due: Vec<ClientId> = (self.blocking.retries.iter())
            .take_while(|&&(at, _)| at <= now)
            .map(|&(_, id)| id)
            .collect();

        if due.is_empty() {
            return;
        }

        // No command came to move it on, maybe for long.
        self.clock.restart();

        for id in due {
            // Nothing is to change meanwhile.
            if self.is_paused() {
                self.postpone_retry(id, now + PAUSED_RETRY);
            } else {
                self.run_blocked(id);
            }
        }

        self.serve_blocked();
    }

    fn postpone_retry(&mut self, id: ClientId, until: Instant) {
        let blocked = self.sessions.get_mut(&id).and_then(|s| s.blocked.as_mut());

        if let Some(blocked) = blocked
            && let Some(at) = blocked.retry.replace(until)
        {
            self.blocking.retries.remove(&(at, id));
            self.blocking.retries.insert((until, id));
        }
    }

    /// Stops a client waiting.
    pub(super) fn unblock(&mut self, id: ClientId) -> Option<Blocked> {
        let blocked = self.sessions.get_mut(&id)?.blocked.take()?;

        if let Some(at) = blocked.deadline {
            self.blocking.deadlines.remove(&(at, id));
        }

        if let Some(at) = blocked.retry {
            self.blocking.retries.remove(&(at, id));
        }

        if blocked.wait.is_some() {
            self.blocking.acks.retain(|&waiter| waiter != id);
        }

        for key in &blocked.keys {
            if let Some(queue) = self.blocking.waiting.get_mut(key) {
                queue.retain(|&waiter| waiter != id);

                if queue.is_empty() {
                    self.blocking.waiting.remove(key);
                }
            }
        }

        Some(blocked)
    }

    /// Runs the commands of those waiting for keys that were written.
    pub(super) fn serve_blocked(&mut self) {
        // Serving a move writes another key, which is then ready in turn.
        while let Some((db, key)) = self.blocking.ready.pop_front() {
            let Some(queue) = self.blocking.waiting.get(&key) else {
                continue;
            };

            for id in queue.clone() {
                if self.db_of(id) == db {
                    self.try_serve(id, &key);
                }
            }
        }
    }

    fn try_serve(&mut self, id: ClientId, key: &[u8]) {
        let Some(blocked) = self.sessions.get(&id).and_then(|s| s.blocked.as_ref()) else {
            return;
        };

        // A key of another type is not an error for a waiter: it goes on waiting.
        let command = blocked.spec.command;
        let db = self.db_of(id);
        let wanted = match self.dbs[db].value(key) {
            Some(Value::List(_)) => matches!(command, Command::List(_)),
            Some(Value::ZSet(_)) => matches!(command, Command::ZSet(_)),
            Some(Value::Stream(_)) => matches!(command, Command::Stream(_)),
            // A group reader learns that its group went with the key, or that the
            // key became something else.
            _ => command == Command::Stream(StreamCmd::Xreadgroup),
        };

        if wanted {
            self.run_blocked(id);
        }
    }

    /// Runs a waiting command again, and lets its client go if that gave
    /// something.
    fn run_blocked(&mut self, id: ClientId) {
        let db = self.db_of(id);
        let Some(blocked) = self.sessions.get(&id).and_then(|s| s.blocked.as_ref()) else {
            return;
        };
        let (spec, args) = (blocked.spec, blocked.args.clone());
        let before = self.position();
        let noted = self.unsynced.noted;

        let reply = match self.check_access(id, &spec, &args) {
            Ok(()) => {
                let reply = self.run_on_data(db, &spec, &args);
                self.shaped(id, spec.command, &args, reply)
            }
            Err(refused) => refused,
        };

        self.note_writes(id, before);
        self.remember_reads(id, &spec, &args);

        if matches!(reply, Reply::Null | Reply::NullArray) {
            self.schedule_retry(id);
        } else if self.unblock(id).is_some() {
            if let Some(offset) = self.hold_for(&spec, &args, noted) {
                self.blocking.holds.insert(id, offset);
            }

            self.blocking.replies.push((id, reply));
        }
    }

    /// The earliest time that something is given up or ends.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        let waiting = self.blocking.deadlines.first().map(|&(at, _)| at);
        let retry = self.blocking.retries.first().map(|&(at, _)| at);
        let others = [
            self.pause_end(),
            self.failover_deadline(),
            self.leaving_deadline(),
            retry,
        ];
        others.into_iter().chain([waiting]).flatten().min()
    }

    /// Gives up for those whose time has passed.
    pub(super) fn expire_blocked(&mut self, now: Instant) {
        // Before giving up, as this may be the last chance to find something.
        self.retry_blocked(now);

        while let Some(&(at, id)) = self.blocking.deadlines.first() {
            if at > now {
                return;
            }

            self.blocking.deadlines.pop_first();

            if let Some(blocked) = self.unblock(id) {
                let reply = self.timed_out(id, blocked);
                self.blocking.replies.push((id, reply));
            }
        }
    }

    /// The replies owed to clients that stopped waiting.
    pub(super) fn take_unblocked(&mut self) -> Vec<(ClientId, Reply, Option<Offset>)> {
        let mut holds = std::mem::take(&mut self.blocking.holds);
        std::mem::take(&mut self.blocking.replies)
            .into_iter()
            .map(|(id, reply)| (id, reply, holds.remove(&id)))
            .collect()
    }
}
