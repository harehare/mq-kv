//! Holding back what clients send, for `CLIENT PAUSE` and while `FAILOVER` waits
//! for a replica. A command held back stays in the input of its connection, and
//! runs once the pause is over.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use super::{ClientId, Store};
use crate::command::table::{self, Category, Command, PubSubCmd, ServerCmd, Spec, TransactionCmd};
use crate::db::Bytes;
use crate::resp::Reply;

/// What is held back.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Scope {
    /// Whatever could reach the replicas.
    Writes,
    All,
}

#[derive(Default)]
pub(super) struct Pauses {
    /// What `CLIENT PAUSE` asked for, and until when.
    asked: Option<(Scope, Instant)>,
    /// Clients with a command held back.
    postponed: HashSet<ClientId>,
    /// The scope they were held back under.
    under: Option<Scope>,
}

fn error(message: &str) -> Reply {
    Reply::Error(message.into())
}

/// Whether replicas may be sent something for a command.
fn changes(spec: &Spec) -> bool {
    spec.category == Category::Write
        || matches!(
            spec.command,
            Command::PubSub(PubSubCmd::Publish | PubSubCmd::Spublish)
        )
}

impl Store {
    /// `CLIENT PAUSE ms [WRITE|ALL]`, given what follows `PAUSE`.
    pub(super) fn pause(&mut self, args: &[Bytes]) -> Reply {
        let (time, scope) = match args {
            [time] => (time, Scope::All),
            [time, scope] if scope.eq_ignore_ascii_case(b"ALL") => (time, Scope::All),
            [time, scope] if scope.eq_ignore_ascii_case(b"WRITE") => (time, Scope::Writes),
            [_, _] => return error("ERR CLIENT PAUSE mode must be WRITE or ALL"),
            _ => return error("ERR syntax error"),
        };
        let Some(time) = crate::resp::number(time) else {
            return error("ERR timeout is not an integer or out of range");
        };
        let Ok(time) = u64::try_from(time) else {
            return error("ERR timeout is negative");
        };
        let now = Instant::now();
        let Some(end) = now.checked_add(Duration::from_millis(time)) else {
            return error("ERR timeout is out of range");
        };

        // A pause can be made longer, but only `CLIENT UNPAUSE` makes it shorter.
        let end = self.pauses.asked.map_or(end, |(_, before)| before.max(end));
        self.pauses.asked = Some((scope, end));
        Reply::ok()
    }

    /// `CLIENT UNPAUSE`
    pub(super) fn unpause(&mut self) -> Reply {
        self.pauses.asked = None;
        Reply::ok()
    }

    fn paused(&self) -> Option<Scope> {
        let asked = self.pauses.asked.map(|(scope, _)| scope);
        let held =
            self.holds_writes_for_failover() || self.handover_end().is_some() || self.is_leaving();
        asked.or(held.then_some(Scope::Writes))
    }

    /// Whether the data is to stay as it is, but for what replicas are sent.
    pub(super) fn is_paused(&self) -> bool {
        self.paused().is_some()
    }

    /// When the pause that was asked for ends.
    pub(super) fn pause_end(&self) -> Option<Instant> {
        let asked = self.pauses.asked.map(|(_, end)| end);
        asked.into_iter().chain(self.handover_end()).min()
    }

    pub(super) fn is_postponed(&self, id: ClientId) -> bool {
        self.pauses.postponed.contains(&id)
    }

    /// Whether a command must wait, and with it all that the client sends after.
    pub(super) fn postpone(&mut self, id: ClientId, args: &[Bytes]) -> bool {
        let Some(scope) = self.paused() else {
            return false;
        };

        let Some(spec) = table::lookup(&args[0]) else {
            return false;
        };

        let held = match spec.command {
            // Or the pause could not be ended.
            Command::Server(ServerCmd::Client)
                if args
                    .get(1)
                    .is_some_and(|sub| sub.eq_ignore_ascii_case(b"UNPAUSE")) =>
            {
                false
            }
            _ if scope == Scope::All => true,
            Command::Transaction(TransactionCmd::Exec) => {
                let session = self.sessions.get(&id);
                let transaction = session.and_then(|s| s.transaction.as_ref());
                transaction.is_some_and(|t| t.queued.iter().any(|(spec, _)| changes(spec)))
            }
            _ => changes(spec),
        };

        if held {
            self.pauses.postponed.insert(id);
            self.pauses.under = Some(scope);
        }

        held
    }

    /// Forgets a client that is gone.
    pub(super) fn drop_postponed(&mut self, id: ClientId) {
        self.pauses.postponed.remove(&id);
    }

    /// The clients to go on with, once a pause is over or holds back less.
    pub(super) fn take_postponed(&mut self) -> HashSet<ClientId> {
        if self.pause_end().is_some_and(|end| end <= Instant::now()) {
            self.pauses.asked = None;
        }

        if self.pauses.postponed.is_empty() || self.paused() == self.pauses.under {
            return HashSet::new();
        }

        std::mem::take(&mut self.pauses.postponed)
    }
}
