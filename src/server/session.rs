//! What the server knows about each connection.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use mio::Token;

use super::wait::{Wait, Written};
use crate::command::table::{Command, ConnectionCmd, Spec};
use crate::db::{Bytes, DbIndex, now_ms};
use crate::position::Offset;
use crate::resp::{Args, Protocol, Reply};

/// Identifies a connection; never reused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct ClientId(u64);

impl From<Token> for ClientId {
    fn from(token: Token) -> Self {
        Self(token.0 as u64)
    }
}

impl ClientId {
    pub fn token(self) -> Token {
        Token(self.0 as usize)
    }

    /// As shown to clients.
    pub fn number(self) -> u64 {
        self.0
    }
}

/// Commands waiting for `EXEC`.
#[derive(Default)]
pub(super) struct Transaction {
    pub queued: Vec<(Spec, Args)>,
    /// A command could not be queued, so `EXEC` must refuse.
    pub failed: bool,
    /// The database that the commands queued so far lead to, if they select one.
    pub db: Option<DbIndex>,
    /// The bytes of the queued arguments.
    bytes: usize,
}

impl Transaction {
    /// The bytes of the queued arguments.
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Queues a command, unless its arguments take the whole past `limit`.
    pub(super) fn push(&mut self, spec: Spec, args: Args, limit: usize) -> bool {
        let bytes = args.iter().map(|a| a.len() + size_of::<Bytes>()).sum();
        let total = self.bytes.saturating_add(bytes);

        if total > limit {
            return false;
        }

        if spec.command == Command::Connection(ConnectionCmd::Select) {
            self.db = args.get(1).and_then(|n| DbIndex::parse(n)).or(self.db);
        }

        self.bytes = total;
        self.queued.push((spec, args));
        true
    }
}

/// What is done of a command on another thread.
pub(super) struct Querying {
    /// Gone with the client, and the query is then not run.
    pub _wanted: Arc<()>,
    pub number: u64,
    /// The offset that its reply must wait for.
    pub hold: Option<Offset>,
}

/// A command waiting for data.
pub(super) struct Blocked {
    pub spec: Spec,
    pub args: Args,
    /// The keys it waits for.
    pub keys: Vec<Bytes>,
    /// The reply if it times out.
    pub empty: Reply,
    /// Set for `WAIT` and `WAITAOF`, which wait for no key.
    pub wait: Option<Wait>,
    /// Set for `MD.*`, which wait for a thread.
    pub query: Option<Querying>,
    /// `None` waits for ever.
    pub deadline: Option<Instant>,
    /// When to run it again though no key of it was written.
    pub retry: Option<Instant>,
}

/// Keys that abort the next `EXEC` if they change.
#[derive(Default)]
pub(super) struct Watch {
    pub keys: Vec<(DbIndex, Bytes)>,
    pub changed: bool,
}

/// What one client is subscribed to.
#[derive(Default)]
pub(super) struct Subscriptions {
    pub channels: BTreeSet<Bytes>,
    pub patterns: BTreeSet<Bytes>,
    /// Channels of `SSUBSCRIBE`, which are counted apart.
    pub shards: BTreeSet<Bytes>,
}

impl Subscriptions {
    pub fn count(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }
}

/// Whether a client gets replies, as set with `CLIENT REPLY`.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(super) enum Replies {
    #[default]
    On,
    Off,
    /// `CLIENT REPLY SKIP` itself is running.
    Skipping,
    /// The next one is left out.
    SkipNext,
}

/// State of one connection.
pub(super) struct Session {
    pub addr: String,
    /// The address it connected to.
    pub local: String,
    /// The database it has selected.
    pub db: DbIndex,
    pub name: String,
    /// What the client's library says of itself.
    pub library: String,
    pub library_version: String,
    /// It said that it can be sent elsewhere.
    pub redirects: bool,
    /// `CLIENT NO-EVICT`: not closed for `maxmemory-clients`.
    pub spared: bool,
    /// `None` until authenticated.
    pub user: Option<String>,
    pub created: u64,
    pub active: u64,
    pub last_command: &'static str,
    /// The subcommand of it, if it takes one.
    pub last_subcommand: Option<&'static str>,
    /// What its output buffer takes, as last reported.
    pub output_memory: usize,
    /// What it takes in all, as last reported.
    pub memory: usize,
    /// `QUIT` was run: close once the replies have been sent.
    pub quit: bool,
    /// Told by `READONLY`, in cluster mode, that a replica may answer reads.
    pub readonly: bool,
    /// Told by `ASKING`: the next command may go to a slot being imported.
    pub asking: bool,
    pub transaction: Option<Transaction>,
    pub watch: Watch,
    pub subscriptions: Subscriptions,
    pub blocked: Option<Blocked>,
    pub replies: Replies,
    pub protocol: Protocol,
    /// Where the last of its writes ends.
    pub written: Written,
}

impl Session {
    /// Whether it watches `key` of `db`.
    pub fn watches(&self, db: DbIndex, key: &[u8]) -> bool {
        self.watch.keys.iter().any(|(d, k)| *d == db && k == key)
    }

    pub fn new(addr: String, local: String, user: Option<String>) -> Self {
        let now = now_ms();
        Self {
            addr,
            local,
            db: DbIndex::FIRST,
            name: String::new(),
            library: String::new(),
            library_version: String::new(),
            redirects: false,
            spared: false,
            user,
            created: now,
            active: now,
            last_command: "NULL",
            last_subcommand: None,
            output_memory: 0,
            memory: 0,
            quit: false,
            readonly: false,
            asking: false,
            transaction: None,
            watch: Watch::default(),
            subscriptions: Subscriptions::default(),
            blocked: None,
            replies: Replies::On,
            protocol: Protocol::Resp2,
            written: Written::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::table;

    #[test]
    fn a_transaction_holds_so_much_and_no_more() {
        let args: Args = vec![b"GET".to_vec(), vec![b'k'; 100]];
        let spec = table::classify(&args).unwrap();
        let mut transaction = Transaction::default();
        assert!(transaction.push(spec, args.clone(), 200));
        assert!(!transaction.push(spec, args, 200));
        assert_eq!(transaction.queued.len(), 1);
    }
}
