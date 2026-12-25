//! What the server knows about each connection.

use std::collections::BTreeSet;
use std::time::Instant;

use mio::Token;

use super::wait::{Wait, Written};
use crate::command::table::Spec;
use crate::db::{Bytes, now_ms};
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

/// When to close a connection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Close {
    /// Killed or timed out.
    Now,
    /// Once the replies have been sent.
    AfterReply,
}

/// Commands waiting for `EXEC`.
#[derive(Default)]
pub(super) struct Transaction {
    pub queued: Vec<(Spec, Args)>,
    /// A command could not be queued, so `EXEC` must refuse.
    pub failed: bool,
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
    /// `None` waits for ever.
    pub deadline: Option<Instant>,
}

/// Keys that abort the next `EXEC` if they change.
#[derive(Default)]
pub(super) struct Watch {
    pub keys: Vec<Bytes>,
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

/// State of one connection.
pub(super) struct Session {
    pub addr: String,
    pub name: String,
    /// `None` until authenticated.
    pub user: Option<String>,
    pub created: u64,
    pub active: u64,
    pub last_command: &'static str,
    pub close: Option<Close>,
    pub transaction: Option<Transaction>,
    pub watch: Watch,
    pub subscriptions: Subscriptions,
    pub blocked: Option<Blocked>,
    pub protocol: Protocol,
    /// Where the last of its writes ends.
    pub written: Written,
}

impl Session {
    pub fn new(addr: String, user: Option<String>) -> Self {
        let now = now_ms();
        Self {
            addr,
            name: String::new(),
            user,
            created: now,
            active: now,
            last_command: "NULL",
            close: None,
            transaction: None,
            watch: Watch::default(),
            subscriptions: Subscriptions::default(),
            blocked: None,
            protocol: Protocol::Resp2,
            written: Written::default(),
        }
    }
}
