//! `maxmemory-clients`: a limit on what all clients take, in their buffers and
//! their queued transactions.
//!
//! Each connection has a limit of its own, which many of them together can still
//! pass. Past this one the largest are closed until the rest fit.

use std::fmt;

use super::parse_bytes;
use super::{ClientId, Store};

/// What the clients may take between them.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum ClientMemory {
    /// As much as each may on its own.
    #[default]
    Unlimited,
    /// This many bytes.
    Bytes(usize),
    /// This much of `maxmemory`, in percent; without that, no limit.
    Percent(u8),
}

impl ClientMemory {
    /// From `0`, a size such as `100mb`, or a share such as `5%`.
    pub(super) fn parse(text: &str) -> Option<Self> {
        if let Some(share) = text.strip_suffix('%') {
            let share = share.parse().ok().filter(|s| (1..=100).contains(s))?;
            return Some(Self::Percent(share));
        }

        Some(match parse_bytes(text)? {
            0 => Self::Unlimited,
            bytes => Self::Bytes(bytes),
        })
    }

    /// The limit in bytes, with `max_memory` for the data.
    fn bytes(self, max_memory: Option<usize>) -> Option<usize> {
        match self {
            Self::Unlimited => None,
            Self::Bytes(bytes) => Some(bytes),
            Self::Percent(share) => max_memory.map(|all| all / 100 * usize::from(share)),
        }
    }
}

impl fmt::Display for ClientMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unlimited => f.write_str("0"),
            Self::Bytes(bytes) => write!(f, "{bytes}"),
            Self::Percent(share) => write!(f, "{share}%"),
        }
    }
}

impl Store {
    /// The limit, if what clients hold may be past it.
    pub(super) fn client_memory_passed(&self) -> Option<usize> {
        let max_memory = self.config.max_memory.map(std::num::NonZeroUsize::get);
        let limit = self.config.client_memory.bytes(max_memory)?;
        (self.client_bytes > limit).then_some(limit)
    }

    /// Whether a client may be closed to save memory: not a replica, which would
    /// only begin its copy again, nor one that asked to be spared.
    pub(super) fn may_be_evicted(&self, id: ClientId) -> bool {
        !self.replicas.contains_key(&id) && self.sessions.get(&id).is_some_and(|s| !s.spared)
    }
}
