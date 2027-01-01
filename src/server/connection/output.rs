//! What is to be sent to a connection, and what of it has to wait first.

use std::collections::VecDeque;
use std::io::{self, ErrorKind, Write};

use crate::db::now_ms;
use crate::position::Offset;
use crate::resp::BulkLimit;
use crate::transport::Transport;

/// The most one write is given on Windows.
const WINDOWS_WRITE: usize = 64 * 1024;

/// Fewer bytes are sent sooner than a thread takes them up.
const LEAST_LENT: usize = 16 * 1024;
/// A client this far behind on reading replies is dropped.
const MAX_PENDING_OUTPUT: usize = 256 * 1024 * 1024;
/// The same, for messages a subscriber did not ask for one by one.
const MAX_PENDING_MESSAGES: usize = 32 * 1024 * 1024;
/// A buffer this large is given back once it is empty.
const LARGE_BUFFER: usize = 1024 * 1024;

/// How far behind a connection may fall on reading before it is dropped.
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::server) enum OutputLimit {
    /// Replies it asked for, or the stream of a replica.
    #[default]
    Replies,
    /// Messages of what it subscribed to.
    Messages,
}

impl OutputLimit {
    /// In bytes. A reply or a command in a stream may be as long as an argument,
    /// which is room it needs on top.
    fn bytes(self, longest: BulkLimit) -> usize {
        match self {
            Self::Replies => MAX_PENDING_OUTPUT + longest.get(),
            Self::Messages => MAX_PENDING_MESSAGES,
        }
    }
}

/// Replies from `start` on wait for `offset`.
struct Hold {
    start: usize,
    offset: Offset,
    since: u64,
}

/// Replies from `start` on wait for the write numbered `number`.
struct Saving {
    start: usize,
    number: u64,
}

/// The replies and messages of one connection.
#[derive(Default)]
pub(in crate::server) struct Output {
    bytes: Vec<u8>,
    /// Bytes of `bytes` already written.
    sent: usize,
    /// Bytes a thread has to write, which go before `bytes`; none are written
    /// here meanwhile.
    away: usize,
    /// Bytes written that the statistics have not been told of.
    wrote: usize,
    /// Where sending must stop, until replicas reach an offset.
    holds: VecDeque<Hold>,
    /// Where else it must stop, until the node file has been written.
    saving: Option<Saving>,
    /// Unsent bytes past which the client is dropped.
    limit: OutputLimit,
}

impl Output {
    /// To add to.
    pub(in crate::server) fn buffer(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }

    /// Where what is added next starts.
    pub(in crate::server) fn end(&self) -> usize {
        self.bytes.len()
    }

    pub(in crate::server) fn unsent(&self) -> usize {
        self.bytes.len() - self.sent + self.away
    }

    pub(in crate::server) fn capacity(&self) -> usize {
        self.bytes.capacity() + self.away
    }

    pub(in crate::server) fn set_limit(&mut self, limit: OutputLimit) {
        self.limit = limit;
    }

    /// Whether the other side has fallen too far behind, with arguments as long
    /// as `longest`.
    pub(in crate::server) fn is_over(&self, longest: BulkLimit) -> bool {
        self.unsent() > self.limit.bytes(longest)
    }

    /// Holds back what is there from `start` until `offset` is reached.
    pub(in crate::server) fn hold(&mut self, start: usize, offset: Offset) {
        // An earlier hold that reaches as far covers this one.
        if self.holds.back().is_none_or(|h| h.offset < offset) {
            let since = now_ms();
            self.holds.push_back(Hold {
                start,
                offset,
                since,
            });
        }
    }

    /// Lets go of what waited for offsets up to `committed`.
    pub(in crate::server) fn release(&mut self, committed: Offset) {
        while self.holds.pop_front_if(|h| h.offset <= committed).is_some() {}
    }

    /// Holds back what is there from `start` until the node file has the write
    /// numbered `number`.
    pub(in crate::server) fn wait_for_save(&mut self, start: usize, number: u64) {
        // One hold from the earliest to the newest covers all between them.
        let start = self.saving.as_ref().map_or(start, |s| s.start);
        self.saving = Some(Saving { start, number });
    }

    /// The node file has the writes up to `number`.
    pub(in crate::server) fn saved(&mut self, number: u64) {
        self.saving.take_if(|s| s.number <= number);
    }

    /// Whether some of it must not be sent yet.
    pub(in crate::server) fn is_held(&self) -> bool {
        !self.holds.is_empty() || self.saving.is_some()
    }

    /// Since when the oldest wait for replicas has lasted.
    pub(in crate::server) fn held_since(&self) -> Option<u64> {
        self.holds.front().map(|h| h.since)
    }

    /// The bytes written since this was last asked.
    pub(in crate::server) fn take_wrote(&mut self) -> usize {
        std::mem::take(&mut self.wrote)
    }

    /// Takes all there is for a thread to write, if there is enough of it and
    /// nothing has to wait.
    pub(in crate::server) fn lend(&mut self) -> Option<Vec<u8>> {
        let ready = self.away == 0 && self.sent == 0 && !self.is_held();

        (ready && self.bytes.len() >= LEAST_LENT).then(|| {
            self.away = self.bytes.len();
            std::mem::take(&mut self.bytes)
        })
    }

    /// Takes back what was lent, of which `written` bytes are gone.
    pub(in crate::server) fn take_back(&mut self, mut lent: Vec<u8>, written: usize) {
        self.away = 0;
        self.wrote += written;
        lent.drain(..written);

        if !lent.is_empty() {
            let left = lent.len();
            lent.append(&mut self.bytes);
            self.bytes = lent;

            for hold in &mut self.holds {
                hold.start += left;
            }

            if let Some(saving) = &mut self.saving {
                saving.start += left;
            }
        } else if self.bytes.is_empty() && lent.capacity() <= LARGE_BUFFER {
            // Used again for what comes next.
            self.bytes = lent;
        }
    }

    /// Writes what may be sent and the socket takes.
    pub(in crate::server) fn flush(&mut self, stream: &mut Transport) -> io::Result<()> {
        // What a thread has goes first.
        if self.away > 0 {
            return Ok(());
        }

        let replicas = self.holds.front().map(|h| h.start);
        let saving = self.saving.as_ref().map(|s| s.start);
        let end = replicas.into_iter().chain(saving).min();
        let end = end.unwrap_or(self.bytes.len());

        while self.sent < end {
            // Windows takes all of a buffer at once, however large, and what
            // the other end has not read would then not be seen here.
            let upto = if cfg!(windows) {
                end.min(self.sent + WINDOWS_WRITE)
            } else {
                end
            };

            match stream.write(&self.bytes[self.sent..upto]) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(n) => {
                    self.sent += n;
                    self.wrote += n;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }

        // Moving the rest down only once it is the smaller part.
        if self.sent >= self.unsent() {
            self.bytes.drain(..self.sent);

            for hold in &mut self.holds {
                hold.start -= self.sent;
            }

            if let Some(saving) = &mut self.saving {
                saving.start -= self.sent;
            }

            self.sent = 0;
        }

        // Gives back what a large reply needed.
        if self.bytes.is_empty() && self.bytes.capacity() > LARGE_BUFFER {
            self.bytes.shrink_to(16 * 1024);
        }

        stream.pump()
    }
}
