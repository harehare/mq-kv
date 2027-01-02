//! One client: its socket, what it sent and what it is to get.

mod input;
mod output;

use std::io::{self, ErrorKind};
use std::time::{Duration, Instant};

use mio::event::Event;

use super::{ClientId, Store};
use crate::position::Offset;
use crate::resp::{self, Args, BulkLimit, Reply};
use crate::transport::Transport;

pub(super) use input::query_limit;
use input::{Ahead, Got, Input};
pub(super) use output::{Output, OutputLimit};

/// How long one client is served before the others get their turn.
pub(super) const TURN: Duration = Duration::from_millis(1);
const LARGE_REPLY: usize = 64 * 1024;
/// Read on another thread at once, if it is encrypted.
const MOST_AHEAD: usize = 256 * 1024;
/// Commands parsed there.
const COMMANDS_AHEAD: usize = 32;
/// Input a client may buffer before authenticating.
const MAX_UNAUTHENTICATED_BUFFER: usize = 64 * 1024;

pub(super) struct Connection {
    pub(super) id: ClientId,
    /// Buffer bytes last reported to the store.
    counted: usize,
    stream: Transport,
    input: Input,
    pub(super) output: Output,
    /// Its turn ended before all that it sent was read and run, which no event
    /// tells of again.
    pub(super) unfinished: bool,
    /// The other side is done, so what it sent is to be read to the end.
    ended: bool,
    /// The end of what it sent was read while a query of it ran, which is
    /// answered before it is closed.
    last_query: bool,
    pub(super) closing: bool,
    /// What another thread has read, before this is next driven.
    got: Option<Got>,
    /// What it has parsed of that.
    ahead: Ahead,
    /// Whether another thread could write, before this next sends.
    wrote: Option<bool>,
}

impl Connection {
    pub(super) fn new(id: ClientId, stream: Transport) -> Self {
        Self {
            id,
            counted: 0,
            stream,
            input: Input::default(),
            output: Output::default(),
            unfinished: false,
            ended: false,
            last_query: false,
            closing: false,
            got: None,
            ahead: Ahead::new(),
            wrote: None,
        }
    }

    /// Reads and runs what is there, leaving the replies in the output. Returns
    /// `false` once the connection should be dropped. An error is fatal to the
    /// server: the changes could not be logged.
    pub(super) fn drive(
        &mut self,
        store: &mut Store,
        chunk: &mut [u8],
        ready: Ready,
    ) -> io::Result<bool> {
        let until = Instant::now() + TURN;
        let resumed = std::mem::take(&mut self.unfinished);
        let mut more = resumed || ready != Ready::Write || self.stream.is_tls();
        self.ended |= ready == Ready::Closed;

        if resumed {
            self.process(store, until)?;
        }

        while more && !self.closing && !self.unfinished {
            let got = match self.got.take() {
                Some(got) => got,
                None => self.input.read(&mut self.stream, chunk),
            };

            if let Some(full) = got.full {
                more = full || self.ended || self.stream.is_tls();
            }

            if got.bytes > 0 {
                store.stats.net_input += got.bytes as u64;
                store.stats.reads += 1;
                self.account(store);
                self.process(store, until)?;
                self.unfinished |= more && Instant::now() >= until;
            }

            match got.result {
                Ok(0) if store.is_querying(self.id) => {
                    self.last_query = true;
                    break;
                }
                Ok(0) => self.closing = true,
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return Ok(false),
            }
        }

        Ok(true)
    }

    /// Goes on to the end of what it sent, if that was put off for a query that
    /// has now been answered.
    pub(super) fn end_if_answered(&mut self, store: &Store) {
        if self.last_query && !store.is_querying(self.id) {
            self.last_query = false;
            self.unfinished = true;
        }
    }

    /// Whether `drive` would read first, were it told that there is something.
    pub(super) fn may_read_ahead(&self) -> bool {
        !self.closing && !self.unfinished && self.got.is_none()
    }

    /// Does the first read of `drive` on another thread, and parses some of it.
    pub(super) fn read_ahead(&mut self, chunk: &mut [u8], longest: BulkLimit) {
        let mut got = self.input.read(&mut self.stream, chunk);

        // All that TLS has, or the loop would have to look for more.
        while self.stream.is_tls() && got.bytes < MOST_AHEAD && matches!(got.result, Ok(n) if n > 0)
        {
            let next = self.input.read(&mut self.stream, chunk);
            got = Got {
                bytes: got.bytes + next.bytes,
                ..next
            };
        }

        // What is there from before is still to be run, and starts the same.
        if got.bytes > 0 && self.ahead.is_empty() {
            self.input
                .parse_ahead(COMMANDS_AHEAD, longest, &mut self.ahead);
        }

        self.got = Some(got);
    }

    /// Does the writing of `send`, on another thread.
    pub(super) fn write_ahead(&mut self) {
        self.wrote = Some(self.flush().is_ok());
    }

    /// Sends what it can of the output. Returns `false` once the connection
    /// should be dropped.
    pub(super) fn send(&mut self, longest: BulkLimit) -> bool {
        let wrote = match self.wrote.take() {
            Some(wrote) => wrote,
            None => self.flush().is_ok(),
        };

        if !wrote || self.output.is_over(longest) {
            return false;
        }

        let done = self.output.unsent() == 0 && !self.stream.has_pending();
        !(self.closing && done)
    }

    pub(super) fn flush(&mut self) -> io::Result<()> {
        self.output.flush(&mut self.stream)
    }

    pub(super) fn account(&mut self, store: &mut Store) {
        let output = self.output.capacity();
        let mut now = self.input.memory() + output;

        if let Some(session) = store.sessions.get_mut(&self.id) {
            now += session.transaction.as_ref().map_or(0, |t| t.bytes());
            session.output_memory = output;
            session.memory = now;
        }

        store.client_bytes = store.client_bytes + now - self.counted;
        self.counted = now;
        let wrote = self.output.take_wrote();
        store.stats.net_output += wrote as u64;

        if wrote > 0 {
            store.stats.writes += 1;

            if store.replicas.contains_key(&self.id) {
                store.stats.net_repl_output += wrote as u64;
            }
        }

        store.replica_takes(self.id, wrote);
    }

    /// Bytes its buffers take, as last reported.
    pub(super) fn counted(&self) -> usize {
        self.counted
    }

    /// Takes what it was counted for out of the statistics, as it is closed.
    pub(super) fn forget(mut self, store: &mut Store) {
        store.client_bytes -= self.counted;
        store.stats.net_output += self.output.take_wrote() as u64;
    }

    /// Runs the whole commands in the input, stopping after the first to end past
    /// `until`.
    pub(super) fn process(&mut self, store: &mut Store, until: Instant) -> io::Result<()> {
        store.clock.restart();

        // What is left of it when this stops early is still in the input.
        let mut ahead = std::mem::take(&mut self.ahead);
        let batch = store.batch(self.id);

        if batch > 1 {
            store.prefetch(self.id, &ahead);
        }

        let longest = store.config.max_bulk;

        while !self.closing && !store.is_blocked(self.id) && !store.is_postponed(self.id) {
            match self.input.fill_gather(longest) {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    self.refuse(store, error);
                    break;
                }
            }

            if batch > 1 && ahead.is_empty() {
                self.input.parse_ahead(batch, longest, &mut ahead);
                store.prefetch(self.id, &ahead);
            }

            match self.input.take(&mut ahead, longest) {
                Ok(Some((args, source))) => {
                    // A replica only reports how far it is.
                    if store.replicas.contains_key(&self.id) {
                        store.replica_ack(self.id, &args);
                        store.clock.lap();
                    } else if args.is_empty() {
                        store.clock.lap();
                    } else if is_http(&args[0]) {
                        // A web page can make a browser send a request whose
                        // body is commands. Nothing after this may run.
                        eprintln!("mq-kv: closing a connection that sends HTTP");
                        self.closing = true;
                    } else if store.postpone(self.id, &args) {
                        self.input.put_back(args, source);
                        break;
                    } else {
                        self.answer(store, args)?;
                    }

                    if self.output.is_over(longest) || store.clock.reached(until) {
                        self.unfinished = true;
                        break;
                    }
                }
                Ok(None) => match self.start_gather(store, longest) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => self.refuse(store, error),
                },
                Err(error) => self.refuse(store, error),
            }
        }

        self.input.compact();

        let limit = if is_authenticated(store, self.id) {
            query_limit(store.config.max_bulk)
        } else {
            MAX_UNAUTHENTICATED_BUFFER
        };

        if self.input.waiting() > limit {
            store.stats.query_overflows += 1;
            self.closing = true;
        }

        Ok(())
    }

    /// Lets a long argument be read by itself, but only of one who has said who
    /// they are.
    fn start_gather(
        &mut self,
        store: &Store,
        longest: BulkLimit,
    ) -> Result<bool, resp::ProtocolError> {
        if !is_authenticated(store, self.id) || store.replicas.contains_key(&self.id) {
            return Ok(false);
        }

        self.input.start_gather(longest)
    }

    /// Tells of a request that is not valid, and closes.
    fn refuse(&mut self, store: &mut Store, error: resp::ProtocolError) {
        let error = Reply::Error(format!("ERR Protocol error: {}", error.0));
        error.encode(self.output.buffer(), store.protocol(self.id));
        self.closing = true;
    }

    /// Adds the reply of a command that ran, and what it has to wait for.
    pub(super) fn reply(&mut self, store: &mut Store, reply: &Reply, hold: Option<Offset>) {
        let before = self.output.end();

        if !store.is_silent(self.id) {
            reply.encode(self.output.buffer(), store.protocol(self.id));
        }

        if let Some(offset) = hold {
            self.output.hold(before, offset);
        }
    }

    /// Runs a command and adds its reply, if it has one yet.
    fn answer(&mut self, store: &mut Store, args: Args) -> io::Result<()> {
        // Messages sent before this command come before its reply.
        store.pubsub.take_into(self.id, self.output.buffer());

        if let Some(reply) = store.execute(self.id, args)? {
            let before = self.output.end();
            let hold = store.take_hold();
            self.reply(store, &reply, hold);

            if let Some(number) = store.take_saving() {
                self.output.wait_for_save(before, number);
            }

            // Encoding this much is not the next command's time.
            if self.output.end() - before > LARGE_REPLY {
                store.clock.restart();
            }
        }

        let session = store.sessions.get(&self.id);
        self.closing |= session.is_some_and(|s| s.quit);
        Ok(())
    }
}

fn is_authenticated(store: &Store, id: ClientId) -> bool {
    store.sessions.get(&id).is_some_and(|s| s.user.is_some())
}

/// Whether a command is how an HTTP request starts.
fn is_http(name: &[u8]) -> bool {
    name.eq_ignore_ascii_case(b"POST") || name.eq_ignore_ascii_case(b"HOST:")
}

/// What an event says a socket is ready for.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Ready {
    Read,
    /// Only for writing: a read would find nothing.
    Write,
    /// The other side is done, so what it sent is to be read to the end.
    Closed,
}

impl From<&Event> for Ready {
    fn from(event: &Event) -> Self {
        if event.is_read_closed() || event.is_write_closed() || event.is_error() {
            Self::Closed
        } else if event.is_readable() {
            Self::Read
        } else {
            Self::Write
        }
    }
}
