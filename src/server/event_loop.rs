//! Sockets and their buffers.

use crate::aof::Fsync;
use crate::position::Offset;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, ErrorKind, Read, Write};
use std::net::IpAddr;
use std::time::{Duration, Instant};

use super::keepalive::keep_alive;
use mio::event::Event;
use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token, Waker};

use super::copy::COPY_AHEAD;
use super::{ClientId, Session, Store};
use crate::db::now_ms;
use crate::resp::BulkLimit;
use crate::resp::{self, Args, Reply};
use crate::transport::Transport;

const LISTENER: Token = Token(0);
const WAKER: Token = Token(1);
const CRON_PERIOD: Duration = Duration::from_millis(100);
/// How long one client is served before the others get their turn.
const TURN: Duration = Duration::from_millis(1);
/// A client this far behind on reading replies is dropped.
const MAX_PENDING_OUTPUT: usize = 256 * 1024 * 1024;
/// The same, for messages a subscriber did not ask for one by one.
const MAX_PENDING_MESSAGES: usize = 32 * 1024 * 1024;

/// How far behind a connection may fall on reading before it is dropped.
#[derive(Debug, Clone, Copy)]
enum OutputLimit {
    /// Replies it asked for, or the stream of a replica.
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
/// Read from a socket at once.
const CHUNK: usize = 64 * 1024;
/// Read of a long argument at once, before the time of the turn is looked at.
const AT_ONCE: usize = 1024 * 1024;
/// Input parsed ahead ends with the command that reaches this many bytes.
const MAX_AHEAD: usize = 64 * 1024;
const LARGE_REPLY: usize = 64 * 1024;
/// Input a client may buffer, however low `proto-max-bulk-len` is: commands of
/// many arguments need it.
const LEAST_QUERY_BUFFER: usize = 128 * 1024 * 1024;

/// Input a client may buffer, room for a command with an argument as long as
/// one may be.
pub(super) fn query_limit(longest: BulkLimit) -> usize {
    (2 * longest.get()).max(LEAST_QUERY_BUFFER)
}
/// Input a client may buffer before authenticating.
const MAX_UNAUTHENTICATED_BUFFER: usize = 64 * 1024;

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

struct Connection {
    id: ClientId,
    /// Buffer bytes last reported to the store.
    counted: usize,
    stream: Transport,
    input: Vec<u8>,
    /// Bytes of `input` already run.
    used: usize,
    /// The command after them, if only part of it is there.
    partial: resp::Partial,
    /// A command with a long argument, which is read apart from `input`.
    gather: Option<resp::Gather>,
    output: Vec<u8>,
    /// Bytes of `output` already written.
    sent: usize,
    /// Bytes written that the statistics have not been told of.
    wrote: usize,
    /// Where in `output` sending must stop, until replicas reach an offset.
    holds: VecDeque<Hold>,
    /// Where else sending must stop, until the node file has been written.
    saving: Option<Saving>,
    /// Unsent output past which the client is dropped.
    limit: OutputLimit,
    /// Its turn ended before all that it sent was read and run, which no event
    /// tells of again.
    unfinished: bool,
    /// The other side is done, so what it sent is to be read to the end.
    ended: bool,
    closing: bool,
}

impl Connection {
    fn new(id: ClientId, stream: Transport) -> Self {
        Self {
            id,
            counted: 0,
            stream,
            input: Vec::new(),
            used: 0,
            partial: resp::Partial::default(),
            gather: None,
            output: Vec::new(),
            sent: 0,
            wrote: 0,
            holds: VecDeque::new(),
            saving: None,
            limit: OutputLimit::Replies,
            unfinished: false,
            ended: false,
            closing: false,
        }
    }

    fn unsent(&self) -> usize {
        self.output.len() - self.sent
    }

    /// Holds back what is in `output` from `start` until `offset` is reached.
    fn hold(&mut self, start: usize, offset: Offset) {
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
    fn release(&mut self, committed: Offset) {
        while self.holds.pop_front_if(|h| h.offset <= committed).is_some() {}
    }

    /// Holds back what is in `output` from `start` until the node file has the
    /// write numbered `number`.
    fn wait_for_save(&mut self, start: usize, number: u64) {
        // One hold from the earliest to the newest covers all between them.
        let start = self.saving.as_ref().map_or(start, |s| s.start);
        self.saving = Some(Saving { start, number });
    }

    fn saved(&mut self, number: u64) {
        self.saving.take_if(|s| s.number <= number);
    }

    /// Whether some of the replies must not be sent yet.
    fn is_held(&self) -> bool {
        !self.holds.is_empty() || self.saving.is_some()
    }

    /// Reads and runs what is there, leaving the replies in the output. Returns
    /// `false` once the connection should be dropped. An error is fatal to the
    /// server: the changes could not be logged.
    fn drive(&mut self, store: &mut Store, chunk: &mut [u8], ready: Ready) -> io::Result<bool> {
        let until = Instant::now() + TURN;
        let resumed = std::mem::take(&mut self.unfinished);
        let mut more = resumed || ready != Ready::Write || self.stream.is_tls();
        self.ended |= ready == Ready::Closed;

        if resumed {
            self.process(store, until)?;
        }

        while more && !self.closing && !self.unfinished {
            // A long argument is read into the memory it stays in, once what
            // came before it has been taken from the input.
            let waits = self.used == self.input.len();

            let (read, result) = match self.gather.as_mut().filter(|g| waits && g.wants_read()) {
                Some(gather) => {
                    let before = gather.len();
                    let result = gather.read_from(&mut self.stream, AT_ONCE);
                    // It stops early only for an error, such as nothing being
                    // there, or at the end of the stream, which the next read
                    // tells of.
                    more = true;
                    (gather.len() - before, result)
                }
                None => {
                    let result = self.stream.read(chunk);

                    if let Ok(n) = result {
                        // A short read emptied the socket. What comes later, the
                        // end of the stream too, is a new event.
                        more = n == chunk.len() || self.ended || self.stream.is_tls();
                        self.input.extend_from_slice(&chunk[..n]);
                    }

                    (*result.as_ref().unwrap_or(&0), result)
                }
            };

            if read > 0 {
                store.stats.net_input += read as u64;
                self.account(store);
                self.process(store, until)?;
                self.unfinished |= more && Instant::now() >= until;
            }

            match result {
                Ok(0) => self.closing = true,
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return Ok(false),
            }
        }

        Ok(true)
    }

    /// Sends what it can of the output. Returns `false` once the connection should
    /// be dropped.
    fn send(&mut self, longest: BulkLimit) -> bool {
        if self.flush().is_err() || self.unsent() > self.limit.bytes(longest) {
            return false;
        }

        let done = self.unsent() == 0 && !self.stream.has_pending();
        !(self.closing && done)
    }

    fn account(&mut self, store: &mut Store) {
        // What has come of a long argument, not what it claims to be.
        let gathered = self.gather.as_ref().map_or(0, resp::Gather::len);
        let now = self.input.capacity() + self.output.capacity() + gathered;
        store.client_bytes = store.client_bytes + now - self.counted;
        self.counted = now;
        store.stats.net_output += std::mem::take(&mut self.wrote) as u64;
    }

    /// Runs the whole commands in the input, stopping after the first to end past
    /// `until`.
    fn process(&mut self, store: &mut Store, until: Instant) -> io::Result<()> {
        store.clock.restart();

        // Parsed but not run yet. What is left of it when this stops early is
        // still in the input.
        let mut ahead = VecDeque::new();
        let batch = store.batch(self.id);
        let longest = store.config.max_bulk;

        while !self.closing && !store.is_blocked(self.id) && !store.is_postponed(self.id) {
            if let Some(gather) = self.gather.as_mut().filter(|g| !g.is_whole()) {
                match gather.take(&self.input[self.used..], longest) {
                    Ok(n) => self.used += n,
                    Err(error) => {
                        self.refuse(store, error);
                        break;
                    }
                }

                if !gather.is_whole() {
                    break;
                }
            }

            if batch > 1 && ahead.is_empty() && !self.partial.is_open() && self.gather.is_none() {
                ahead.reserve(batch);
                parse_ahead(&self.input[self.used..], batch, longest, &mut ahead);
                store.prefetch(self.id, &ahead);
            }

            // Nothing of the input belongs to one that was gathered.
            let gathered = self.gather.take().map(|g| (g.into_args(), 0));
            let next = gathered.or_else(|| ahead.pop_front()).map_or_else(
                // Cut short or wrong.
                || self.partial.parse(&self.input[self.used..], longest),
                |command| Ok(Some(command)),
            );

            match next {
                Ok(Some((args, n))) => {
                    self.used += n;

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
                        // Left in the input, or kept whole.
                        match n {
                            0 => self.gather = Some(resp::Gather::whole(args)),
                            n => self.used -= n,
                        }
                        break;
                    } else {
                        self.answer(store, args)?;
                    }

                    if self.unsent() > self.limit.bytes(longest) {
                        self.unfinished = true;
                        break;
                    }

                    if store.clock.reached(until) {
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

        // Moving the rest down only once it is the smaller part.
        if self.used >= self.input.len() - self.used {
            self.input.drain(..self.used);
            self.used = 0;
        }

        let authenticated = store
            .sessions
            .get(&self.id)
            .is_some_and(|s| s.user.is_some());
        let limit = if authenticated {
            query_limit(store.config.max_bulk)
        } else {
            MAX_UNAUTHENTICATED_BUFFER
        };

        let gathered = self.gather.as_ref().map_or(0, resp::Gather::len);

        if self.input.len() - self.used + gathered > limit {
            self.closing = true;
        }

        Ok(())
    }

    /// Reads the command that is in the input in part by itself from here on, if
    /// it waits for a long argument. Only for one who has said who they are.
    fn start_gather(
        &mut self,
        store: &Store,
        longest: BulkLimit,
    ) -> Result<bool, resp::ProtocolError> {
        let known = store
            .sessions
            .get(&self.id)
            .is_some_and(|s| s.user.is_some());

        if !known || store.replicas.contains_key(&self.id) {
            return Ok(false);
        }

        let rest = &self.input[self.used..];
        self.gather = resp::Gather::start(&mut self.partial, rest, longest)?;

        if self.gather.is_some() {
            self.used = self.input.len();
        }

        Ok(self.gather.is_some())
    }

    /// Tells of a request that is not valid, and closes.
    fn refuse(&mut self, store: &mut Store, error: resp::ProtocolError) {
        let error = Reply::Error(format!("ERR Protocol error: {}", error.0));
        error.encode(&mut self.output, store.protocol(self.id));
        self.closing = true;
    }

    /// Runs a command and adds its reply, if it has one yet.
    fn answer(&mut self, store: &mut Store, args: Args) -> io::Result<()> {
        // Messages sent before this command come before its reply.
        store.pubsub.take_into(self.id, &mut self.output);

        if let Some(reply) = store.execute(self.id, args)? {
            let before = self.output.len();

            if !store.is_silent(self.id) {
                reply.encode(&mut self.output, store.protocol(self.id));
            }

            if let Some(offset) = store.take_hold() {
                self.hold(before, offset);
            }

            if let Some(number) = store.take_saving() {
                self.wait_for_save(before, number);
            }

            // Encoding this much is not the next command's time.
            if self.output.len() - before > LARGE_REPLY {
                store.clock.restart();
            }
        }

        let session = store.sessions.get(&self.id);
        self.closing |= session.is_some_and(|s| s.quit);
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        let replicas = self.holds.front().map(|h| h.start);
        let saving = self.saving.as_ref().map(|s| s.start);
        let end = replicas.into_iter().chain(saving).min();
        let end = end.unwrap_or(self.output.len());

        while self.sent < end {
            match self.stream.write(&self.output[self.sent..end]) {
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
            self.output.drain(..self.sent);

            for hold in &mut self.holds {
                hold.start -= self.sent;
            }

            if let Some(saving) = &mut self.saving {
                saving.start -= self.sent;
            }

            self.sent = 0;
        }

        // Gives back what a large reply needed.
        if self.output.is_empty() && self.output.capacity() > 1024 * 1024 {
            self.output.shrink_to(16 * 1024);
        }

        self.stream.pump()
    }
}

/// Whether a command is how an HTTP request starts.
fn is_http(name: &[u8]) -> bool {
    name.eq_ignore_ascii_case(b"POST") || name.eq_ignore_ascii_case(b"HOST:")
}

/// Parses the next whole commands in `input`, up to `batch`, with the length of
/// each.
fn parse_ahead(input: &[u8], batch: usize, limit: BulkLimit, ahead: &mut VecDeque<(Args, usize)>) {
    let mut used = 0;

    while ahead.len() < batch && used < MAX_AHEAD {
        let Ok(Some((args, n))) = resp::parse_within(&input[used..], limit) else {
            return;
        };

        used += n;
        ahead.push_back((args, n));
    }
}

/// What an event says a socket is ready for.
#[derive(Clone, Copy, PartialEq)]
enum Ready {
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

struct Server {
    poll: Poll,
    /// What was just read, for any connection.
    chunk: Box<[u8]>,
    store: Store,
    connections: HashMap<Token, Connection>,
    next_token: usize,
    /// Connections that may have replies held back.
    held: HashSet<Token>,
    /// Connections to go on with in the next turn.
    unfinished: HashSet<Token>,
    /// Connections with replies that may tell of changes not logged yet.
    answered: Vec<Token>,
    /// When the first of those got its turn.
    answered_at: Instant,
    /// Connections may be waiting that could not be accepted.
    refused: bool,
}

impl Server {
    fn accept_all(&mut self, listeners: &[TcpListener]) -> io::Result<()> {
        listeners
            .iter()
            .try_for_each(|listener| self.accept(listener))
    }

    fn accept(&mut self, listener: &TcpListener) -> io::Result<()> {
        loop {
            let (mut socket, addr) = match listener.accept() {
                Ok(accepted) => accepted,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(()),
                // Only that one is gone.
                Err(e) if e.kind() == ErrorKind::ConnectionAborted => continue,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    // Such as running out of file descriptors. No event tells
                    // when there are some again.
                    if !self.refused {
                        eprintln!("mq-kv: accept: {e}");
                    }

                    self.refused = true;
                    return Ok(());
                }
            };
            self.refused = false;

            let store = &mut self.store;
            store.stats.connections += 1;

            if self.connections.len() >= store.config.max_clients {
                store.stats.rejected += 1;

                if store.config.tls.is_none() {
                    let _ = socket.write(b"-ERR max number of clients reached\r\n");
                }

                continue;
            }

            // Without it the client is served all the same.
            if let Some(idle) = store.config.tcp_keepalive
                && let Err(e) = keep_alive(&socket, idle)
            {
                eprintln!("mq-kv: cannot keep a connection alive: {e}");
            }

            if store.config.protected_mode
                && store.acl.anonymous().is_some()
                && is_remote(addr.ip())
            {
                store.stats.rejected += 1;

                if store.config.tls.is_none() {
                    let _ = socket.write(PROTECTED);
                }

                continue;
            }

            self.next_token += 1;
            let token = Token(self.next_token);
            let id = ClientId::from(token);
            let local = socket.local_addr().map_or(String::new(), |a| a.to_string());
            let mut stream = Transport::new(socket, store.config.tls.as_ref())?;
            stream.register(self.poll.registry(), token)?;
            self.connections.insert(token, Connection::new(id, stream));
            let user = store.acl.anonymous().map(String::from);
            store
                .sessions
                .insert(id, Session::new(addr.to_string(), local, user));
        }
    }

    fn close(&mut self, id: ClientId) {
        // Dropping the stream also deregisters it.
        if let Some(connection) = self.connections.remove(&id.token()) {
            self.store.client_bytes -= connection.counted;
            self.store.stats.net_output += connection.wrote as u64;
        }

        self.store.disconnect(id);
    }

    fn ready(&mut self, token: Token, ready: Ready) -> io::Result<()> {
        let Some(connection) = self.connections.get_mut(&token) else {
            return Ok(());
        };

        if connection.drive(&mut self.store, &mut self.chunk, ready)? {
            self.answer_soon(token)
        } else {
            let id = connection.id;
            self.close(id);
            Ok(())
        }
    }

    /// Has the replies of a connection sent, once what they tell of is logged.
    ///
    /// That is done for many at once, as each write to the log takes a system
    /// call. The first is not kept waiting for much longer than one turn.
    ///
    /// With `always` each takes a wait for the disk too, far longer than a turn,
    /// so all that has arrived is run first and waits for one.
    fn answer_soon(&mut self, token: Token) -> io::Result<()> {
        if self.answered.is_empty() {
            self.answered_at = Instant::now();
        }

        self.answered.push(token);

        let at_once = match &self.store.aof {
            None => true,
            Some(aof) => aof.policy() != Fsync::Always && self.answered_at.elapsed() >= TURN,
        };

        if at_once {
            self.answer()?;
        }

        Ok(())
    }

    /// Logs what was run, and only then sends the replies.
    fn answer(&mut self) -> io::Result<()> {
        self.store.commit()?;

        for token in std::mem::take(&mut self.answered) {
            let Some(connection) = self.connections.get_mut(&token) else {
                continue;
            };

            let keep = connection.send(self.store.config.max_bulk);
            connection.account(&mut self.store);

            if !keep {
                let id = connection.id;
                self.close(id);
                continue;
            }

            if connection.is_held() {
                self.held.insert(token);
            }

            if connection.unfinished {
                self.unfinished.insert(token);
            }
        }

        Ok(())
    }

    /// Adds `data` to a connection's output, dropping it if too far behind.
    fn push(&mut self, id: ClientId, data: &mut Vec<u8>, limit: Option<OutputLimit>) {
        let longest = self.store.config.max_bulk;
        let Some(connection) = self.connections.get_mut(&id.token()) else {
            return;
        };

        if let Some(limit) = limit {
            connection.limit = limit;
        }

        connection.output.append(data);
        let failed =
            connection.flush().is_err() || connection.unsent() > connection.limit.bytes(longest);
        connection.account(&mut self.store);

        if failed {
            eprintln!("mq-kv: dropping a client that fell behind");
            self.close(id);
        }
    }

    /// Replies to clients that stopped waiting, and runs what they sent meanwhile.
    fn resume(&mut self) -> io::Result<()> {
        for id in self.store.take_postponed() {
            if let Some(connection) = self.connections.get_mut(&id.token()) {
                connection.process(&mut self.store, Instant::now() + TURN)?;
                self.answer_soon(id.token())?;
            }
        }

        loop {
            let unblocked = self.store.take_unblocked();

            if unblocked.is_empty() {
                return self.answer();
            }

            for (id, reply, hold) in unblocked {
                let Some(connection) = self.connections.get_mut(&id.token()) else {
                    continue;
                };

                let before = connection.output.len();

                if !self.store.is_silent(id) {
                    reply.encode(&mut connection.output, self.store.protocol(id));
                }

                if let Some(offset) = hold {
                    connection.hold(before, offset);
                }

                connection.process(&mut self.store, Instant::now() + TURN)?;
                self.answer_soon(id.token())?;
            }
        }
    }

    /// Sends the replies that replicas or the disk have caught up with, and closes those
    /// that waited too long: whether their writes survive is not known.
    fn release(&mut self) {
        let abandoned = self.store.take_abandoned();
        let committed = self.store.advance_committed();
        let saved = self.store.saved();
        let mut closing = Vec::new();

        self.held.retain(|token| {
            let Some(connection) = self.connections.get_mut(token) else {
                return false;
            };
            if let Some(committed) = committed.filter(|_| !abandoned) {
                connection.release(committed);
            }

            connection.saved(saved);
            let waiting = connection.is_held();
            let given_up = connection
                .holds
                .front()
                .is_some_and(|h| abandoned || self.store.sync_timed_out(h.since));

            if given_up
                || connection.flush().is_err()
                || (!waiting && connection.closing && connection.unsent() == 0)
            {
                closing.push(connection.id);
                return false;
            }

            waiting || connection.unsent() > 0
        });

        for id in closing {
            self.close(id);
        }
    }

    /// Replicas ready for more of their copy. The others are heard from once their
    /// connection has taken what it has.
    fn copies_due(&self) -> Vec<ClientId> {
        let mut copying = self.store.copying();
        copying.retain(|id| {
            let connection = self.connections.get(&id.token());
            connection.is_some_and(|c| c.unsent() < COPY_AHEAD)
        });
        copying
    }

    /// Hands out what accumulated for replicas and subscribers.
    fn deliver(&mut self) {
        let streams: Vec<(ClientId, Vec<u8>)> = self
            .store
            .replicas
            .iter_mut()
            .filter(|(_, r)| !r.stream.is_empty())
            .map(|(&id, r)| (id, std::mem::take(&mut r.stream)))
            .collect();
        for (id, mut stream) in streams {
            self.push(id, &mut stream, None);
        }

        self.store.tell_broadcasters();

        for (id, mut messages) in self.store.pubsub.take_all() {
            // One that tracks keys also gets replies, which may be larger.
            let limit = (!self.store.tracking.is_on(id)).then_some(OutputLimit::Messages);
            self.push(id, &mut messages, limit);
        }
    }

    fn close_requested(&mut self) {
        for id in std::mem::take(&mut self.store.doomed) {
            if let Some(connection) = self.connections.get_mut(&id.token()) {
                // A client that killed itself still gets the reply.
                let _ = connection.flush();
            }

            self.close(id);
        }
    }
}

/// What a connection refused by protected mode is told.
const PROTECTED: &[u8] = b"-DENIED mq-kv is in protected mode: no password is set, so only this \
machine may connect. Set one with --requirepass or MQKV_PASSWORD, or start with \
--protected-mode no.\r\n";

/// Whether an address is of another machine, or of another interface than the
/// loopback.
fn is_remote(ip: IpAddr) -> bool {
    // An IPv4 loopback address may come wrapped in an IPv6 one.
    !ip.to_canonical().is_loopback()
}

/// Serves clients on `listener` until a fatal error.
pub fn run(listener: TcpListener, store: Store) -> io::Result<()> {
    run_all(vec![listener], store)
}

/// Like `run`, on several addresses. The port of the first is the one told of.
pub fn run_all(mut listeners: Vec<TcpListener>, mut store: Store) -> io::Result<()> {
    let poll = Poll::new()?;
    let mut events = Events::with_capacity(1024);
    // Under one token: whichever has someone waiting, all are asked.
    for listener in &mut listeners {
        poll.registry()
            .register(listener, LISTENER, Interest::READABLE)?;
    }

    store.port = listeners
        .first()
        .and_then(|listener| listener.local_addr().ok())
        .map(|addr| addr.port());
    store.set_waker(Waker::new(poll.registry(), WAKER)?);
    let mut server = Server {
        poll,
        chunk: vec![0; CHUNK].into(),
        store,
        connections: HashMap::new(),
        next_token: WAKER.0,
        held: HashSet::new(),
        unfinished: HashSet::new(),
        answered: Vec::new(),
        answered_at: Instant::now(),
        refused: false,
    };
    let mut last_cron = Instant::now();

    loop {
        let busy = !server.unfinished.is_empty()
            || !server.copies_due().is_empty()
            || server.store.has_file_copies_due();
        let wait = server.store.next_deadline().map_or(CRON_PERIOD, |at| {
            at.saturating_duration_since(Instant::now())
                .min(CRON_PERIOD)
        });
        let wait = server.store.expire_wait().map_or(wait, |w| w.min(wait));
        let wait = if busy { Duration::ZERO } else { wait };

        if let Err(e) = server.poll.poll(&mut events, Some(wait)) {
            if e.kind() == ErrorKind::Interrupted {
                continue;
            }

            return Err(e);
        }

        let unfinished = std::mem::take(&mut server.unfinished);

        for event in &events {
            match event.token() {
                LISTENER => server.accept_all(&listeners)?,
                WAKER => {
                    server.store.apply_upstream();
                    server.store.commit()?;
                    server.store.acknowledge();
                    server.store.count_votes();
                }
                token => server.ready(token, event.into())?,
            }
        }

        for token in unfinished {
            server.ready(token, Ready::Read)?;
        }

        server.answer()?;

        if last_cron.elapsed() >= CRON_PERIOD {
            server.store.cron()?;

            if server.refused {
                server.accept_all(&listeners)?;
            }

            last_cron = Instant::now();
        }

        server.store.catch_up()?;
        server.store.expire_blocked(Instant::now());
        // A pop made for a waiter is logged before it can see the reply.
        server.store.commit()?;
        server.store.serve_waiting();
        server.resume()?;
        server.release();
        // After it, so that the replies to what the replica has are sent.
        server.store.tend_failover();
        server.store.tend_transfers();
        server.store.request_acks();

        for id in server.copies_due() {
            server.store.copy_more(id);
        }

        server.store.copy_more_to_files();

        server.deliver();
        server.close_requested();
        server.store.stop_if_asked();

        if server.store.stopping {
            return Ok(());
        }
    }
}
