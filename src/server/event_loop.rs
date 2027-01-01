//! The loop over the sockets: who is served when, and what goes to whom.

use crate::aof::Fsync;
use crate::hash::Trusted;
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::io::{self, ErrorKind, Write};
use std::net::IpAddr;
use std::time::{Duration, Instant};

use super::connection::{Connection, OutputLimit, Ready, TURN};
use super::io_threads::{IoThreads, Work};
use super::keepalive::keep_alive;
use mio::net::TcpListener;
use mio::{Events, Poll, Token, Waker};

use super::copy::COPY_AHEAD;
use super::{ClientId, Session, Store};
use crate::transport::{Listener, Socket, Transport};

const LISTENER: Token = Token(0);
const WAKER: Token = Token(1);
pub(super) const CRON_PERIOD: Duration = Duration::from_millis(100);
/// Read from a socket at once.
const CHUNK: usize = 64 * 1024;

struct Server {
    poll: Poll,
    /// What was just read, for any connection.
    chunk: Box<[u8]>,
    store: Store,
    connections: HashMap<Token, Box<Connection>, Trusted>,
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
    /// Threads that read and write, if there is to be more than the one that does
    /// the rest.
    io: Option<IoThreads>,
}

impl Server {
    fn accept_all(&mut self, listeners: &[Listener]) -> io::Result<()> {
        listeners
            .iter()
            .try_for_each(|listener| self.accept(listener))
    }

    fn accept(&mut self, listener: &Listener) -> io::Result<()> {
        loop {
            let (socket, from) = match listener.accept() {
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
                    let _ = (&socket).write(b"-ERR max number of clients reached\r\n");
                }

                continue;
            }

            // Without it the client is served all the same.
            if let Some(idle) = store.config.tcp_keepalive
                && let Socket::Tcp(stream) = &socket
                && let Err(e) = keep_alive(stream, idle)
            {
                eprintln!("mq-kv: cannot keep a connection alive: {e}");
            }

            if store.config.protected_mode
                && store.acl.anonymous().is_some()
                && from.is_some_and(|from| is_remote(from.ip()))
            {
                store.stats.rejected += 1;

                if store.config.tls.is_none() {
                    let _ = (&socket).write(PROTECTED);
                }

                continue;
            }

            self.next_token += 1;
            let token = Token(self.next_token);
            let id = ClientId::from(token);
            // As Valkey names those who come through a file, which it serves
            // without TLS.
            let (addr, local, tls) = match (&socket, listener) {
                #[cfg(unix)]
                (_, Listener::Unix(_, path)) => {
                    let name = format!("{}:0", path.display());
                    (name.clone(), name, None)
                }
                (Socket::Tcp(stream), _) => (
                    from.map_or(String::new(), |a| a.to_string()),
                    stream.local_addr().map_or(String::new(), |a| a.to_string()),
                    store.config.tls.as_ref(),
                ),
                #[cfg(unix)]
                (Socket::Unix(_), Listener::Tcp(_)) => unreachable!("it came over TCP"),
            };
            let mut stream = Transport::new(socket, tls)?;
            stream.register(self.poll.registry(), token)?;
            self.connections
                .insert(token, Box::new(Connection::new(id, stream)));
            let user = store.acl.anonymous().map(String::from);
            store.sessions.insert(id, Session::new(addr, local, user));
        }
    }

    fn close(&mut self, id: ClientId) {
        // Dropping the stream also deregisters it.
        if let Some(connection) = self.connections.remove(&id.token()) {
            connection.forget(&mut self.store);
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

    /// Serves connections that sent something, with `io` reading and writing.
    /// Those of `events` that are left to be served as ever are returned.
    fn serve_with(
        &mut self,
        io: &mut IoThreads,
        events: Vec<(Token, Ready)>,
    ) -> io::Result<Vec<(Token, Ready)>> {
        let mut ready: HashMap<Token, Ready, Trusted> = HashMap::default();
        let mut others = Vec::new();

        for (token, what) in events {
            let connection = self.connections.get(&token);

            if what == Ready::Write || !connection.is_some_and(|c| c.may_read_ahead()) {
                others.push((token, what));
            } else if what == Ready::Closed || !ready.contains_key(&token) {
                // The end of the stream may come as an event of its own.
                ready.insert(token, what);
            }
        }

        if !IoThreads::is_worth(ready.len()) {
            others.extend(ready);
            return Ok(others);
        }

        let out = ready.keys().filter_map(|t| self.connections.remove(t));
        io.lay_out(Work::Read(self.store.config.max_bulk), out.collect());

        loop {
            while let Some(batch) = io.next(&mut self.chunk) {
                for mut connection in batch.connections {
                    let (id, token) = (connection.id, connection.id.token());
                    let keep = match batch.work {
                        Work::Read(_) => {
                            connection.drive(&mut self.store, &mut self.chunk, ready[&token])?
                        }
                        Work::Write => true,
                    };
                    self.connections.insert(token, connection);

                    if !keep {
                        self.close(id);
                    } else if batch.work == Work::Write {
                        self.sent(token);
                    } else {
                        self.note_answered(token);
                    }
                }

                if IoThreads::is_worth(self.answered.len() + 1) && self.may_answer() {
                    self.answer_with(io)?;
                }
            }

            if self.answered.is_empty() {
                return Ok(others);
            }

            self.answer_with(io)?;
        }
    }

    /// Like `answer`, with `io` writing.
    fn answer_with(&mut self, io: &mut IoThreads) -> io::Result<()> {
        self.store.commit()?;
        let mut out = Vec::new();

        for token in std::mem::take(&mut self.answered) {
            let unsent = self.connections.get(&token).map(|c| c.output.unsent());

            if unsent.is_some_and(|n| n > 0) {
                out.extend(self.connections.remove(&token));
            } else {
                self.sent(token);
            }
        }

        io.lay_out(Work::Write, out);
        Ok(())
    }

    fn note_answered(&mut self, token: Token) {
        if self.answered.is_empty() {
            self.answered_at = Instant::now();
        }

        self.answered.push(token);
    }

    /// Whether those that have replies should not wait for more to be logged with
    /// them.
    fn may_answer(&self) -> bool {
        match &self.store.aof {
            None => true,
            Some(aof) => aof.policy() != Fsync::Always && self.answered_at.elapsed() >= TURN,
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
        self.note_answered(token);

        if self.may_answer() {
            self.answer()?;
        }

        Ok(())
    }

    /// Logs what was run, and only then sends the replies.
    fn answer(&mut self) -> io::Result<()> {
        self.store.commit()?;

        for token in std::mem::take(&mut self.answered) {
            self.sent(token);
        }

        Ok(())
    }

    /// Sends the replies of a connection, unless a thread has, and sees to what
    /// that leaves to do.
    fn sent(&mut self, token: Token) {
        let Some(connection) = self.connections.get_mut(&token) else {
            return;
        };
        let keep = connection.send(self.store.config.max_bulk);
        connection.account(&mut self.store);

        if !keep {
            if connection.output.is_over(self.store.config.max_bulk) {
                self.store.stats.output_overflows += 1;
            }

            let id = connection.id;
            self.close(id);
            return;
        }

        if connection.output.is_held() {
            self.held.insert(token);
        }

        if connection.unfinished {
            self.unfinished.insert(token);
        }
    }

    /// Adds `data` to a connection's output, dropping it if too far behind.
    fn push(&mut self, id: ClientId, data: &mut Vec<u8>, limit: Option<OutputLimit>) {
        let longest = self.store.config.max_bulk;
        let Some(connection) = self.connections.get_mut(&id.token()) else {
            return;
        };

        if let Some(limit) = limit {
            connection.output.set_limit(limit);
        }

        connection.output.buffer().append(data);
        let failed = connection.flush().is_err() || connection.output.is_over(longest);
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

                connection.reply(&mut self.store, &reply, hold);
                connection.process(&mut self.store, Instant::now() + TURN)?;
                connection.end_if_answered(&self.store);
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
                connection.output.release(committed);
            }

            connection.output.saved(saved);
            let waiting = connection.output.is_held();
            let given_up = connection
                .output
                .held_since()
                .is_some_and(|since| abandoned || self.store.sync_timed_out(since));

            if given_up
                || connection.flush().is_err()
                || (!waiting && connection.closing && connection.output.unsent() == 0)
            {
                closing.push(connection.id);
                return false;
            }

            waiting || connection.output.unsent() > 0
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
            connection.is_some_and(|c| c.output.unsent() < COPY_AHEAD)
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

    /// Closes the largest clients while together they hold more than they may.
    fn evict_clients(&mut self) {
        let Some(limit) = self.store.client_memory_passed() else {
            return;
        };

        let mut largest: Vec<(usize, ClientId)> = self
            .connections
            .values()
            .filter(|c| c.counted() > 0 && self.store.may_be_evicted(c.id))
            .map(|c| (c.counted(), c.id))
            .collect();
        largest.sort_unstable_by_key(|&(bytes, _)| Reverse(bytes));
        let mut held: usize = largest.iter().map(|&(bytes, _)| bytes).sum();

        for (bytes, id) in largest {
            if held <= limit {
                break;
            }

            eprintln!("mq-kv: closing a client to save memory");
            self.store.stats.evicted_clients += 1;
            self.close(id);
            held -= bytes;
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
    run_all(vec![listener.into()], store)
}

/// Like `run`, on several addresses and files. The port of the first address is
/// the one told of.
pub fn run_all(mut listeners: Vec<Listener>, mut store: Store) -> io::Result<()> {
    let poll = Poll::new()?;
    let mut events = Events::with_capacity(1024);
    // Under one token: whichever has someone waiting, all are asked.
    for listener in &mut listeners {
        listener.register(poll.registry(), LISTENER)?;
    }

    store.port = listeners
        .iter()
        .find_map(|listener| match listener {
            Listener::Tcp(listener) => listener.local_addr().ok(),
            #[cfg(unix)]
            Listener::Unix(..) => None,
        })
        .map(|addr| addr.port());
    store.set_waker(Waker::new(poll.registry(), WAKER)?);
    let threads = store.config.io_threads;
    let io = IoThreads::start(threads, CHUNK)?;
    let mut server = Server {
        poll,
        chunk: vec![0; CHUNK].into(),
        store,
        connections: HashMap::default(),
        next_token: WAKER.0,
        held: HashSet::new(),
        unfinished: HashSet::new(),
        answered: Vec::new(),
        answered_at: Instant::now(),
        refused: false,
        io,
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

        let mut ready: Vec<(Token, Ready)> = Vec::new();

        for event in &events {
            match event.token() {
                LISTENER => server.accept_all(&listeners)?,
                WAKER => {
                    server.store.apply_upstream();
                    server.store.commit()?;
                    server.store.acknowledge();
                    server.store.count_votes();
                }
                token if server.io.is_some() => ready.push((token, event.into())),
                token => server.ready(token, event.into())?,
            }
        }

        if let Some(mut io) = server.io.take() {
            let left = server.serve_with(&mut io, ready)?;
            server.io = Some(io);

            for (token, what) in left {
                server.ready(token, what)?;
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
        server.store.finish_queries();
        server.resume()?;
        server.release();
        // After it, so that the replies to what the replica has are sent.
        server.store.tend_failover();
        server.store.tend_shutdown();
        server.store.tend_transfers();
        server.store.request_acks();

        for id in server.copies_due() {
            server.store.copy_more(id);
        }

        server.store.copy_more_to_files();

        server.deliver();
        server.close_requested();
        server.evict_clients();
        server.store.stop_if_asked();

        if server.store.stopping {
            return Ok(());
        }
    }
}
