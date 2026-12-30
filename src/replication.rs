//! The replica's side of replication: a thread that reads the primary's stream
//! and hands the commands to the event loop.

use crate::address::Address;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender, TryRecvError};
use std::sync::mpsc::{channel, sync_channel};
use std::time::Duration;

use mio::Waker;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, StreamOwned};

use crate::db::{Databases, DbIndex};
use crate::rdb;
use crate::resp::{self, Args};

/// Ends the initial copy in the stream.
pub const SNAPSHOT_END: &[u8] = b"*1\r\n$12\r\nSNAPSHOT-END\r\n";

/// The primary pings every second, so silence means the link is gone.
const TIMEOUT: Duration = Duration::from_secs(10);
/// For `ask`, where an answer later than this is of no use.
const QUESTION_TIMEOUT: Duration = Duration::from_millis(500);
/// How long to wait before connecting again.
pub const RETRY: Duration = Duration::from_secs(1);
/// Batches waiting to be applied before the thread stops reading.
const QUEUE: usize = 64;

/// How many reads in a row may time out on a primary of Valkey or Redis, which
/// pings only every ten seconds.
const PATIENCE: u32 = 6;

/// How Valkey and Redis refuse `SYNC` with arguments: they know it only bare.
const FOREIGN: &str = "-ERR wrong number of arguments";

/// Starts the error of a replica that names its own primary.
pub const REFERRAL: &str = "REFERRAL";

/// How to log in to a primary.
#[derive(Clone, Default)]
pub struct Credentials {
    /// The ACL user, if not the default one.
    pub user: Option<String>,
    /// The password, if the primary wants one.
    pub password: Option<String>,
    /// Set to reach the primary over TLS.
    pub tls: Option<Arc<ClientConfig>>,
}

/// What the replication thread reports.
pub enum Event {
    /// The stream begins.
    Connected,
    /// Commands received from the primary. Nothing more is read until they are
    /// acknowledged.
    Commands(Vec<Args>),
    /// A primary of Valkey or Redis sent all its data, which goes up to this
    /// offset.
    Copy(Box<Databases>, u64),
    /// Commands of such a primary, and the offset they end at.
    Foreign(Vec<Args>, u64),
    /// The other is a replica itself, of this host and port.
    Referred(Address),
    /// The connection ended. Nothing more comes from this link.
    Disconnected {
        /// What went wrong.
        why: String,
        /// `SYNC` was sent and not answered, so the other may have acted on it.
        asked: bool,
        /// Trying again would fail the same way.
        fatal: bool,
    },
}

/// How far this replica is, counted in bytes of the stream since its copy.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Ack {
    /// Applied.
    pub offset: u64,
    /// On disk too, if there is an AOF.
    pub synced: Option<u64>,
}

/// A connection to a primary.
pub struct Link {
    /// Where the primary is.
    pub primary: Address,
    /// What arrives from the primary.
    pub events: Receiver<Event>,
    /// Answers `Commands`; `None` while there is no offset to report.
    pub acks: Sender<Option<Ack>>,
}

/// A connection, with or without TLS.
pub(crate) trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}

pub(crate) fn connect(
    address: &Address,
    credentials: &Credentials,
    timeout: Duration,
) -> io::Result<Box<dyn Stream>> {
    // A name may stand for an IPv6 address first, and the server listen on the
    // other one only.
    let mut socket = Err(io::Error::other("host has no address"));

    let Address { host, port } = address;

    for addr in (host.as_str(), *port).to_socket_addrs()? {
        socket = TcpStream::connect_timeout(&addr, timeout);

        if socket.is_ok() {
            break;
        }
    }

    let socket = socket?;
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    Ok(match &credentials.tls {
        Some(config) => {
            let name = ServerName::try_from(host.clone()).map_err(io::Error::other)?;
            let tls = ClientConnection::new(config.clone(), name).map_err(io::Error::other)?;
            Box::new(StreamOwned::new(tls, socket))
        }
        None => Box::new(socket),
    })
}

fn log_in(credentials: &Credentials, out: &mut Vec<u8>) {
    if let Some(password) = &credentials.password {
        let user = credentials.user.as_deref().unwrap_or("default");
        let auth = ["AUTH", user, password].map(|s| s.as_bytes().to_vec());
        resp::encode_command(&auth, out);
    }
}

/// Connects to another server and logs in, for commands to be sent after.
pub(crate) fn open(address: &Address, credentials: &Credentials) -> io::Result<Box<dyn Stream>> {
    open_patiently(address, credentials, QUESTION_TIMEOUT)
}

/// As `open`, for one that may take longer to answer: up to `timeout` for each
/// read and write.
pub(crate) fn open_patiently(
    address: &Address,
    credentials: &Credentials,
    timeout: Duration,
) -> io::Result<Box<dyn Stream>> {
    let mut stream = connect(address, credentials, timeout)?;
    let mut out = Vec::new();
    log_in(credentials, &mut out);

    if !out.is_empty() {
        stream.write_all(&out)?;
        stream.flush()?;
        let (mut answer, mut chunk) = (Vec::new(), [0; 256]);

        while !answer.contains(&b'\n') {
            let n = stream.read(&mut chunk)?;

            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }

            answer.extend_from_slice(&chunk[..n]);
        }

        if !answer.starts_with(b"+") {
            return Err(io::Error::other("cannot log in"));
        }
    }

    Ok(stream)
}

/// Puts one question to another server, which answers with an array of strings.
pub fn ask(address: &Address, credentials: &Credentials, question: &Args) -> io::Result<Args> {
    Questions::new(address.clone(), credentials.clone()).ask(question)
}

/// A connection to another server that questions are put over one at a time.
/// It is made when first asked, and again after it has failed.
pub(crate) struct Questions {
    address: Address,
    credentials: Credentials,
    stream: Option<Box<dyn Stream>>,
}

impl Questions {
    pub(crate) fn new(address: Address, credentials: Credentials) -> Self {
        Self {
            address,
            credentials,
            stream: None,
        }
    }

    /// Puts `question` and waits for its answer. It may be put twice, so it has
    /// to do no harm then: a connection kept may have been closed meanwhile,
    /// which only shows when it is used.
    pub(crate) fn ask(&mut self, question: &Args) -> io::Result<Args> {
        if let Some(mut stream) = self.stream.take()
            && let Ok(reply) = exchange(&mut stream, &[], question)
        {
            self.stream = Some(stream);
            return Ok(reply);
        }

        let mut stream = connect(&self.address, &self.credentials, QUESTION_TIMEOUT)?;
        let mut login = Vec::new();
        log_in(&self.credentials, &mut login);
        let reply = exchange(&mut stream, &login, question)?;
        self.stream = Some(stream);
        Ok(reply)
    }
}

/// Sends `question`, after `login` if there is one, and reads the answer.
fn exchange(stream: &mut Box<dyn Stream>, login: &[u8], question: &Args) -> io::Result<Args> {
    let mut out = login.to_vec();
    resp::encode_command(question, &mut out);
    stream.write_all(&out)?;
    stream.flush()?;

    let (mut input, mut chunk) = (Vec::new(), [0; 1024]);

    loop {
        let n = stream.read(&mut chunk)?;

        if n == 0 {
            return Err(io::Error::other("closed the connection"));
        }

        input.extend_from_slice(&chunk[..n]);

        // The reply to AUTH.
        while input.first() == Some(&b'+')
            && let Some(end) = input.iter().position(|&b| b == b'\n')
        {
            input.drain(..=end);
        }

        match input.first() {
            Some(b'*') => {
                let parsed = resp::parse(&input).map_err(|e| io::Error::other(e.0))?;

                if let Some((reply, _)) = parsed {
                    return Ok(reply);
                }
            }
            Some(b'+') | None => {}
            Some(_) => return Err(io::Error::other(String::from_utf8_lossy(&input))),
        }
    }
}

/// Reads until the link fails, returning `Ok` once the event loop lets go. `asked`
/// is set while `SYNC` waits for its answer.
#[allow(clippy::too_many_arguments)]
fn follow(
    address: &Address,
    credentials: &Credentials,
    sync: &Args,
    send: &SyncSender<Event>,
    acks: &Receiver<Option<Ack>>,
    waker: &Waker,
    asked: &mut bool,
) -> Result<(), Ended> {
    let mut stream = connect(address, credentials, TIMEOUT)?;
    let emit = |event| send.send(event).is_ok() && waker.wake().is_ok();
    let mut hello = Vec::new();

    log_in(credentials, &mut hello);
    resp::encode_command(sync, &mut hello);

    // Connecting may have taken long. A `SYNC` nobody waits for would cut off the
    // link this server has by now, or have the other take over for nothing.
    if acks.try_recv() == Err(TryRecvError::Disconnected) {
        return Ok(());
    }

    *asked = true;
    stream.write_all(&hello)?;
    stream.flush()?;

    let mut input = Vec::new();
    let mut partial = resp::Partial::default();
    let mut chunk = vec![0; 64 * 1024];
    let mut replies = usize::from(credentials.password.is_some());
    let mut connected = false;

    loop {
        let n = stream.read(&mut chunk)?;

        if n == 0 {
            return Err(io::Error::other("primary closed the connection").into());
        }

        input.extend_from_slice(&chunk[..n]);

        // Replies to AUTH come first, and errors in place of the stream.
        while !connected && !input.is_empty() {
            if input[0] == b'*' {
                connected = true;
                *asked = false;

                if !emit(Event::Connected) {
                    return Ok(());
                }

                break;
            }

            let Some(end) = input.iter().position(|&b| b == b'\n') else {
                break;
            };

            let line = String::from_utf8_lossy(&input[..end])
                .trim_end()
                .to_string();
            if replies == 0 || !line.starts_with('+') {
                *asked = false;

                // Not one of these. A member of a group copies only its own kind.
                if line.starts_with(FOREIGN) && sync.get(2).is_some_and(Vec::is_empty) {
                    input.drain(..=end);
                    let port = sync.get(5).cloned().unwrap_or_default();
                    let mut primary = Foreign {
                        stream,
                        input,
                        offset: 0,
                        db: DbIndex::FIRST,
                    };
                    return primary.run(&port, &emit, acks);
                }

                let referral = line
                    .strip_prefix('-')
                    .and_then(|l| l.strip_prefix(REFERRAL));

                if let Some((host, port)) = referral.and_then(|to| to.trim().split_once(' '))
                    && let Ok(port) = port.parse()
                    && !emit(Event::Referred(Address::new(host, port)))
                {
                    return Ok(());
                }

                return Err(io::Error::other(format!("primary replied {line}")).into());
            }

            replies -= 1;
            input.drain(..=end);
        }

        if !connected {
            continue;
        }

        let mut used = 0;
        let mut commands = Vec::new();

        loop {
            // Anything else would be run as a line typed by hand.
            if input.get(used).is_some_and(|&first| first != b'*') {
                return Err(io::Error::other("primary sent something not a command").into());
            }

            let Some((args, n)) = partial
                .parse(&input[used..], resp::BulkLimit::MAX)
                .map_err(|e| io::Error::other(e.0))?
            else {
                break;
            };

            // What takes them in counts on every command having a name.
            if args.is_empty() {
                return Err(io::Error::other("primary sent an empty command").into());
            }

            used += n;
            commands.push(args);
        }
        input.drain(..used);

        if commands.is_empty() {
            continue;
        }

        if !emit(Event::Commands(commands)) {
            return Ok(());
        }

        // Only this thread may use the connection, so it waits to report.
        let Ok(ack) = acks.recv() else {
            return Ok(());
        };

        if let Some(ack) = ack {
            let number = |n: u64| n.to_string().into_bytes();
            let mut args = vec![b"REPLCONF".to_vec(), b"ACK".to_vec(), number(ack.offset)];

            if let Some(synced) = ack.synced {
                args.extend([b"FACK".to_vec(), number(synced)]);
            }

            let mut out = Vec::new();
            resp::encode_command(&args, &mut out);
            stream.write_all(&out)?;
            stream.flush()?;
        }
    }
}

/// A connection to a primary of Valkey or Redis.
struct Foreign {
    stream: Box<dyn Stream>,
    /// Read and not taken yet.
    input: Vec<u8>,
    /// Where in the primary's stream this is.
    offset: u64,
    /// The database that the stream has selected.
    db: DbIndex,
}

/// Why a link of such a primary ends.
pub(crate) struct Ended {
    why: io::Error,
    fatal: bool,
}

impl<E: Into<io::Error>> From<E> for Ended {
    fn from(why: E) -> Self {
        Self {
            why: why.into(),
            fatal: false,
        }
    }
}

impl Foreign {
    /// Reads more, waiting out a quiet primary.
    fn fill(&mut self) -> io::Result<()> {
        let mut chunk = [0; 16 * 1024];
        let mut quiet = 0;

        loop {
            match self.stream.read(&mut chunk) {
                Ok(0) => return Err(io::Error::other("primary closed the connection")),
                Ok(n) => {
                    self.input.extend_from_slice(&chunk[..n]);
                    return Ok(());
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) && quiet + 1 < PATIENCE =>
                {
                    quiet += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// The next line, past the empty ones that only say the primary is there.
    fn line(&mut self) -> io::Result<String> {
        loop {
            if let Some(end) = self.input.iter().position(|&b| b == b'\n') {
                let line: Vec<u8> = self.input.drain(..=end).collect();
                let line = String::from_utf8_lossy(&line).trim_end().to_string();

                if !line.is_empty() {
                    return Ok(line);
                }
            } else {
                self.fill()?;
            }
        }
    }

    fn write(&mut self, args: &[&[u8]]) -> io::Result<()> {
        let args: Args = args.iter().map(|a| a.to_vec()).collect();
        let mut out = Vec::new();
        resp::encode_command(&args, &mut out);
        self.stream.write_all(&out)?;
        self.stream.flush()
    }

    /// Sends a command that is answered by one line starting with `+`.
    fn ask(&mut self, args: &[&[u8]]) -> io::Result<String> {
        self.write(args)?;
        let line = self.line()?;

        match line.strip_prefix('+') {
            Some(answer) => Ok(answer.to_string()),
            None => Err(io::Error::other(format!("primary replied {line}"))),
        }
    }

    /// Takes all the data: `FULLRESYNC id offset`, then an RDB file with its
    /// length before it.
    fn copy(&mut self) -> Result<Databases, Ended> {
        let odd = |line: &str| io::Error::other(format!("primary replied {line}"));
        let answer = self.ask(&[b"PSYNC", b"?", b"-1"])?;
        let offset = answer
            .strip_prefix("FULLRESYNC ")
            .and_then(|rest| rest.split_whitespace().nth(1)?.parse().ok());
        self.offset = offset.ok_or_else(|| odd(&answer))?;
        let header = self.line()?;
        let length: usize = header
            .strip_prefix('$')
            .and_then(|n| n.parse().ok())
            .ok_or_else(|| odd(&header))?;

        while self.input.len() < length {
            self.fill()?;
        }

        // The primary decides what has expired, so all of it is taken.
        let loaded = rdb::load(&self.input[..length], 0);
        self.input.drain(..length);
        loaded.map(|(dbs, _)| dbs).map_err(|why| Ended {
            why: io::Error::other(format!("cannot read its data: {why}")),
            fatal: true,
        })
    }

    /// The commands that have arrived in full, as this server keeps them.
    fn commands(&mut self, partial: &mut resp::Partial) -> io::Result<Vec<Args>> {
        let mut used = 0;
        let mut commands = Vec::new();

        loop {
            // Empty lines only keep the connection alive.
            if self.input.get(used) == Some(&b'\n') {
                used += 1;
                self.offset += 1;
                continue;
            }

            if self.input.get(used).is_some_and(|&first| first != b'*') {
                return Err(io::Error::other("primary sent something not a command"));
            }

            let Some((mut args, n)) = partial
                .parse(&self.input[used..], resp::BulkLimit::MAX)
                .map_err(|e| io::Error::other(e.0))?
            else {
                break;
            };

            used += n;
            self.offset += n as u64;
            let Some(name) = args.first() else {
                return Err(io::Error::other("primary sent an empty command"));
            };

            if name.eq_ignore_ascii_case(b"SELECT") {
                let db = args.get(1).and_then(|n| DbIndex::parse(n));
                self.db = db.ok_or_else(|| io::Error::other("primary chose a bad database"))?;
                continue;
            }

            // Those about the link itself are of no database.
            let about_the_link = [&b"PING"[..], b"REPLCONF", b"MULTI", b"EXEC"]
                .iter()
                .any(|word| name.eq_ignore_ascii_case(word));

            if self.db != DbIndex::FIRST && !about_the_link {
                let mark = [b"INDB".to_vec(), self.db.to_string().into_bytes()];
                args.splice(0..0, mark);
            }

            commands.push(args);
        }

        self.input.drain(..used);
        Ok(commands)
    }

    fn run(
        &mut self,
        port: &[u8],
        emit: &impl Fn(Event) -> bool,
        acks: &Receiver<Option<Ack>>,
    ) -> Result<(), Ended> {
        if !port.is_empty() {
            self.ask(&[b"REPLCONF", b"listening-port", port])?;
        }

        self.ask(&[b"REPLCONF", b"capa", b"psync2"])?;

        if !emit(Event::Connected) {
            return Ok(());
        }

        let dbs = self.copy()?;
        let mut event = Event::Copy(Box::new(dbs), self.offset);
        let mut partial = resp::Partial::default();

        loop {
            // The event loop applies it, and says when.
            if !emit(event) || acks.recv().is_err() {
                return Ok(());
            }

            let offset = self.offset.to_string();
            self.write(&[b"REPLCONF", b"ACK", offset.as_bytes()])?;

            let commands = loop {
                let commands = self.commands(&mut partial)?;

                if !commands.is_empty() {
                    break commands;
                }

                self.fill()?;
            };
            event = Event::Foreign(commands, self.offset);
        }
    }
}

impl Link {
    /// Follows the primary after `delay`, starting with the command `sync`, until
    /// the connection ends or the `Link` is dropped.
    pub fn start(
        primary: Address,
        credentials: Credentials,
        sync: Args,
        waker: Arc<Waker>,
        delay: Duration,
    ) -> Self {
        let (send, events) = sync_channel(QUEUE);
        let (acks, ack_receiver) = channel();
        let target = primary.clone();
        std::thread::spawn(move || {
            // Nothing is acknowledged yet, so this only waits, or ends early if the
            // link is let go.
            if ack_receiver.recv_timeout(delay) == Err(RecvTimeoutError::Disconnected) {
                return;
            }

            let mut asked = false;
            let ended = follow(
                &target,
                &credentials,
                &sync,
                &send,
                &ack_receiver,
                &waker,
                &mut asked,
            );

            if let Err(e) = ended
                && send
                    .send(Event::Disconnected {
                        why: e.why.to_string(),
                        asked,
                        fatal: e.fatal,
                    })
                    .is_ok()
            {
                let _ = waker.wake();
            }
        });
        Self {
            primary,
            events,
            acks,
        }
    }
}
