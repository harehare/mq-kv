//! The replica's side of replication: a thread that reads the primary's stream
//! and hands the commands to the event loop.

use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender, TryRecvError};
use std::sync::mpsc::{channel, sync_channel};
use std::time::Duration;

use mio::Waker;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, StreamOwned};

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
    /// The other is a replica itself, of this host and port.
    Referred(String, u16),
    /// The connection ended. Nothing more comes from this link.
    Disconnected {
        /// What went wrong.
        why: String,
        /// `SYNC` was sent and not answered, so the other may have acted on it.
        asked: bool,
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
    /// The primary's host.
    pub host: String,
    /// The primary's port.
    pub port: u16,
    /// What arrives from the primary.
    pub events: Receiver<Event>,
    /// Answers `Commands`; `None` while there is no offset to report.
    pub acks: Sender<Option<Ack>>,
}

/// A connection, with or without TLS.
pub(crate) trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}

pub(crate) fn connect(
    host: &str,
    port: u16,
    credentials: &Credentials,
    timeout: Duration,
) -> io::Result<Box<dyn Stream>> {
    // A name may stand for an IPv6 address first, and the server listen on the
    // other one only.
    let mut socket = Err(io::Error::other("host has no address"));

    for addr in (host, port).to_socket_addrs()? {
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
            let name = ServerName::try_from(host.to_string()).map_err(io::Error::other)?;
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

/// Puts one question to another server, which answers with an array of strings.
pub fn ask(host: &str, port: u16, credentials: &Credentials, question: &Args) -> io::Result<Args> {
    let mut stream = connect(host, port, credentials, QUESTION_TIMEOUT)?;
    let mut out = Vec::new();
    log_in(credentials, &mut out);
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
    host: &str,
    port: u16,
    credentials: &Credentials,
    sync: &Args,
    send: &SyncSender<Event>,
    acks: &Receiver<Option<Ack>>,
    waker: &Waker,
    asked: &mut bool,
) -> io::Result<()> {
    let mut stream = connect(host, port, credentials, TIMEOUT)?;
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
            return Err(io::Error::other("primary closed the connection"));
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
                let referral = line
                    .strip_prefix('-')
                    .and_then(|l| l.strip_prefix(REFERRAL));

                if let Some((host, port)) = referral.and_then(|to| to.trim().split_once(' '))
                    && let Ok(port) = port.parse()
                    && !emit(Event::Referred(host.to_string(), port))
                {
                    return Ok(());
                }

                return Err(io::Error::other(format!("primary replied {line}")));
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
                return Err(io::Error::other("primary sent something not a command"));
            }

            let Some((args, n)) = partial
                .parse(&input[used..])
                .map_err(|e| io::Error::other(e.0))?
            else {
                break;
            };

            // What takes them in counts on every command having a name.
            if args.is_empty() {
                return Err(io::Error::other("primary sent an empty command"));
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

impl Link {
    /// Follows `host:port` after `delay`, starting with the command `sync`, until
    /// the connection ends or the `Link` is dropped.
    pub fn start(
        host: String,
        port: u16,
        credentials: Credentials,
        sync: Args,
        waker: Arc<Waker>,
        delay: Duration,
    ) -> Self {
        let (send, events) = sync_channel(QUEUE);
        let (acks, ack_receiver) = channel();
        let target = host.clone();
        std::thread::spawn(move || {
            // Nothing is acknowledged yet, so this only waits, or ends early if the
            // link is let go.
            if ack_receiver.recv_timeout(delay) == Err(RecvTimeoutError::Disconnected) {
                return;
            }

            let mut asked = false;
            let ended = follow(
                &target,
                port,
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
                        why: e.to_string(),
                        asked,
                    })
                    .is_ok()
            {
                let _ = waker.wake();
            }
        });
        Self {
            host,
            port,
            events,
            acks,
        }
    }
}
