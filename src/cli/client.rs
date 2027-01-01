//! The connection: commands out, RESP2 or RESP3 replies back, over TCP or TLS.

use std::io::{self, BufRead, BufReader, ErrorKind, Read, Write};
use std::net::TcpStream;
#[cfg(unix)]
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use mq_kv::resp::encode_command;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, StreamOwned};

/// How long sending may take. Replies are waited for without end, as `BLPOP`
/// may be.
const PATIENCE: Duration = Duration::from_secs(5);

/// A reply.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Status(String),
    Error(String),
    Int(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Value>),
    // Told apart from those above in RESP3 alone.
    Bool(bool),
    Double(String),
    BigNumber(String),
    Verbatim(Vec<u8>),
    Set(Vec<Value>),
    Map(Vec<(Value, Value)>),
    /// Sent without being asked for, but by `SUBSCRIBE` and its like.
    Push(Vec<Value>),
}

/// Where the server is, and what to tell it on connecting.
pub struct Server {
    /// `host:port`, or the path of `socket`.
    pub addr: String,
    /// A socket file to go through instead of the network.
    #[cfg_attr(not(unix), allow(dead_code))]
    pub socket: Option<PathBuf>,
    /// For TLS, with the name its certificate is to be for if not the host.
    pub tls: Option<(Arc<ClientConfig>, Option<String>)>,
    /// Sent to `AUTH`.
    pub login: Option<Vec<String>>,
    /// Whether to ask for RESP3.
    pub resp3: bool,
    /// Whether to go where a node of a cluster says a key is.
    pub follow: bool,
}

trait Duplex: Read + Write {}
impl<T: Read + Write> Duplex for T {}

/// A socket of either kind, as far as both are used.
enum Socket {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(UnixStream),
}

impl Socket {
    fn try_clone(&self) -> io::Result<Self> {
        match self {
            Self::Tcp(socket) => socket.try_clone().map(Self::Tcp),
            #[cfg(unix)]
            Self::Unix(socket) => socket.try_clone().map(Self::Unix),
        }
    }

    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Tcp(socket) => socket.set_write_timeout(timeout),
            #[cfg(unix)]
            Self::Unix(socket) => socket.set_write_timeout(timeout),
        }
    }

    fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        match self {
            Self::Tcp(socket) => socket.set_nonblocking(nonblocking),
            #[cfg(unix)]
            Self::Unix(socket) => socket.set_nonblocking(nonblocking),
        }
    }
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(socket) => socket.read(buf),
            #[cfg(unix)]
            Self::Unix(socket) => socket.read(buf),
        }
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(socket) => socket.write(buf),
            #[cfg(unix)]
            Self::Unix(socket) => socket.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Connection {
    stream: BufReader<Box<dyn Duplex>>,
    /// The socket under the stream, to ask about.
    socket: Socket,
}

impl Connection {
    fn send(&mut self, command: &[impl AsRef<[u8]>]) -> io::Result<()> {
        let args: Vec<Vec<u8>> = command.iter().map(|a| a.as_ref().to_vec()).collect();
        let mut out = Vec::new();
        encode_command(&args, &mut out);
        let stream = self.stream.get_mut();
        stream.write_all(&out)?;
        stream.flush()
    }

    /// Sends a command and fails on an error for its reply.
    fn tell(&mut self, command: &[impl AsRef<[u8]>]) -> io::Result<()> {
        self.send(command)?;

        match read(&mut self.stream)? {
            Value::Error(e) => Err(io::Error::other(e)),
            _ => Ok(()),
        }
    }

    /// Whether the other end has closed. What it may have pushed meanwhile
    /// stays to be read.
    fn closed(&mut self) -> bool {
        if !self.stream.buffer().is_empty() {
            return false;
        }

        if self.socket.set_nonblocking(true).is_err() {
            return true;
        }

        let open = match self.stream.fill_buf() {
            Ok(read) => !read.is_empty(),
            Err(e) => e.kind() == ErrorKind::WouldBlock,
        };
        self.socket.set_nonblocking(false).is_err() || !open
    }
}

pub struct Client {
    server: Server,
    connection: Option<Connection>,
    /// What `SELECT` last chose, for the next connection.
    db: Option<String>,
    /// Whether commands are being queued since `MULTI`.
    queuing: bool,
    /// What was pushed while a reply was awaited.
    pushed: Vec<Value>,
}

impl Client {
    pub fn connect(server: Server) -> io::Result<Self> {
        let mut client = Self {
            server,
            connection: None,
            db: None,
            queuing: false,
            pushed: Vec::new(),
        };

        match client.call(&["PING"])? {
            Value::Error(e) => Err(io::Error::other(e)),
            _ => Ok(client),
        }
    }

    pub fn addr(&self) -> &str {
        &self.server.addr
    }

    /// To the socket file, or else over the network to `addr`.
    fn dial(&self, addr: &str) -> io::Result<Socket> {
        #[cfg(unix)]
        if let Some(path) = &self.server.socket {
            return UnixStream::connect(path).map(Socket::Unix);
        }

        TcpStream::connect(addr).map(Socket::Tcp)
    }

    fn open(&self, addr: &str) -> io::Result<Connection> {
        let socket = self
            .dial(addr)
            .map_err(|e| io::Error::new(e.kind(), format!("{addr}: {e}")))?;
        socket.set_write_timeout(Some(PATIENCE))?;
        let stream: Box<dyn Duplex> = match &self.server.tls {
            Some((config, name)) => {
                let name = name.clone().unwrap_or_else(|| host(addr).into());
                let name = ServerName::try_from(name).map_err(io::Error::other)?;
                let tls = ClientConnection::new(config.clone(), name).map_err(io::Error::other)?;
                Box::new(StreamOwned::new(tls, socket.try_clone()?))
            }
            None => Box::new(socket.try_clone()?),
        };
        let mut connection = Connection {
            stream: BufReader::new(stream),
            socket,
        };

        if let Some(login) = &self.server.login {
            let mut args = vec!["AUTH"];
            args.extend(login.iter().map(String::as_str));
            connection.tell(&args)?;
        }

        if self.server.resp3 {
            connection.tell(&["HELLO", "3"])?;
        }

        if let Some(db) = &self.db {
            connection.tell(&["SELECT", db])?;
        }

        Ok(connection)
    }

    /// The database chosen, if not the first.
    pub fn db(&self) -> Option<&str> {
        self.db.as_deref().filter(|db| *db != "0")
    }

    pub fn queuing(&self) -> bool {
        self.queuing
    }

    /// Runs one command, going on to other nodes of a cluster if asked to.
    pub fn call(&mut self, args: &[impl AsRef<[u8]>]) -> io::Result<Value> {
        // What is queued is on this node, and would be left behind.
        let follow = self.server.follow && !self.queuing;
        let mut reply = self.call_here(args)?;

        for _ in 0..MOST_REDIRECTS {
            if !follow {
                break;
            }

            match redirect(&reply, &self.server.addr) {
                Some(Redirect::Moved(to)) => {
                    eprintln!("-> redirected to {to}");
                    self.server.addr = to;
                    self.connection = None;
                    reply = self.call_here(args)?;
                }
                // For this once: the slot is on its way there.
                Some(Redirect::Ask(to)) => {
                    let mut there = self.open(&to)?;
                    there.tell(&["ASKING"])?;
                    there.send(args)?;
                    reply = read(&mut there.stream)?;
                }
                None => break,
            }
        }

        Ok(reply)
    }

    /// Runs one command on the node connected to. After an error of the
    /// connection the next call makes another, as a reply of this one may still
    /// arrive.
    fn call_here(&mut self, args: &[impl AsRef<[u8]>]) -> io::Result<Value> {
        // The server may have dropped one left idle. Seen before sending, so
        // that no command is sent twice.
        let kept = self
            .connection
            .take()
            .and_then(|mut c| (!c.closed()).then_some(c));
        let mut connection = match kept {
            Some(connection) => connection,
            None => {
                self.queuing = false;
                self.open(&self.server.addr)?
            }
        };
        connection.send(args)?;
        // In RESP3 these are answered by pushes.
        let pushes_reply = args.first().is_some_and(|name| {
            let name = name.as_ref().to_ascii_lowercase();
            name.ends_with(b"subscribe")
        });
        let reply = loop {
            match read(&mut connection.stream)? {
                push @ Value::Push(_) if !pushes_reply => self.pushed.push(push),
                reply => break reply,
            }
        };
        self.connection = Some(connection);
        self.remember(args, !matches!(reply, Value::Error(_)));
        Ok(reply)
    }

    /// Another reply on the same connection, as after `SUBSCRIBE`.
    pub fn receive(&mut self) -> io::Result<Value> {
        let connection = self.connection.as_mut().ok_or(ErrorKind::NotConnected)?;
        read(&mut connection.stream)
    }

    /// What was pushed and not yet shown.
    pub fn take_pushed(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.pushed)
    }

    /// Keeps what the next connection has to be told again, and whether
    /// commands are queued.
    fn remember(&mut self, args: &[impl AsRef<[u8]>], ok: bool) {
        // What is kept of them is text.
        let args: Vec<&str> = args
            .iter()
            .map(|a| std::str::from_utf8(a.as_ref()).unwrap_or_default())
            .collect();
        let is = |name: &str| args.first().is_some_and(|a| a.eq_ignore_ascii_case(name));

        // `EXEC` ends it even with an error.
        if is("EXEC") || (ok && (is("DISCARD") || is("RESET"))) {
            self.queuing = false;
        }

        if !ok {
            return;
        }

        match args.as_slice() {
            [_] if is("MULTI") => self.queuing = true,
            [_, db] if is("SELECT") => self.db = Some((*db).into()),
            [_, login @ ..] if is("AUTH") => {
                self.server.login = Some(login.iter().map(|&a| a.to_string()).collect());
            }
            [_, version, rest @ ..] if is("HELLO") => {
                self.server.resp3 = *version == "3";

                if let Some(at) = rest.iter().position(|a| a.eq_ignore_ascii_case("AUTH")) {
                    let login = rest.iter().skip(at + 1).take(2);
                    self.server.login = Some(login.map(|&a| a.to_string()).collect());
                }
            }
            [_] if is("RESET") => {
                self.db = None;
                self.server.resp3 = false;
            }
            _ => {}
        }
    }
}

/// As many as `redis-cli` goes, or nodes that send each other's way for ever
/// would not be given up on.
const MOST_REDIRECTS: usize = 16;

/// Where a key is said to be.
#[derive(Debug, PartialEq)]
enum Redirect {
    Moved(String),
    Ask(String),
}

/// The host of `host:port`, without brackets.
fn host(addr: &str) -> &str {
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host);
    host.trim_start_matches('[').trim_end_matches(']')
}

/// `host:port`, with the brackets an IPv6 address needs.
pub fn address(host: &str, port: &str) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// What `MOVED slot host:port` or `ASK slot host:port` says, from the node at
/// `from`.
fn redirect(reply: &Value, from: &str) -> Option<Redirect> {
    let Value::Error(e) = reply else {
        return None;
    };
    let mut words = e.split(' ');
    let kind = words.next()?;
    let (to, port) = words.nth(1)?.rsplit_once(':')?;
    // A node that does not know its own address leaves it out.
    let to = if to.is_empty() {
        host(from)
    } else {
        host_of(to)
    };
    let to = address(to, port);

    match kind {
        "MOVED" => Some(Redirect::Moved(to)),
        "ASK" => Some(Redirect::Ask(to)),
        _ => None,
    }
}

fn host_of(host: &str) -> &str {
    host.trim_start_matches('[').trim_end_matches(']')
}

/// Reads one reply.
pub fn read(from: &mut impl BufRead) -> io::Result<Value> {
    let invalid = || io::Error::new(ErrorKind::InvalidData, "not a reply");
    let mut line = Vec::new();
    from.read_until(b'\n', &mut line)?;
    let line = line.strip_suffix(b"\r\n").ok_or(ErrorKind::UnexpectedEof)?;
    let (&kind, rest) = line.split_first().ok_or_else(invalid)?;
    let text = String::from_utf8_lossy(rest).into_owned();
    let number = || text.parse::<i64>().map_err(|_| invalid());

    Ok(match kind {
        b'+' => Value::Status(text),
        b'-' => Value::Error(text),
        b':' => Value::Int(number()?),
        b',' => Value::Double(text),
        b'(' => Value::BigNumber(text),
        b'#' => Value::Bool(text == "t"),
        b'_' => Value::Null,
        b'$' | b'=' | b'!' => match usize::try_from(number()?) {
            Err(_) => Value::Null,
            Ok(length) => {
                let mut body = Vec::new();
                from.take(length as u64 + 2).read_to_end(&mut body)?;

                if body.len() != length + 2 {
                    return Err(ErrorKind::UnexpectedEof.into());
                }

                body.truncate(length);

                match kind {
                    b'!' => Value::Error(String::from_utf8_lossy(&body).into_owned()),
                    // What it is, such as `txt:`, comes first.
                    b'=' => Value::Verbatim(body.split_off(body.len().min(4))),
                    _ => Value::Bulk(body),
                }
            }
        },
        b'*' | b'~' | b'>' => match usize::try_from(number()?) {
            Err(_) => Value::Null,
            Ok(count) => {
                let items = (0..count).map(|_| read(from)).collect::<io::Result<_>>()?;

                match kind {
                    b'~' => Value::Set(items),
                    b'>' => Value::Push(items),
                    _ => Value::Array(items),
                }
            }
        },
        b'%' | b'|' => {
            let count = usize::try_from(number()?).map_err(|_| invalid())?;
            let pairs = (0..count)
                .map(|_| Ok((read(from)?, read(from)?)))
                .collect::<io::Result<_>>()?;

            // Attributes are about the reply that follows.
            if kind == b'|' {
                read(from)?
            } else {
                Value::Map(pairs)
            }
        }
        _ => return Err(invalid()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replies_are_read() {
        let mut from: &[u8] = b"*4\r\n+OK\r\n:-2\r\n$3\r\na\nb\r\n*-1\r\n$-1\r\n";
        let expected = Value::Array(vec![
            Value::Status("OK".into()),
            Value::Int(-2),
            Value::Bulk(b"a\nb".to_vec()),
            Value::Null,
        ]);
        assert_eq!(read(&mut from).unwrap(), expected);
        assert_eq!(read(&mut from).unwrap(), Value::Null);
        assert!(read(&mut from).is_err());
        assert!(read(&mut &b"$5\r\nab"[..]).is_err());
    }

    #[test]
    fn replies_of_resp3_are_read() {
        let mut from: &[u8] =
            b"%1\r\n+a\r\n#t\r\n~1\r\n,1.5\r\n_\r\n=8\r\ntxt:a\r\nb\r\n|1\r\n+k\r\n+v\r\n>1\r\n(9\r\n";
        let expected = [
            Value::Map(vec![(Value::Status("a".into()), Value::Bool(true))]),
            Value::Set(vec![Value::Double("1.5".into())]),
            Value::Null,
            Value::Verbatim(b"a\r\nb".to_vec()),
            Value::Push(vec![Value::BigNumber("9".into())]),
        ];

        for value in expected {
            assert_eq!(read(&mut from).unwrap(), value);
        }
    }

    #[test]
    fn redirects_are_understood() {
        let of = |text: &str| redirect(&Value::Error(text.into()), "[::1]:1");
        assert_eq!(
            of("MOVED 5 10.0.0.2:7001"),
            Some(Redirect::Moved("10.0.0.2:7001".into()))
        );
        assert_eq!(
            of("ASK 5 ::2:7001"),
            Some(Redirect::Ask("[::2]:7001".into()))
        );
        assert_eq!(of("ASK 5 :7001"), Some(Redirect::Ask("[::1]:7001".into())));
        assert_eq!(of("ERR MOVED 5 a:1"), None);
    }
}
