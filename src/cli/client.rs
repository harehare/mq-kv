//! The connection: commands out, RESP2 or RESP3 replies back, over TCP or TLS.

use std::io::{self, BufRead, BufReader, ErrorKind, Read, Write};
use std::net::TcpStream;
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
    /// `host:port`.
    pub addr: String,
    /// For TLS, with the name its certificate is to be for.
    pub tls: Option<(Arc<ClientConfig>, String)>,
    /// Sent to `AUTH`.
    pub login: Option<Vec<String>>,
    /// Whether to ask for RESP3.
    pub resp3: bool,
}

trait Duplex: Read + Write {}
impl<T: Read + Write> Duplex for T {}

struct Connection {
    stream: BufReader<Box<dyn Duplex>>,
    /// The socket under the stream, to ask about.
    socket: TcpStream,
}

impl Connection {
    fn send(&mut self, command: &[&str]) -> io::Result<()> {
        let args: Vec<Vec<u8>> = command.iter().map(|a| a.as_bytes().to_vec()).collect();
        let mut out = Vec::new();
        encode_command(&args, &mut out);
        let stream = self.stream.get_mut();
        stream.write_all(&out)?;
        stream.flush()
    }

    /// Sends a command and fails on an error for its reply.
    fn tell(&mut self, command: &[&str]) -> io::Result<()> {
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
    /// What was pushed while a reply was awaited.
    pushed: Vec<Value>,
}

impl Client {
    pub fn connect(server: Server) -> io::Result<Self> {
        let mut client = Self {
            server,
            connection: None,
            db: None,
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

    fn open(&self) -> io::Result<Connection> {
        let addr = &self.server.addr;
        let socket = TcpStream::connect(addr)
            .map_err(|e| io::Error::new(e.kind(), format!("{addr}: {e}")))?;
        socket.set_write_timeout(Some(PATIENCE))?;
        let stream: Box<dyn Duplex> = match &self.server.tls {
            Some((config, name)) => {
                let name = ServerName::try_from(name.clone()).map_err(io::Error::other)?;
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

    /// Runs one command. After an error of the connection the next call makes
    /// another, as a reply of this one may still arrive.
    pub fn call(&mut self, args: &[&str]) -> io::Result<Value> {
        // The server may have dropped one left idle. Seen before sending, so
        // that no command is sent twice.
        let kept = self
            .connection
            .take()
            .and_then(|mut c| (!c.closed()).then_some(c));
        let mut connection = match kept {
            Some(connection) => connection,
            None => self.open()?,
        };
        connection.send(args)?;
        // In RESP3 these are answered by pushes.
        let pushes_reply = args
            .first()
            .is_some_and(|name| name.to_ascii_lowercase().ends_with("subscribe"));
        let reply = loop {
            match read(&mut connection.stream)? {
                push @ Value::Push(_) if !pushes_reply => self.pushed.push(push),
                reply => break reply,
            }
        };
        self.connection = Some(connection);

        if !matches!(reply, Value::Error(_)) {
            self.remember(args);
        }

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

    /// Keeps what the next connection has to be told again.
    fn remember(&mut self, args: &[&str]) {
        let is = |name: &str| args.first().is_some_and(|a| a.eq_ignore_ascii_case(name));

        match args {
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
}
