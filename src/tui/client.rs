//! The connection: commands out, RESP2 replies back.

use std::io::{self, BufRead, BufReader, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use mq_kv::resp::encode_command;

/// A reply longer than this takes is given up, so that the screen never hangs.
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
}

impl Value {
    /// The text of it, for a reply that is one thing.
    pub fn text(&self) -> String {
        match self {
            Self::Status(s) | Self::Error(s) => s.clone(),
            Self::Int(n) => n.to_string(),
            Self::Bulk(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            Self::Null => "(nil)".into(),
            Self::Array(items) => format!("({} items)", items.len()),
        }
    }

    pub fn into_items(self) -> Vec<Value> {
        match self {
            Self::Array(items) => items,
            _ => Vec::new(),
        }
    }
}

pub struct Client {
    pub addr: String,
    /// Sent to `AUTH` on every connection.
    login: Option<Vec<String>>,
    stream: Option<BufReader<TcpStream>>,
    /// What `SELECT` last chose, for the next connection.
    db: Option<String>,
}

impl Client {
    pub fn connect(addr: &str, login: Option<Vec<String>>) -> io::Result<Self> {
        let mut client = Self {
            addr: addr.into(),
            login,
            stream: None,
            db: None,
        };
        let reply = client.call(&["PING"])?;

        match reply {
            Value::Error(e) => Err(io::Error::other(e)),
            _ => Ok(client),
        }
    }

    fn open(&self) -> io::Result<BufReader<TcpStream>> {
        let stream = TcpStream::connect(&self.addr)
            .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", self.addr)))?;
        stream.set_read_timeout(Some(PATIENCE))?;
        stream.set_write_timeout(Some(PATIENCE))?;
        let mut stream = BufReader::new(stream);

        if let Some(login) = &self.login {
            let mut args = vec!["AUTH"];
            args.extend(login.iter().map(String::as_str));
            send(&mut stream, &[&args])?;

            if let Value::Error(e) = read(&mut stream)? {
                return Err(io::Error::other(e));
            }
        }

        // Looking at a key is not using it: eviction is to go by the clients.
        // A server without this replies an error, which does no harm.
        send(&mut stream, &[&["CLIENT", "NO-TOUCH", "ON"]])?;
        read(&mut stream)?;

        if let Some(db) = &self.db {
            send(&mut stream, &[&["SELECT", db]])?;
            read(&mut stream)?;
        }

        Ok(stream)
    }

    /// Runs one command.
    pub fn call(&mut self, args: &[&str]) -> io::Result<Value> {
        let mut replies = self.pipeline(&[args])?;
        let reply = replies.pop().ok_or(ErrorKind::UnexpectedEof)?;

        if let [name, db] = args
            && name.eq_ignore_ascii_case("SELECT")
            && matches!(reply, Value::Status(_))
        {
            self.db = Some((*db).into());
        }

        Ok(reply)
    }

    /// Runs several at once. After an error of the connection the next call
    /// makes another, as replies of this one may still arrive.
    pub fn pipeline(&mut self, commands: &[&[&str]]) -> io::Result<Vec<Value>> {
        // The server may have dropped one left idle. Seen before sending, so
        // that no command is sent twice.
        let kept = self.stream.take().filter(|s| !closed(s.get_ref()));
        let mut stream = match kept {
            Some(stream) => stream,
            None => self.open()?,
        };
        send(&mut stream, commands)?;
        let replies: io::Result<Vec<_>> = commands.iter().map(|_| read(&mut stream)).collect();

        if replies.is_ok() {
            self.stream = Some(stream);
        }

        replies
    }
}

/// Whether the other end has closed, with nothing of it left to read.
fn closed(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return true;
    }

    let seen = stream.peek(&mut [0]);
    let open = matches!(&seen, Err(e) if e.kind() == ErrorKind::WouldBlock);
    stream.set_nonblocking(false).is_err() || !open
}

fn send(stream: &mut BufReader<TcpStream>, commands: &[&[&str]]) -> io::Result<()> {
    let mut out = Vec::new();

    for command in commands {
        let args: Vec<Vec<u8>> = command.iter().map(|a| a.as_bytes().to_vec()).collect();
        encode_command(&args, &mut out);
    }

    stream.get_mut().write_all(&out)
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
        b'$' => match usize::try_from(number()?) {
            Err(_) => Value::Null,
            Ok(length) => {
                let mut body = Vec::new();
                from.take(length as u64 + 2).read_to_end(&mut body)?;

                if body.len() != length + 2 {
                    return Err(ErrorKind::UnexpectedEof.into());
                }

                body.truncate(length);
                Value::Bulk(body)
            }
        },
        b'*' => match usize::try_from(number()?) {
            Err(_) => Value::Null,
            Ok(count) => Value::Array((0..count).map(|_| read(from)).collect::<io::Result<_>>()?),
        },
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
}
