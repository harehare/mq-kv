//! RESP2 request parsing and reply encoding.

use std::io::Write;

const MAX_LINE: usize = 64 * 1024;
const MAX_ARGS: usize = 1024 * 1024;
/// Largest argument accepted, in bytes.
pub const MAX_BULK: usize = 64 * 1024 * 1024;

/// A command: its name and arguments.
pub type Args = Vec<Vec<u8>>;

/// A request that is not valid RESP.
#[derive(Debug, PartialEq)]
pub struct ProtocolError(pub &'static str);

/// Returns the next line without its terminator, and the offset after it.
fn line(buf: &[u8], from: usize) -> Result<Option<(&[u8], usize)>, ProtocolError> {
    let rest = &buf[from..];

    match rest.iter().take(MAX_LINE).position(|&b| b == b'\n') {
        Some(end) => {
            let text = &rest[..end];
            Ok(Some((
                text.strip_suffix(b"\r").unwrap_or(text),
                from + end + 1,
            )))
        }
        None if rest.len() >= MAX_LINE => Err(ProtocolError("line too long")),
        None => Ok(None),
    }
}

fn number(text: &[u8]) -> Option<i64> {
    std::str::from_utf8(text).ok()?.parse().ok()
}

/// Parses one command from the front of `buf`, returning it and the bytes used.
/// `None` means more input is needed. An empty command is to be ignored.
pub fn parse(buf: &[u8]) -> Result<Option<(Args, usize)>, ProtocolError> {
    let Some((head, mut pos)) = line(buf, 0)? else {
        return Ok(None);
    };

    let Some(count) = head.strip_prefix(b"*") else {
        // Inline command, as typed into `nc` or telnet.
        let args = head
            .split(u8::is_ascii_whitespace)
            .filter(|a| !a.is_empty())
            .map(<[u8]>::to_vec)
            .collect();
        return Ok(Some((args, pos)));
    };

    let count = number(count)
        .filter(|&n| n <= MAX_ARGS as i64)
        .ok_or(ProtocolError("invalid multibulk length"))?;
    // Bounded, as the count is only a claim so far.
    let mut args = Vec::with_capacity(count.clamp(0, 16) as usize);

    for _ in 0..count.max(0) {
        let Some((head, start)) = line(buf, pos)? else {
            return Ok(None);
        };

        let len = head
            .strip_prefix(b"$")
            .and_then(number)
            .and_then(|n| usize::try_from(n).ok())
            .filter(|&n| n <= MAX_BULK)
            .ok_or(ProtocolError("invalid bulk length"))?;
        let end = start + len;

        match buf.get(end..end + 2) {
            Some(b"\r\n") => args.push(buf[start..end].to_vec()),
            Some(_) => return Err(ProtocolError("bulk string not terminated")),
            None => return Ok(None),
        }

        pos = end + 2;
    }

    Ok(Some((args, pos)))
}

/// A reply to a client.
#[derive(Debug, PartialEq)]
pub enum Reply {
    /// A status line such as `OK`.
    Simple(&'static str),
    /// The message includes its code, such as `ERR`.
    Error(String),
    /// An integer.
    Int(i64),
    /// A string.
    Bulk(Vec<u8>),
    /// A missing value.
    Null,
    /// A missing array.
    NullArray,
    /// A list of replies.
    Array(Vec<Reply>),
    /// Several replies to one command, as `SUBSCRIBE` sends.
    Many(Vec<Reply>),
}

impl Reply {
    /// The `OK` status.
    pub fn ok() -> Self {
        Self::Simple("OK")
    }

    /// Appends the wire form to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Simple(s) => line_reply(out, b'+', s.as_bytes()),
            Self::Error(message) => line_reply(out, b'-', message.as_bytes()),
            Self::Int(n) => number_reply(out, b':', n),
            Self::Bulk(data) => {
                number_reply(out, b'$', data.len());
                out.extend_from_slice(data);
                out.extend_from_slice(b"\r\n");
            }
            Self::Null => out.extend_from_slice(b"$-1\r\n"),
            Self::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Self::Many(replies) => replies.iter().for_each(|r| r.encode(out)),
            Self::Array(items) => {
                number_reply(out, b'*', items.len());

                for item in items {
                    item.encode(out);
                }
            }
        }
    }
}

fn number_reply(out: &mut Vec<u8>, kind: u8, n: impl std::fmt::Display) {
    out.push(kind);
    // Writing to a `Vec` cannot fail.
    let _ = write!(out, "{n}\r\n");
}

fn line_reply(out: &mut Vec<u8>, kind: u8, text: &[u8]) {
    out.push(kind);
    out.extend(
        text.iter()
            .map(|&b| if b == b'\r' || b == b'\n' { b' ' } else { b }),
    );
    out.extend_from_slice(b"\r\n");
}

/// Encodes a command the way a client sends it.
pub fn encode_command(args: &[Vec<u8>], out: &mut Vec<u8>) {
    Reply::Array(args.iter().cloned().map(Reply::Bulk).collect()).encode(out);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_for_a_whole_command() {
        let input = b"*2\r\n$3\r\nGET\r\n$3\r\na\r\n\r\n";

        for cut in 0..input.len() {
            assert_eq!(parse(&input[..cut]), Ok(None), "cut at {cut}");
        }

        let args = vec![b"GET".to_vec(), b"a\r\n".to_vec()];
        assert_eq!(parse(input), Ok(Some((args, input.len()))));
    }

    #[test]
    fn inline_command() {
        let args = vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()];
        assert_eq!(parse(b"SET  k v\r\nPING"), Ok(Some((args, 10))));
    }

    #[test]
    fn rejects_bad_lengths() {
        for input in [
            &b"*x\r\n"[..],
            b"*1\r\n$-5\r\n",
            b"*1\r\n$99999999999\r\n",
            b"*1\r\n:1\r\n",
            b"*1\r\n$1\r\nab\r\n",
        ] {
            assert!(parse(input).is_err(), "{input:?}");
        }
    }
}
