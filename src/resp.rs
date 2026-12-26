//! Request parsing and reply encoding, in RESP2 and RESP3.

use crate::intset::Digits;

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

/// Reads a whole number, as `str::parse` does but from bytes.
pub fn number(text: &[u8]) -> Option<i64> {
    let (negative, digits) = match text {
        [b'-', digits @ ..] => (true, digits),
        [b'+', digits @ ..] => (false, digits),
        digits => (false, digits),
    };

    if digits.is_empty() {
        return None;
    }

    // Counted down from zero, as `i64::MIN` has no positive counterpart.
    let number = digits.iter().try_fold(0i64, |number, &digit| {
        let digit = digit.wrapping_sub(b'0');
        let shifted = number.checked_mul(10).filter(|_| digit < 10)?;
        shifted.checked_sub(i64::from(digit))
    })?;

    if negative {
        Some(number)
    } else {
        number.checked_neg()
    }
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
    /// Keys and values in turn. An array in RESP2.
    Map(Vec<Reply>),
    /// Distinct items. An array in RESP2.
    Set(Vec<Reply>),
    /// A number with a fraction, as text. A string in RESP2.
    Double(Vec<u8>),
    /// Sent without being asked for. An array in RESP2.
    Push(Vec<Reply>),
    /// Text for people. A string in RESP2.
    Verbatim(Vec<u8>),
}

/// The version of the protocol a client speaks.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Protocol {
    /// What every client starts with.
    #[default]
    Resp2,
    /// Asked for with `HELLO 3`.
    Resp3,
}

impl Reply {
    /// The bytes of the strings in it, about what sending it takes.
    pub fn payload(&self) -> usize {
        match self {
            Self::Bulk(bytes) | Self::Double(bytes) => bytes.len(),
            Self::Array(items)
            | Self::Set(items)
            | Self::Map(items)
            | Self::Push(items)
            | Self::Many(items) => items.iter().map(Self::payload).sum(),
            _ => 0,
        }
    }

    /// The `OK` status.
    pub fn ok() -> Self {
        Self::Simple("OK")
    }

    /// A count, length, time or ID, which are never negative.
    pub fn count(n: impl TryInto<i64>) -> Self {
        // None reaches `i64::MAX` in memory or on a clock.
        Self::Int(n.try_into().unwrap_or(i64::MAX))
    }

    /// Appends the wire form to `out`.
    pub fn encode(&self, out: &mut Vec<u8>, protocol: Protocol) {
        let resp3 = protocol == Protocol::Resp3;

        match self {
            Self::Simple(s) => line_reply(out, b'+', s.as_bytes()),
            Self::Error(message) => line_reply(out, b'-', message.as_bytes()),
            Self::Int(n) => number_reply(out, b':', *n),
            Self::Bulk(data) => bulk_reply(out, data),
            Self::Null | Self::NullArray if resp3 => out.extend_from_slice(b"_\r\n"),
            Self::Null => out.extend_from_slice(b"$-1\r\n"),
            Self::NullArray => out.extend_from_slice(b"*-1\r\n"),
            Self::Double(text) if resp3 => line_reply(out, b',', text),
            Self::Double(text) => bulk_reply(out, text),
            Self::Verbatim(text) if resp3 => {
                number_reply(out, b'=', text.len() + 4);
                out.extend_from_slice(b"txt:");
                out.extend_from_slice(text);
                out.extend_from_slice(b"\r\n");
            }
            Self::Verbatim(text) => bulk_reply(out, text),
            Self::Many(replies) => replies.iter().for_each(|r| r.encode(out, protocol)),
            Self::Array(items) => aggregate(out, b'*', items.len(), items, protocol),
            Self::Map(items) if resp3 => aggregate(out, b'%', items.len() / 2, items, protocol),
            Self::Set(items) if resp3 => aggregate(out, b'~', items.len(), items, protocol),
            Self::Push(items) if resp3 => aggregate(out, b'>', items.len(), items, protocol),
            Self::Map(items) | Self::Set(items) | Self::Push(items) => {
                aggregate(out, b'*', items.len(), items, protocol)
            }
        }
    }
}

fn aggregate(out: &mut Vec<u8>, kind: u8, len: usize, items: &[Reply], protocol: Protocol) {
    number_reply(out, kind, len);

    for item in items {
        item.encode(out, protocol);
    }
}

fn bulk_reply(out: &mut Vec<u8>, data: &[u8]) {
    number_reply(out, b'$', data.len());
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

/// A number or a length on its own line. Every reply has some, so they are not
/// put through `fmt`.
fn number_reply(out: &mut Vec<u8>, kind: u8, n: impl TryInto<i64>) {
    out.push(kind);
    // No length reaches `i64::MAX` in memory.
    let digits = Digits::of(n.try_into().unwrap_or(i64::MAX));
    out.extend_from_slice(digits.as_bytes());
    out.extend_from_slice(b"\r\n");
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
    number_reply(out, b'*', args.len());

    for arg in args {
        bulk_reply(out, arg);
    }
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
    fn numbers_are_read_as_from_a_string() {
        let texts = [
            "",
            "-",
            "+",
            "0",
            "-0",
            "+7",
            "007",
            "12a",
            "a12",
            " 1",
            "1 ",
            "--1",
            "1-",
            "/",
            ":",
            "9223372036854775807",
            "9223372036854775808",
            "-9223372036854775808",
            "-9223372036854775809",
            "92233720368547758070",
            "é",
        ];

        for text in texts {
            assert_eq!(number(text.as_bytes()), text.parse().ok(), "{text:?}");
        }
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
