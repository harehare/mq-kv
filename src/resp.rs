//! Request parsing and reply encoding, in RESP2 and RESP3.

mod gather;

use crate::intset::Digits;

pub use gather::Gather;

const MAX_LINE: usize = 64 * 1024;
const MAX_ARGS: usize = 1024 * 1024;
/// The longest argument taken, and the longest that a command may make a string.
///
/// Clients are held to `proto-max-bulk-len`. What has been taken once, as the
/// log and the stream of a primary have it, is held to `MAX` alone, so that
/// lowering the setting loses nothing. That is what `default` gives.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BulkLimit(usize);

impl BulkLimit {
    /// The least the setting goes down to, as in Valkey.
    pub const MIN: Self = Self(1024 * 1024);
    /// What clients are held to unless told otherwise, as in Valkey.
    pub const CLIENT: Self = Self(512 * 1024 * 1024);
    /// The most there is.
    pub const MAX: Self = Self(1024 * 1024 * 1024);

    /// A limit of `bytes`, if it is in range.
    pub fn new(bytes: usize) -> Option<Self> {
        (Self::MIN.0..=Self::MAX.0)
            .contains(&bytes)
            .then_some(Self(bytes))
    }

    /// In bytes.
    pub const fn get(self) -> usize {
        self.0
    }
}

impl Default for BulkLimit {
    fn default() -> Self {
        Self::MAX
    }
}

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

/// Reads how many arguments follow, and where they start. `None` means more input
/// is needed, or that this is an inline command.
fn array(buf: &[u8]) -> Result<Option<(usize, usize)>, ProtocolError> {
    let Some((head, pos)) = line(buf, 0)? else {
        return Ok(None);
    };
    let Some(count) = head.strip_prefix(b"*") else {
        return Ok(None);
    };
    let count = number(count)
        .filter(|&n| n <= MAX_ARGS as i64)
        .ok_or(ProtocolError("invalid multibulk length"))?;

    Ok(Some((count.max(0) as usize, pos)))
}

/// Reads the length of the argument at `pos`, and where its bytes start. `None`
/// means more input is needed.
fn header(
    buf: &[u8],
    pos: usize,
    limit: BulkLimit,
) -> Result<Option<(usize, usize)>, ProtocolError> {
    let Some((head, start)) = line(buf, pos)? else {
        return Ok(None);
    };
    let len = head
        .strip_prefix(b"$")
        .and_then(number)
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n <= limit.get())
        .ok_or(ProtocolError("invalid bulk length"))?;

    Ok(Some((len, start)))
}

/// Reads the argument at `pos`, and where the next one starts. `None` means more
/// input is needed.
fn bulk(buf: &[u8], pos: usize, limit: BulkLimit) -> Result<Option<(&[u8], usize)>, ProtocolError> {
    let Some((len, start)) = header(buf, pos, limit)? else {
        return Ok(None);
    };
    let end = start + len;

    match buf.get(end..end + 2) {
        Some(b"\r\n") => Ok(Some((&buf[start..end], end + 2))),
        Some(_) => Err(ProtocolError("bulk string not terminated")),
        None => Ok(None),
    }
}

/// Parses one command from the front of `buf`, returning it and the bytes used.
/// `None` means more input is needed. An empty command is to be ignored.
pub fn parse(buf: &[u8]) -> Result<Option<(Args, usize)>, ProtocolError> {
    parse_within(buf, BulkLimit::MAX)
}

/// Like `parse`, of what a client sends, with no argument longer than `limit`.
pub fn parse_within(buf: &[u8], limit: BulkLimit) -> Result<Option<(Args, usize)>, ProtocolError> {
    let Some((count, mut pos)) = array(buf)? else {
        // Inline command, as typed into `nc` or telnet.
        return Ok(line(buf, 0)?.map(|(head, pos)| {
            let args = head
                .split(u8::is_ascii_whitespace)
                .filter(|a| !a.is_empty())
                .map(<[u8]>::to_vec)
                .collect();
            (args, pos)
        }));
    };

    // Bounded, as the count is only a claim so far.
    let mut args = Vec::with_capacity(count.min(16));

    for _ in 0..count {
        let Some((arg, next)) = bulk(buf, pos, limit)? else {
            return Ok(None);
        };

        args.push(arg.to_vec());
        pos = next;
    }

    Ok(Some((args, pos)))
}

/// How far a command that has not all arrived has been read, so that the rest of
/// it is not read from the start each time more comes: one of a million
/// arguments comes in hundreds of parts.
#[derive(Debug, Default)]
pub struct Partial {
    /// Where the first argument not known to be whole starts, or 0 when nothing
    /// is known.
    pos: usize,
    /// How many arguments are left from there.
    left: usize,
}

impl Partial {
    /// Whether a command has been read in part.
    pub fn is_open(&self) -> bool {
        self.pos > 0
    }

    /// Like the function `parse`. Until it returns a command, `buf` must be what
    /// it was the last time with more at its end.
    pub fn parse(
        &mut self,
        buf: &[u8],
        limit: BulkLimit,
    ) -> Result<Option<(Args, usize)>, ProtocolError> {
        if self.is_open() && !self.advance(buf, limit)? {
            return Ok(None);
        }

        let parsed = parse_within(buf, limit)?;

        if parsed.is_some() {
            *self = Self::default();
        } else {
            self.advance(buf, limit)?;
        }

        Ok(parsed)
    }

    /// Passes over the arguments that are whole. Returns whether all are.
    fn advance(&mut self, buf: &[u8], limit: BulkLimit) -> Result<bool, ProtocolError> {
        if !self.is_open() {
            let Some((count, pos)) = array(buf)? else {
                return Ok(false);
            };
            *self = Self { pos, left: count };
        }

        while self.left > 0 {
            let Some((_, pos)) = bulk(buf, self.pos, limit)? else {
                return Ok(false);
            };
            self.pos = pos;
            self.left -= 1;
        }

        Ok(true)
    }
}

/// A reply to a client.
#[derive(Debug, PartialEq)]
pub enum Reply {
    /// A status line such as `OK`.
    Simple(&'static str),
    /// A status line made while running, as by a script. It has no line break.
    Status(String),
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
            Self::Status(s) => line_reply(out, b'+', s.as_bytes()),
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
    encode_command_start(args.len(), out);

    for arg in args {
        encode_argument(arg, out);
    }
}

/// Starts a command of `len` arguments, each to be added by `encode_argument`.
pub(crate) fn encode_command_start(len: usize, out: &mut Vec<u8>) {
    number_reply(out, b'*', len);
}

pub(crate) fn encode_argument(arg: &[u8], out: &mut Vec<u8>) {
    bulk_reply(out, arg);
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rstest::rstest;

    #[test]
    fn waits_for_a_whole_command() {
        let input = b"*2\r\n$3\r\nGET\r\n$3\r\na\r\n\r\n";

        for cut in 0..input.len() {
            assert_eq!(parse(&input[..cut]), Ok(None), "cut at {cut}");
        }

        let args = vec![b"GET".to_vec(), b"a\r\n".to_vec()];
        assert_eq!(parse(input), Ok(Some((args, input.len()))));
    }

    #[rstest]
    #[case::two(b"*2\r\n$3\r\nGET\r\n$3\r\na\r\n\r\n*1\r\n$4\r\nPING\r\n")]
    #[case::what_looks_like_lengths(b"*3\r\n$0\r\n\r\n$1\r\n*\r\n$2\r\n$1\r\n")]
    #[case::inline(b"PING a b\r\n")]
    #[case::of_nothing(b"*0\r\n")]
    #[case::less_than_nothing(b"*-1\r\n")]
    #[case::not_a_count(b"*x\r\n")]
    #[case::null_argument(b"*2\r\n$1\r\na\r\n$-1\r\n")]
    #[case::longer_than_it_says(b"*2\r\n$1\r\nab\r\n")]
    #[case::not_a_string(b"*2\r\n$1\r\na\r\n:1\r\n")]
    fn a_command_in_parts_is_read_as_a_whole_one(#[case] input: &[u8]) {
        for step in 1..=input.len() {
            let mut partial = Partial::default();

            for end in (step..=input.len()).step_by(step) {
                let expected = parse(&input[..end]);
                assert_eq!(
                    partial.parse(&input[..end], BulkLimit::MAX),
                    expected,
                    "{end} by {step}"
                );

                if expected != Ok(None) {
                    assert!(expected.is_err() || !partial.is_open());
                    break;
                }
            }
        }
    }

    proptest! {
        /// What is nearly a number, and what is at the limits of one.
        #[test]
        fn numbers_are_read_as_from_a_string(
            text in prop_oneof![
                "[-+ ]{0,2}[0-9]{0,20}[a/: é]?",
                "-?92233720368547758[0-9]{2}0?",
                any::<i64>().prop_map(|n| n.to_string()),
            ],
        ) {
            prop_assert_eq!(number(text.as_bytes()), text.parse().ok());
        }

        #[test]
        fn a_command_is_read_as_it_was_sent(
            args in prop::collection::vec(any::<Vec<u8>>(), 1..6),
            rest in any::<Vec<u8>>(),
        ) {
            let mut sent = Vec::new();
            encode_command(&args, &mut sent);
            let length = sent.len();
            sent.extend(rest);
            prop_assert_eq!(parse(&sent), Ok(Some((args, length))));
        }
    }

    #[test]
    fn inline_command() {
        let args = vec![b"SET".to_vec(), b"k".to_vec(), b"v".to_vec()];
        assert_eq!(parse(b"SET  k v\r\nPING"), Ok(Some((args, 10))));
    }

    #[rstest]
    #[case(b"*x\r\n")]
    #[case(b"*1\r\n$-5\r\n")]
    #[case(b"*1\r\n$99999999999\r\n")]
    #[case(b"*1\r\n:1\r\n")]
    #[case(b"*1\r\n$1\r\nab\r\n")]
    fn rejects_bad_lengths(#[case] input: &[u8]) {
        assert!(parse(input).is_err());
    }
}
