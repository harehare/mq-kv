//! What goes over the connection to the server that takes the slots.

use std::io::{self, Read, Write};
use std::sync::mpsc::{Receiver, Sender};
use std::time::Duration;

use mio::Waker;

use crate::address::Address;
use crate::db::Bytes;
use crate::replication::{self, Credentials};
use crate::resp;

/// Why a chunk was not taken.
pub(super) enum Trouble {
    /// The other said so, and has not done what it was asked.
    Refused(String),
    /// Nothing tells what it has done.
    Lost(io::Error),
}

impl From<io::Error> for Trouble {
    fn from(e: io::Error) -> Self {
        Self::Lost(e)
    }
}

/// Sends each chunk of commands and waits for all of their replies, which are
/// told of as one.
pub(super) fn send(
    address: &Address,
    credentials: &Credentials,
    patience: Duration,
    chunks: &Receiver<Vec<u8>>,
    reports: &Sender<Result<(), Trouble>>,
    waker: Option<&Waker>,
) {
    let mut stream = replication::open_patiently(address, credentials, patience);

    for chunk in chunks {
        let result = match &mut stream {
            Ok(stream) => exchange(stream, &chunk),
            Err(e) => Err(Trouble::Refused(format!("cannot connect: {e}"))),
        };
        let failed = result.is_err();

        if reports.send(result).is_err() {
            break;
        }

        if let Some(waker) = waker {
            // It also looks every so often.
            let _ = waker.wake();
        }

        if failed {
            break;
        }
    }
}

fn exchange(stream: &mut (impl Read + Write), chunk: &[u8]) -> Result<(), Trouble> {
    let mut rest = chunk;
    let mut expected = 0;

    while let Some((_, used)) = resp::parse(rest).map_err(|e| io::Error::other(e.0))? {
        rest = &rest[used..];
        expected += 1;
    }

    stream.write_all(chunk)?;
    stream.flush()?;
    let (mut input, mut read) = (Vec::new(), [0; 16 * 1024]);

    while expected > 0 {
        let n = stream.read(&mut read)?;

        if n == 0 {
            return Err(io::Error::other("closed the connection").into());
        }

        input.extend_from_slice(&read[..n]);
        let mut done = 0;

        while expected > 0 {
            let refused = |e: io::Error| Trouble::Refused(e.to_string());
            let Some(used) = skip_reply(&input[done..]).map_err(refused)? else {
                break;
            };

            done += used;
            expected -= 1;
        }

        input.drain(..done);
    }

    Ok(())
}

/// How long the reply at the start of `input` is, if all of it is there. An
/// error, also inside an array, is one.
fn skip_reply(input: &[u8]) -> io::Result<Option<usize>> {
    let Some(end) = input.windows(2).position(|w| w == b"\r\n") else {
        return Ok(None);
    };
    let Some((&kind, line)) = input[..end].split_first() else {
        return Err(io::Error::other("not a reply"));
    };
    let mut used = end + 2;
    let count = || {
        let text = std::str::from_utf8(line).ok();
        let count = text.and_then(|t| t.parse::<i64>().ok());
        count.ok_or_else(|| io::Error::other("not a reply"))
    };

    match kind {
        b'-' => return Err(io::Error::other(String::from_utf8_lossy(line))),
        b'$' => {
            if let Ok(length) = usize::try_from(count()?) {
                used += length + 2;
            }
        }
        b'*' => {
            for _ in 0..count()?.max(0) {
                match skip_reply(&input[used.min(input.len())..])? {
                    Some(n) => used += n,
                    None => return Ok(None),
                }
            }
        }
        _ => {}
    }

    Ok((used <= input.len()).then_some(used))
}

/// `CLUSTER SYNCSLOTS TAKE`, ready to send.
pub(super) fn take() -> Vec<u8> {
    let words: [&[u8]; 3] = [b"CLUSTER", b"SYNCSLOTS", b"TAKE"];
    let args: Vec<Bytes> = words.iter().map(|w| w.to_vec()).collect();
    let mut out = Vec::new();
    resp::encode_command(&args, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::skip_reply;

    #[test]
    fn a_reply_is_skipped_once_all_of_it_is_there() {
        let whole: [&[u8]; 6] = [
            b"+OK\r\n",
            b":12\r\n",
            b"$3\r\nabc\r\n",
            b"$-1\r\n",
            b"*-1\r\n",
            b"*2\r\n*1\r\n+QUEUED\r\n$0\r\n\r\n",
        ];

        for reply in whole {
            let mut followed = reply.to_vec();
            followed.extend_from_slice(b"+next\r\n");
            assert_eq!(skip_reply(&followed).unwrap(), Some(reply.len()));

            for short in 0..reply.len() {
                assert_eq!(skip_reply(&reply[..short]).unwrap(), None, "{short}");
            }
        }
    }

    #[test]
    fn an_error_is_told_of_also_inside_an_array() {
        assert!(skip_reply(b"-OOM no room\r\n").is_err());
        assert!(skip_reply(b"*2\r\n:1\r\n-ERR no\r\n").is_err());
    }
}
