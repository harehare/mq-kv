//! A command with a long argument, taken out of the input as it comes, so that
//! the argument is read straight into the memory it stays in rather than through
//! the input buffer.

use std::io::{self, Read};

use super::{Args, BulkLimit, Partial, ProtocolError, array, bulk, header};

/// From this length on, an argument is read by itself.
const LONG: usize = 64 * 1024;

/// A command whose arguments are being collected.
pub struct Gather {
    /// Those that are whole.
    args: Args,
    /// How many are not.
    left: usize,
    /// The long one being read.
    long: Option<Long>,
}

struct Long {
    /// What has come of it and the line break after it.
    bytes: Vec<u8>,
    len: usize,
}

impl Long {
    /// Of a `len` bytes long argument. Room is reserved for all of it, but not
    /// touched before it comes.
    fn new(len: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(len + 2),
            len,
        }
    }

    fn missing(&self) -> usize {
        self.len + 2 - self.bytes.len()
    }
}

impl Gather {
    /// Takes over the command that `partial` has read part of in `buf`, if the
    /// argument it waits for is long. All of `buf` is then used.
    pub fn start(
        partial: &mut Partial,
        buf: &[u8],
        limit: BulkLimit,
    ) -> Result<Option<Self>, ProtocolError> {
        if !partial.is_open() || partial.left == 0 {
            return Ok(None);
        }

        let Some((len, start)) = header(buf, partial.pos, limit)? else {
            return Ok(None);
        };

        if len < LONG {
            return Ok(None);
        }

        let Some((count, mut pos)) = array(buf)? else {
            return Ok(None);
        };
        let mut args = Vec::with_capacity(count.min(16));

        for _ in partial.left..count {
            let Some((arg, next)) = bulk(buf, pos, limit)? else {
                return Ok(None);
            };
            args.push(arg.to_vec());
            pos = next;
        }

        let mut long = Long::new(len);
        long.bytes.extend_from_slice(&buf[start..]);
        let left = partial.left;
        *partial = Partial::default();

        Ok(Some(Self {
            args,
            left,
            long: Some(long),
        }))
    }

    /// Takes what it can of `buf`, which follows what came before, and returns
    /// how much that is.
    pub fn take(&mut self, buf: &[u8], limit: BulkLimit) -> Result<usize, ProtocolError> {
        let mut used = 0;

        loop {
            if let Some(long) = &mut self.long {
                let n = long.missing().min(buf.len() - used);
                long.bytes.extend_from_slice(&buf[used..used + n]);
                used += n;

                if long.missing() > 0 {
                    return Ok(used);
                }

                if !long.bytes.ends_with(b"\r\n") {
                    return Err(ProtocolError("bulk string not terminated"));
                }

                long.bytes.truncate(long.len);
                self.args.push(std::mem::take(&mut long.bytes));
                self.long = None;
                self.left -= 1;
            }

            if self.left == 0 {
                return Ok(used);
            }

            let Some((len, start)) = header(buf, used, limit)? else {
                return Ok(used);
            };

            if len >= LONG {
                self.long = Some(Long::new(len));
                used = start;
            } else {
                let Some((arg, next)) = bulk(buf, used, limit)? else {
                    return Ok(used);
                };
                self.args.push(arg.to_vec());
                used = next;
                self.left -= 1;
            }
        }
    }

    /// Whether a long argument is what comes next.
    pub fn wants_read(&self) -> bool {
        self.long.as_ref().is_some_and(|long| long.missing() > 0)
    }

    /// Reads more of the long argument, `most` bytes of it at the most. What was
    /// read before an error is kept, and counted by `len`.
    pub fn read_from(&mut self, from: &mut impl Read, most: usize) -> io::Result<usize> {
        match &mut self.long {
            Some(long) => {
                let most = long.missing().min(most);
                from.take(most as u64).read_to_end(&mut long.bytes)
            }
            None => Ok(0),
        }
    }

    /// Whether all of the command has come.
    pub fn is_whole(&self) -> bool {
        self.left == 0
    }

    /// The bytes of the arguments that have come.
    pub fn len(&self) -> usize {
        let long = self.long.as_ref().map_or(0, |long| long.bytes.len());
        self.args.iter().map(Vec::len).sum::<usize>() + long
    }

    /// Whether nothing has come.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The command, once it is whole.
    pub fn into_args(self) -> Args {
        self.args
    }

    /// A command that was collected and could not run yet.
    pub fn whole(args: Args) -> Self {
        Self {
            args,
            left: 0,
            long: None,
        }
    }
}
