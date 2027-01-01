//! What a connection has sent, and the commands in it.

use std::collections::VecDeque;
use std::io::{self, Read};

use crate::resp::{self, Args, BulkLimit, Gather, Partial, ProtocolError};

/// Read of a long argument at once, before the time of the turn is looked at.
const AT_ONCE: usize = 1024 * 1024;
/// Input parsed ahead ends with the command that reaches this many bytes.
const MAX_AHEAD: usize = 64 * 1024;
/// Input a client may buffer, however low `proto-max-bulk-len` is: commands of
/// many arguments need it.
const LEAST_QUERY_BUFFER: usize = 128 * 1024 * 1024;

/// Input a client may buffer, room for a command with an argument as long as
/// one may be.
pub(in crate::server) fn query_limit(longest: BulkLimit) -> usize {
    (2 * longest.get()).max(LEAST_QUERY_BUFFER)
}

/// Where a command was taken from, and so how to leave it there.
#[derive(Debug, Clone, Copy)]
pub(super) enum Source {
    /// The buffer, where it took this many bytes.
    Buffer(usize),
    /// Collected apart, as it has a long argument.
    Gathered,
}

/// Commands parsed but not run yet, with the length of each. They are still in
/// the buffer.
pub(super) type Ahead = VecDeque<(Args, usize)>;

/// What a read got.
pub(super) struct Got {
    /// How many bytes came, which may be some even when it ended in an error.
    pub(super) bytes: usize,
    pub(super) result: io::Result<usize>,
    /// Whether there may be more to read at once, if the read told.
    pub(super) full: Option<bool>,
}

#[derive(Default)]
pub(super) struct Input {
    buffer: Vec<u8>,
    /// Bytes of `buffer` already taken.
    used: usize,
    /// The command after them, if only part of it is there.
    partial: Partial,
    /// A command with a long argument, which is read apart from `buffer`.
    gather: Option<Gather>,
}

impl Input {
    /// Reads once, into `chunk` and from there to the buffer, or straight into a
    /// long argument.
    pub(super) fn read(&mut self, from: &mut impl Read, chunk: &mut [u8]) -> Got {
        // What came before a long argument's rest has to be taken first.
        let taken = self.used == self.buffer.len();

        match self.gather.as_mut().filter(|g| taken && g.wants_read()) {
            Some(gather) => {
                let before = gather.len();
                // It stops early only for an error, such as nothing being there,
                // or at the end of the stream, which the next read tells of.
                let result = gather.read_from(from, AT_ONCE);

                Got {
                    bytes: gather.len() - before,
                    result,
                    full: Some(true),
                }
            }
            None => {
                let result = from.read(chunk);
                let bytes = *result.as_ref().unwrap_or(&0);
                self.buffer.extend_from_slice(&chunk[..bytes]);
                // A short read emptied the socket. What comes later, the end of
                // the stream too, is a new event. Not so on Windows, where mio
                // tells of nothing more until a read has found nothing there.
                let full = result
                    .is_ok()
                    .then_some(cfg!(windows) || bytes == chunk.len());

                Got {
                    bytes,
                    result,
                    full,
                }
            }
        }
    }

    /// Gives a long argument what is in the buffer of it. Returns `false` while
    /// its command is not whole.
    pub(super) fn fill_gather(&mut self, longest: BulkLimit) -> Result<bool, ProtocolError> {
        let Some(gather) = self.gather.as_mut().filter(|g| !g.is_whole()) else {
            return Ok(true);
        };

        self.used += gather.take(&self.buffer[self.used..], longest)?;
        Ok(gather.is_whole())
    }

    /// Parses the next whole commands into `ahead`, up to `batch`, unless one is
    /// in part read.
    pub(super) fn parse_ahead(&self, batch: usize, longest: BulkLimit, ahead: &mut Ahead) {
        if self.partial.is_open() || self.gather.is_some() {
            return;
        }

        ahead.reserve(batch);
        let rest = &self.buffer[self.used..];
        let mut used = 0;

        while ahead.len() < batch && used < MAX_AHEAD {
            // Cut short or wrong, which `take` sees to.
            let Ok(Some((args, n))) = resp::parse_within(&rest[used..], longest) else {
                return;
            };

            used += n;
            ahead.push_back((args, n));
        }
    }

    /// Takes the next command, from `ahead` if it has been parsed already.
    pub(super) fn take(
        &mut self,
        ahead: &mut Ahead,
        longest: BulkLimit,
    ) -> Result<Option<(Args, Source)>, ProtocolError> {
        // Nothing in the buffer is part of one that was gathered.
        if let Some(gather) = self.gather.take_if(|g| g.is_whole()) {
            return Ok(Some((gather.into_args(), Source::Gathered)));
        }

        let next = match ahead.pop_front() {
            Some(command) => Some(command),
            None => self.partial.parse(&self.buffer[self.used..], longest)?,
        };

        Ok(next.map(|(args, n)| {
            self.used += n;
            (args, Source::Buffer(n))
        }))
    }

    /// Leaves the command last taken to be taken again.
    pub(super) fn put_back(&mut self, args: Args, source: Source) {
        match source {
            // It is read from there again.
            Source::Buffer(n) => self.used -= n,
            Source::Gathered => self.gather = Some(Gather::whole(args)),
        }
    }

    /// Reads the command that is in the buffer in part by itself from here on,
    /// if it waits for a long argument.
    pub(super) fn start_gather(&mut self, longest: BulkLimit) -> Result<bool, ProtocolError> {
        let rest = &self.buffer[self.used..];
        let Some(gather) = Gather::start(&mut self.partial, rest, longest)? else {
            return Ok(false);
        };

        self.gather = Some(gather);
        self.used = self.buffer.len();
        Ok(true)
    }

    /// Lets go of what has been taken.
    pub(super) fn compact(&mut self) {
        // Moving the rest down only once it is the smaller part.
        if self.used >= self.buffer.len() - self.used {
            self.buffer.drain(..self.used);
            self.used = 0;
        }
    }

    /// Bytes that wait to be taken.
    pub(super) fn waiting(&self) -> usize {
        self.buffer.len() - self.used + self.gathered()
    }

    /// Bytes of memory it takes. Of a long argument, what has come of it, not
    /// what it claims to be.
    pub(super) fn memory(&self) -> usize {
        self.buffer.capacity() + self.gathered()
    }

    fn gathered(&self) -> usize {
        self.gather.as_ref().map_or(0, Gather::len)
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use super::*;

    /// Numbers that look random enough, and the same ones for a seed.
    struct Random(u64);

    impl Random {
        fn below(&mut self, limit: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % limit as u64) as usize
        }
    }

    /// What a socket has, which it gives in parts of any size.
    struct Socket<'a> {
        bytes: &'a [u8],
        random: Random,
        /// How much may be read before it has no more for now.
        ready: usize,
    }

    impl Read for Socket<'_> {
        fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
            if self.ready == 0 && !self.bytes.is_empty() {
                let most = [3, 100, 5_000, 200_000][self.random.below(4)];
                self.ready = 1 + self.random.below(most);
                return Err(ErrorKind::WouldBlock.into());
            }

            let n = into.len().min(self.ready).min(self.bytes.len());
            into[..n].copy_from_slice(&self.bytes[..n]);
            self.bytes = &self.bytes[n..];
            self.ready -= n;
            Ok(n)
        }
    }

    /// A command with arguments of all sizes, many of them near where reading
    /// them changes.
    fn command(random: &mut Random) -> Args {
        (0..1 + random.below(5))
            .map(|_| {
                let len = match random.below(10) {
                    0 => 64 * 1024 - 3 + random.below(6),
                    1 => random.below(200_000),
                    _ => random.below(20),
                };
                let first = random.below(256);
                (0..len).map(|i| (i + first) as u8).collect()
            })
            .collect()
    }

    /// Reads all of `bytes` as a connection does, and returns the commands up to
    /// the first that is not valid.
    fn read_all(bytes: &[u8], seed: u64) -> (Vec<Args>, Option<ProtocolError>) {
        let mut socket = Socket {
            bytes,
            random: Random(seed),
            ready: 0,
        };
        let mut random = Random(seed ^ 0x9e37_79b9_7f4a_7c15);
        let mut input = Input::default();
        let mut chunk = vec![0; [7, 1024, 64 * 1024][random.below(3)]];
        let mut commands = Vec::new();
        let longest = BulkLimit::CLIENT;

        loop {
            let got = input.read(&mut socket, &mut chunk);
            let ended = matches!(got.result, Ok(0));
            let batch = 1 + random.below(3);
            let before = commands.len();
            let mut left = false;
            let mut ahead = Ahead::new();

            let error = loop {
                match input.fill_gather(longest) {
                    Ok(true) => {}
                    Ok(false) => break None,
                    Err(error) => break Some(error),
                }

                if batch > 1 && ahead.is_empty() {
                    input.parse_ahead(batch, longest, &mut ahead);
                }

                match input.take(&mut ahead, longest) {
                    // Left for later, as by a pause. What was parsed ahead is
                    // then forgotten.
                    Ok(Some((args, source))) if random.below(8) == 0 => {
                        input.put_back(args, source);
                        left = true;
                        break None;
                    }
                    Ok(Some((args, _))) => commands.push(args),
                    Ok(None) => match input.start_gather(longest) {
                        Ok(true) => {}
                        Ok(false) => break None,
                        Err(error) => break Some(error),
                    },
                    Err(error) => break Some(error),
                }
            };

            input.compact();

            if error.is_some() {
                return (commands, error);
            }

            // Done once nothing more comes and nothing more comes of what has.
            if ended && got.bytes == 0 && !left && commands.len() == before {
                return (commands, None);
            }
        }
    }

    fn rounds() -> u64 {
        let wanted = std::env::var("MQKV_FUZZ_ROUNDS").ok();
        wanted.and_then(|n| n.parse().ok()).unwrap_or(100)
    }

    #[test]
    fn commands_come_out_as_they_went_in_however_they_are_cut() {
        for seed in 1..=rounds() {
            let mut random = Random(seed.wrapping_mul(0x2545_f491_4f6c_dd1d));
            let sent: Vec<Args> = (0..1 + random.below(8))
                .map(|_| command(&mut random))
                .collect();
            let mut bytes = Vec::new();

            for command in &sent {
                resp::encode_command(command, &mut bytes);
            }

            let (got, error) = read_all(&bytes, seed);
            assert_eq!(error, None, "seed {seed}");
            assert!(got == sent, "seed {seed}");
        }
    }

    /// Broken requests are refused or waited for, never more than that, and what
    /// comes out does not depend on where they were cut.
    #[test]
    fn broken_requests_are_read_the_same_however_they_are_cut() {
        for seed in 1..=rounds() {
            let mut random = Random(seed.wrapping_mul(0x9e6c_63d0_876a_3f9d));
            let mut bytes = Vec::new();

            for _ in 0..1 + random.below(4) {
                resp::encode_command(&command(&mut random), &mut bytes);
            }

            for _ in 0..1 + random.below(4) {
                // The headers are in the first bytes, so those are hit often.
                let most = [40, bytes.len()][random.below(2)].min(bytes.len());
                let at = random.below(most.max(1));

                // Nothing left to break.
                if bytes.is_empty() {
                    break;
                }

                match random.below(4) {
                    0 => bytes[at] = b"*$\r\n-9 x"[random.below(8)],
                    1 => bytes.insert(at, b"*$\r\n19"[random.below(6)]),
                    2 => {
                        bytes.remove(at);
                    }
                    _ => bytes.truncate(at.max(1)),
                }
            }

            let first = read_once(&bytes);
            let cut = read_all(&bytes, seed);
            assert!(cut == first, "seed {seed}: {:?} {:?}", cut.1, first.1);
        }
    }

    /// The commands of `bytes` parsed where they are, all at once.
    fn read_once(mut bytes: &[u8]) -> (Vec<Args>, Option<ProtocolError>) {
        let mut commands = Vec::new();

        loop {
            match resp::parse_within(bytes, BulkLimit::CLIENT) {
                Ok(Some((args, n))) => {
                    commands.push(args);
                    bytes = &bytes[n..];
                }
                Ok(None) => return (commands, None),
                Err(error) => return (commands, Some(error)),
            }
        }
    }
}
