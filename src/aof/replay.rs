//! Reading a log back: its commands one by one, checked against the checksums
//! between them, and applied to the databases.

use std::fmt;
use std::io::{self, Read, Write};

use super::beside::{POSITION, Position};
use super::{Checksum, checksum};
use crate::command::table::{self, Command, TransactionCmd};
use crate::command::{self, Log, Logged};
use crate::db::Databases;
use crate::resp::{self, Reply};

/// What is wrong with a log, as the cause of an `io::Error`.
#[derive(Debug)]
pub(super) struct Damage {
    /// Where in the log.
    pub at: u64,
    what: String,
    /// How much of the log can be used without it.
    pub cut: u64,
}

impl fmt::Display for Damage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "corrupt AOF at byte {}: {}", self.at, self.what)
    }
}

impl std::error::Error for Damage {}

pub(super) fn corrupt(what: &str, at: u64) -> io::Error {
    let what = what.to_string();
    io::Error::new(io::ErrorKind::InvalidData, Damage { at, what, cut: at })
}

fn apply(dbs: &mut Databases, logged: &Logged, offset: u64) -> io::Result<()> {
    let mut log = Log::default();

    match command::replay(dbs, &mut log, logged) {
        Reply::Error(e) => Err(corrupt(&e, offset)),
        _ => Ok(()),
    }
}

/// A transaction read so far, waiting for its `EXEC`.
struct Open {
    start: u64,
    /// The checksum up to there.
    sum: Checksum,
    commands: Vec<(u64, Logged)>,
}

/// How much of a log is read at a time.
const CHUNK: usize = 1024 * 1024;

/// Commands read from a log a part at a time, as all of it may be far larger
/// than the data it comes to.
pub(super) struct Commands<'a, R> {
    file: R,
    /// Read and not parsed yet, from `used` on.
    pub buffer: Vec<u8>,
    pub used: usize,
    /// Where in the log `buffer` starts.
    start: u64,
    /// Of the log up to `summed` in `buffer`.
    sum: Checksum,
    summed: usize,
    /// Where in `buffer` the last command starts.
    last: usize,
    /// Where in the log the last checksum ends.
    pub checked: u64,
    /// Goes on after a checksum that is wrong.
    pub lenient: bool,
    /// Gets each command, without the checksums.
    pub copy: Option<&'a mut dyn Write>,
    /// How many were read, without the checksums.
    pub read: u64,
    /// The last position read, which is not counted either.
    pub position: Option<Position>,
}

impl<'a, R: Read> Commands<'a, R> {
    pub(super) fn new(file: R) -> Self {
        Self {
            file,
            buffer: Vec::new(),
            used: 0,
            start: 0,
            sum: Checksum::default(),
            summed: 0,
            last: 0,
            checked: 0,
            lenient: false,
            copy: None,
            read: 0,
            position: None,
        }
    }

    /// The checksum of the log up to `end` in `buffer`.
    pub(super) fn sum_up_to(&mut self, end: usize) -> &mut Checksum {
        self.sum.add(&self.buffer[self.summed..end]);
        self.summed = end;
        &mut self.sum
    }

    /// Where the next command starts.
    pub(super) fn offset(&self) -> u64 {
        self.start + self.used as u64
    }

    /// Where the last one that `next` returned starts.
    fn last_offset(&self) -> u64 {
        self.start + self.last as u64
    }

    /// The next whole command, or `None` at the end or where one is cut short.
    pub(super) fn next(&mut self) -> io::Result<Option<Logged>> {
        loop {
            let rest = &self.buffer[self.used..];

            if rest.first().is_some_and(|&first| first != b'*') {
                return self.cut_short_by_zeros("expected a command");
            }

            match resp::parse(rest) {
                Ok(Some((args, length))) => {
                    let logged = Logged::parse(args).map_err(|e| corrupt(e, self.offset()))?;
                    self.last = self.used;
                    self.used += length;

                    if let [name, told] = logged.args.as_slice()
                        && name == checksum::NAME
                    {
                        self.check(told)?;
                        continue;
                    }

                    if logged.args[0] == POSITION {
                        let position = Position::parse(&logged.args[1..])
                            .ok_or_else(|| corrupt("bad position", self.last_offset()))?;
                        self.position = Some(position);
                        continue;
                    }

                    self.read += 1;

                    if let Some(copy) = &mut self.copy {
                        copy.write_all(&self.buffer[self.last..self.used])?;
                    }

                    return Ok(Some(logged));
                }
                Err(resp::ProtocolError(e)) => return self.cut_short_by_zeros(e),
                Ok(None) => {}
            }

            if !self.fill()? {
                return Ok(None);
            }
        }
    }

    /// `None`, as at the end, if what cannot be read is where writing stopped
    /// and nothing but zeros follows: a power cut may leave the length of a file
    /// and not what was written. Else refuses the log as `what`.
    fn cut_short_by_zeros(&mut self, what: &str) -> io::Result<Option<Logged>> {
        let rest = &self.buffer[self.used..];
        let written = rest
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |last| last + 1);
        let unfinished = written < rest.len()
            && match &rest[..written] {
                [] => true,
                begun @ [b'*', ..] => matches!(resp::parse(begun), Ok(None)),
                _ => false,
            };

        if unfinished && self.only_zeros_left()? {
            return Ok(None);
        }

        Err(corrupt(what, self.offset()))
    }

    /// Whether all that is not in `buffer` yet is zeros. Reads it up.
    fn only_zeros_left(&mut self) -> io::Result<bool> {
        let mut part = vec![0; CHUNK];

        loop {
            match self.file.read(&mut part) {
                Ok(0) => return Ok(true),
                Ok(n) if part[..n].iter().all(|&b| b == 0) => {}
                Ok(_) => return Ok(false),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }

    /// Compares the log so far with the checksum just read.
    fn check(&mut self, told: &[u8]) -> io::Result<()> {
        if !self.sum_up_to(self.last).is(told) {
            // What comes next is right if it goes on from what was written.
            if self.lenient && self.sum.go_on_from(told) {
                self.sum_up_to(self.used).was_sealed();
                return Ok(());
            }

            return Err(corrupt(
                "what follows it up to the next checksum was changed",
                self.checked,
            ));
        }

        self.sum_up_to(self.used).was_sealed();
        self.checked = self.offset();
        Ok(())
    }

    /// Whether whole commands come after one that seems to be cut short. A crash
    /// leaves nothing after it, so then its length is wrong. To be asked at the
    /// end of the log.
    pub(super) fn goes_on(&self) -> bool {
        let rest = &self.buffer[self.used..];

        memchr::memmem::find_iter(rest, b"\r\n*").any(|at| {
            let Ok(Some((args, _))) = resp::parse(&rest[at + 2..]) else {
                return false;
            };
            let Ok(logged) = Logged::parse(args) else {
                return false;
            };
            let Some(spec) = table::lookup(&logged.args[0]) else {
                return logged.args[0] == checksum::NAME || logged.args[0] == POSITION;
            };
            // Those in a payload of `RESTORE`, which may be what is cut short,
            // name an empty key.
            let mut keys = spec.keys(&logged.args).peekable();
            spec.accepts(logged.args.len())
                && keys.peek().is_some()
                && keys.all(|key| !key.is_empty())
        })
    }

    /// Whether a checksum comes after the last one that was passed. What is
    /// between them has then not been found to be as written, and if something
    /// there cannot be read, neither can it be. Reads the log up.
    fn has_unpassed_checksum(&mut self) -> io::Result<bool> {
        /// How the command of one begins.
        const BEGINS: &[u8] = b"*2\r\n$8\r\nCHECKSUM\r\n";
        let from = self.checked.saturating_sub(self.start) as usize;
        let mut part = self.buffer[from.min(self.buffer.len())..].to_vec();

        loop {
            if memchr::memmem::find(&part, BEGINS).is_some() {
                return Ok(true);
            }

            // One may lie across two parts.
            part.drain(..part.len().saturating_sub(BEGINS.len() - 1));

            if (&mut self.file).take(CHUNK as u64).read_to_end(&mut part)? == 0 {
                return Ok(false);
            }
        }
    }

    /// Reads more, unless nothing is left.
    pub(super) fn fill(&mut self) -> io::Result<bool> {
        self.sum_up_to(self.used);
        self.buffer.drain(..self.used);
        self.summed = 0;
        self.last = 0;
        self.start += self.used as u64;
        self.used = 0;

        // What one large command needs is given back.
        if self.buffer.len() < CHUNK {
            self.buffer.shrink_to(2 * CHUNK);
        }

        // Twice what there is: it is parsed anew each time.
        let more = self.buffer.len().max(CHUNK) as u64;
        let mut part = (&mut self.file).take(more);
        Ok(part.read_to_end(&mut self.buffer)? > 0)
    }
}

/// Applies all of `log` to `dbs`, as `replay_from` does.
#[cfg(test)]
fn replay(dbs: &mut Databases, log: impl Read) -> io::Result<(u64, Checksum)> {
    replay_from(dbs, &mut Commands::new(log))
}

/// Applies what `commands` reads to `dbs`, returning the length of its whole
/// commands and transactions, and the checksum of that much.
pub(super) fn replay_from<R: Read>(
    dbs: &mut Databases,
    commands: &mut Commands<R>,
) -> io::Result<(u64, Checksum)> {
    let mut open: Option<Open> = None;

    replay_with(dbs, commands, &mut open).map_err(|mut e| {
        let Some(damage) = e.get_mut().and_then(|e| e.downcast_mut::<Damage>()) else {
            return e;
        };

        // Without its end, a transaction goes as a whole.
        if let Some(transaction) = open {
            damage.cut = transaction.start;
        }

        match commands.has_unpassed_checksum() {
            Ok(true) => damage.cut = damage.cut.min(commands.checked),
            Ok(false) => {}
            Err(e) => return e,
        }

        e
    })
}

fn replay_with<R: Read>(
    dbs: &mut Databases,
    commands: &mut Commands<R>,
    open: &mut Option<Open>,
) -> io::Result<(u64, Checksum)> {
    loop {
        let next = commands.next()?;

        // At the end, or cut short by a crash mid-write.
        let Some(logged) = next else {
            let offset = commands.offset();

            if commands.goes_on() {
                return Err(corrupt(
                    "a command is cut short, yet others follow it",
                    offset,
                ));
            }

            // An unfinished transaction is dropped as a whole.
            return Ok(match open.take() {
                Some(transaction) => (transaction.start, transaction.sum),
                None => (offset, commands.sum_up_to(commands.used).clone()),
            });
        };
        let offset = commands.last_offset();

        match table::lookup(&logged.args[0]).map(|spec| spec.command) {
            Some(Command::Transaction(TransactionCmd::Multi)) => {
                if open.is_some() {
                    return Err(corrupt("nested MULTI", offset));
                }

                *open = Some(Open {
                    start: offset,
                    sum: commands.sum_up_to(commands.last).clone(),
                    commands: Vec::new(),
                });
            }
            Some(Command::Transaction(TransactionCmd::Exec)) => {
                let Some(transaction) = open else {
                    return Err(corrupt("EXEC without MULTI", offset));
                };

                for (offset, command) in &transaction.commands {
                    apply(dbs, command, *offset)?;
                }

                *open = None;
            }
            // Perhaps what was its end, and all after it would go with it.
            None if open.is_some() => {
                return Err(corrupt("unknown command in a transaction", offset));
            }
            _ => match open {
                Some(transaction) => transaction.commands.push((offset, logged)),
                None => apply(dbs, &logged, offset)?,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DbIndex;

    /// A file that gives a few bytes at a time.
    struct Slow<'a>(&'a [u8], usize);

    impl Read for Slow<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let n = buffer.len().min(self.1);
            self.0.read(&mut buffer[..n])
        }
    }

    fn encoded(commands: &[&[&[u8]]]) -> Vec<u8> {
        let mut log = Vec::new();

        for command in commands {
            let args: Vec<_> = command.iter().map(|arg| arg.to_vec()).collect();
            resp::encode_command(&args, &mut log);
        }

        log
    }

    #[test]
    fn a_log_larger_than_what_is_read_at_once() {
        // Around the size of a part, and several times that.
        let values: Vec<Vec<u8>> = [0, 1, CHUNK - 40, CHUNK, 5 * CHUNK, 3]
            .map(|size| vec![b'v'; size])
            .into();
        let mut log = Vec::new();

        for value in &values {
            log.extend(encoded(&[&[b"RPUSH", b"l", value]]));
        }

        for piece in [4099, CHUNK, usize::MAX] {
            let mut dbs = Databases::default();
            assert_eq!(
                replay(&mut dbs, Slow(&log, piece)).unwrap().0,
                log.len() as u64
            );
            let mut commands = Commands::new(Slow(&log, piece));

            for value in &values {
                assert!(&commands.next().unwrap().unwrap().args[2] == value);
            }

            assert!(commands.next().unwrap().is_none());
            assert!(commands.buffer.capacity() <= 2 * CHUNK);
        }
    }

    #[test]
    fn a_log_cut_anywhere_ends_at_the_last_whole_command() {
        let parts = [
            encoded(&[&[b"INCR", b"n"]]),
            encoded(&[&[b"INDB", b"3", b"INCR", b"n"]]),
            encoded(&[&[b"MULTI"], &[b"INCR", b"n"], &[b"INCR", b"n"], &[b"EXEC"]]),
            encoded(&[&[b"INCR", b"n"]]),
        ];
        let log = parts.concat();
        let ends: Vec<usize> = (0..=parts.len())
            .map(|n| parts[..n].concat().len())
            .collect();

        for cut in 0..=log.len() {
            let mut dbs = Databases::default();
            let whole = ends.iter().rposition(|&end| end <= cut).unwrap();
            let (good, _) = replay(&mut dbs, Slow(&log[..cut], 7)).unwrap();
            assert_eq!(good, ends[whole] as u64);
            assert_eq!(dbs[DbIndex::FIRST].dict.len(), usize::from(whole > 0));
        }
    }

    #[test]
    fn a_wrong_length_does_not_take_what_follows_with_it() {
        let set: &[&[u8]] = &[b"SET", b"key", b"value"];
        let whole = encoded(&[set]).len();
        let mut log = encoded(&[set; 5]);
        // The length of the value of the second one.
        let at = whole * 2 - 10;
        assert_eq!(log[at], b'5');
        log.splice(at..=at, *b"5000");
        let error = replay(&mut Databases::default(), &log[..]).unwrap_err();
        let told = format!("corrupt AOF at byte {whole}: a command is cut short");
        assert!(error.to_string().starts_with(&told), "{error}");

        // The same for what was the end of a transaction.
        let lost = encoded(&[&[b"MULTI"], set, &[b"EXFC"], set]);
        let error = replay(&mut Databases::default(), &lost[..]).unwrap_err();
        assert!(error.to_string().contains("unknown command"), "{error}");
    }

    #[test]
    fn a_payload_cut_short_is_not_taken_for_a_wrong_length() {
        let payload = encoded(&[
            &[b"HSET", b"", b"a", b"1"],
            &[b"HPEXPIREAT", b"", b"1900000000000", b"FIELDS", b"1", b"a"],
            &[b"HSET", b"", b"b", b"1"],
        ]);
        let set: &[&[u8]] = &[b"SET", b"key", b"value"];
        let whole = encoded(&[set]).len();
        let log = encoded(&[set, &[b"RESTORE", b"h", b"0", &payload]]);

        for cut in whole..log.len() {
            let (good, _) = replay(&mut Databases::default(), &log[..cut]).unwrap();
            assert_eq!(good, whole as u64, "cut at {cut}");
        }
    }

    #[test]
    fn what_no_checksum_has_passed_is_cut_with_the_damage() {
        let set: &[&[u8]] = &[b"SET", b"key", b"value"];
        let (mut sum, mut log) = (Checksum::default(), encoded(&[set]));
        sum.add(&log);
        sum.seal(&mut log);
        let checked = log.len() as u64;
        let mut rest = encoded(&[set, &[b"PING"], set]);
        sum.add(&rest);
        sum.seal(&mut rest);
        log.extend(rest);

        // The value takes the start of the next command with it, and still ends
        // where a line does: only what comes after cannot be read.
        let first = checked as usize;
        let at = first + encoded(&[set]).len() - 10;
        assert_eq!(log[at], b'5');
        let lost = encoded(&[set]).len();
        let mut swallows = log.clone();
        let taken = log[first + lost..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .unwrap();
        swallows.splice(at..=at, (5 + 2 + taken).to_string().into_bytes());

        let mut dbs = Databases::default();
        let error = replay(&mut dbs, &swallows[..]).unwrap_err();
        let damage = error.get_ref().unwrap().downcast_ref::<Damage>().unwrap();
        assert!(damage.at > checked, "{error}");
        assert_eq!(damage.cut, checked, "{error}");
    }

    #[test]
    fn corruption_is_told_by_its_place_in_the_log() {
        let mut log = encoded(&[&[b"SET", b"k", &vec![b'v'; 2 * CHUNK]]]);
        let place = log.len();
        log.extend(b"nonsense");
        let error = replay(&mut Databases::default(), Slow(&log, 5000)).unwrap_err();
        let wanted = format!("corrupt AOF at byte {place}: expected a command");
        assert_eq!(error.to_string(), wanted);
    }
}
