//! The end of the replication stream, kept so that a replica that was away for a
//! moment is sent what it missed rather than everything.
//!
//! Every server keeps it, replicas too, as one of them may be the next primary.
//! Each primary writes a history of its own, under an id drawn at random: terms
//! chosen by hand may repeat, and so could an offset, but not the id.

use crate::position::{HistoryId, Offset, Term};
use std::collections::VecDeque;

use crate::db::Bytes;
use crate::resp;

/// Tells a replica that it goes on from where it was.
pub(super) const CONTINUE: &[u8] = b"*1\r\n$8\r\nCONTINUE\r\n";
/// Histories remembered, however short.
const MAX_SEGMENTS: usize = 64;

/// What one primary wrote, as far as it is kept.
struct Segment {
    id: HistoryId,
    term: Term,
    /// The offset of the first byte kept.
    start: Offset,
    len: u64,
}

pub(super) struct Backlog {
    bytes: VecDeque<u8>,
    /// Oldest first, never empty. Their bytes follow each other in `bytes`.
    segments: VecDeque<Segment>,
    pub limit: usize,
    /// How much of the end changes no data, such as pings.
    quiet: u64,
}

/// An id for a new history. Never 0, which stands for none.
pub(super) fn new_id() -> HistoryId {
    HistoryId::new(std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), 0) | 1)
}

/// Says where in which history the stream is from here on. `TERM` comes last, as
/// the replica takes them on together then.
pub(super) fn mark(out: &mut Vec<u8>, id: HistoryId, term: Term, offset: Offset) {
    let marks = [
        ("OFFSET", offset.get()),
        ("HISTORY", id.get()),
        ("TERM", term.get()),
    ];

    for (what, value) in marks {
        let value = value.to_string().into_bytes();
        resp::encode_command(&[b"REPLCONF".to_vec(), what.into(), value], out);
    }
}

/// Whether a command of the stream leaves the data as it is.
pub(super) fn is_quiet(command: &[Bytes]) -> bool {
    matches!(command[0].as_slice(), b"PING" | b"REPLCONF")
}

impl Backlog {
    pub fn new(id: HistoryId, term: Term, offset: Offset, limit: usize) -> Self {
        let mut new = Self {
            bytes: VecDeque::new(),
            segments: VecDeque::new(),
            limit,
            quiet: 0,
        };
        new.begin(id, term, offset);
        new
    }

    /// Goes on with another history, on top of the data so far.
    pub fn begin(&mut self, id: HistoryId, term: Term, offset: Offset) {
        self.quiet = 0;
        self.segments.push_back(Segment {
            id,
            term,
            start: offset,
            len: 0,
        });

        if self.segments.len() > MAX_SEGMENTS
            && let Some(oldest) = self.segments.pop_front()
        {
            self.bytes.drain(..oldest.len as usize);
        }
    }

    fn last(&self) -> &Segment {
        &self.segments[self.segments.len() - 1]
    }

    pub fn id(&self) -> HistoryId {
        self.last().id
    }

    /// The offset the stream has reached.
    pub fn end(&self) -> Offset {
        self.last().start + self.last().len
    }

    /// How many bytes of the stream it holds.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn size(&self) -> usize {
        self.bytes.capacity()
    }

    /// Adds whole commands, of which none changes data if `quiet`.
    pub fn append(&mut self, commands: &[u8], quiet: bool) {
        let added = commands.len() as u64;
        self.quiet = if quiet { self.quiet + added } else { 0 };
        let last = self.segments.len() - 1;
        self.segments[last].len += added;
        let excess = (self.bytes.len() + commands.len()).saturating_sub(self.limit);
        self.cut(excess as u64);

        // What is too old goes before the new comes in, so that there is never
        // more than the limit to hold.
        let old = excess.min(self.bytes.len());
        self.bytes.drain(..old);
        let commands = &commands[excess - old..];
        self.make_room(commands.len());
        self.bytes.extend(commands);
    }

    /// Takes `excess` bytes off the start of the segments.
    fn cut(&mut self, mut excess: u64) {
        while excess > 0 {
            // An emptied one still serves a replica that was at its very end, until
            // the next is cut too.
            if self.segments[0].len == 0 {
                self.segments.pop_front();
                continue;
            }

            let oldest = &mut self.segments[0];
            let cut = excess.min(oldest.len);
            oldest.start += cut;
            oldest.len -= cut;
            excess -= cut;
        }
    }

    /// Grows by doubling, as a `VecDeque` does, but not past the limit.
    fn make_room(&mut self, more: usize) {
        let needed = self.bytes.len() + more;

        if needed > self.bytes.capacity() {
            let doubled = needed.max(2 * self.bytes.capacity()).min(self.limit);
            self.bytes.reserve_exact(doubled - self.bytes.len());
        } else if self.bytes.capacity() / 2 > self.limit {
            // The limit has been lowered.
            self.bytes.shrink_to(self.limit);
        }
    }

    /// Drops pings at the end. A primary cut off from the others goes on pinging,
    /// and would otherwise seem to have something they lack. Returns the new end.
    pub fn rewind(&mut self) -> Offset {
        let last = self.segments.len() - 1;
        let cut = self.quiet.min(self.segments[last].len);
        self.segments[last].len -= cut;
        self.bytes.truncate(self.bytes.len() - cut as usize);
        self.quiet = 0;
        self.end()
    }

    /// What follows `offset` of the history `id`, and how much of that counts as
    /// stream. `None` if it is not kept, or if there is no such place: a primary
    /// that was replaced may have written more than its successor ever got.
    pub fn since(&self, id: HistoryId, offset: Offset) -> Option<(Vec<u8>, u64)> {
        let mut at = 0;
        let mut segments = self.segments.iter();
        let found = segments.find(|s| {
            let found = s.id == id;
            at += if found { 0 } else { s.len };
            found
        })?;
        let skip = offset.since(found.start).filter(|&n| n <= found.len)?;
        let mut out = CONTINUE.to_vec();
        self.copy(at + skip, found.len - skip, &mut out);
        let mut counted = found.len - skip;
        at += found.len;

        for segment in segments {
            mark(&mut out, segment.id, segment.term, segment.start);
            self.copy(at, segment.len, &mut out);
            counted += segment.len;
            at += segment.len;
        }

        Some((out, counted))
    }

    fn copy(&self, from: u64, len: u64, out: &mut Vec<u8>) {
        let (from, to) = (from as usize, (from + len) as usize);
        let (a, b) = self.bytes.as_slices();
        out.extend_from_slice(&a[from.min(a.len())..to.min(a.len())]);
        out.extend_from_slice(&b[from.saturating_sub(a.len())..to.saturating_sub(a.len())]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u64) -> HistoryId {
        HistoryId::new(n)
    }

    fn term(n: u64) -> Term {
        Term::new(n)
    }

    fn at(n: u64) -> Offset {
        Offset::new(n)
    }

    fn backlog(history: u64, of: u64, offset: u64, limit: usize) -> Backlog {
        Backlog::new(id(history), term(of), at(offset), limit)
    }

    fn text(found: Option<(Vec<u8>, u64)>) -> Option<(String, u64)> {
        found.map(|(out, counted)| {
            let out = out.strip_prefix(CONTINUE).unwrap().to_vec();
            (String::from_utf8(out).unwrap(), counted)
        })
    }

    #[test]
    fn takes_no_more_memory_than_its_limit() {
        let mut log = backlog(1, 1, 0, 1000);

        for len in [300, 300, 300, 700, 5, 999, 2500, 1, 640] {
            log.append(&vec![b'x'; len], false);
            assert!(log.size() <= 1000, "{}", log.size());
        }

        assert_eq!(log.len(), 1000);
        assert_eq!(log.end(), at(5745));
    }

    #[test]
    fn gives_what_follows_only_within_a_known_history() {
        let mut log = backlog(1, 1, 100, 1000);
        log.append(b"abcdef", false);
        assert_eq!(text(log.since(id(1), at(104))), Some(("ef".into(), 2)));
        assert_eq!(text(log.since(id(1), at(106))), Some((String::new(), 0)));
        // Ahead, before the start, or of another primary.
        assert_eq!(log.since(id(1), at(107)), None);
        assert_eq!(log.since(id(1), at(99)), None);
        assert_eq!(log.since(id(2), at(104)), None);
    }

    #[test]
    fn goes_on_into_the_next_history() {
        let mut log = backlog(1, 1, 100, 1000);
        log.append(b"abc", false);
        log.begin(id(2), term(5), at(900));
        log.append(b"xyz", false);
        let mut wanted = b"c".to_vec();
        mark(&mut wanted, id(2), term(5), at(900));
        wanted.extend(b"xyz");
        let wanted = String::from_utf8(wanted).unwrap();
        assert_eq!(text(log.since(id(1), at(102))), Some((wanted, 4)));
        assert_eq!(text(log.since(id(2), at(902))), Some(("z".into(), 1)));
        // More than the next primary had of the first history.
        assert_eq!(log.since(id(1), at(104)), None);
    }

    #[test]
    fn forgets_the_oldest_beyond_the_limit() {
        let mut log = backlog(1, 1, 0, 4);
        log.append(b"abcd", false);
        log.begin(id(2), term(2), at(50));
        log.append(b"wxyz", false);
        assert_eq!(log.since(id(1), at(3)), None);
        assert!(log.since(id(1), at(4)).is_some());
        log.append(b"!", false);
        assert_eq!(log.since(id(1), at(4)), None);
        assert_eq!(text(log.since(id(2), at(51))), Some(("xyz!".into(), 4)));
    }

    #[test]
    fn takes_back_pings_but_no_data() {
        let mut log = backlog(1, 1, 0, 100);
        log.append(b"data", false);
        log.append(b"ping", true);
        log.append(b"ping", true);
        assert_eq!(log.rewind(), at(4));
        assert_eq!(log.rewind(), at(4));
        assert_eq!(text(log.since(id(1), at(0))), Some(("data".into(), 4)));
    }
}
