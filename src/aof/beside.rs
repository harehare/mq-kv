//! How far the data goes, and the vote given: kept in the log and in files
//! beside it.

use std::io::{self, Seek, Write};

use super::disk::{options, sibling, sync_dir};
use super::{Aof, Fsync};
use crate::db::Bytes;
use crate::position::{HistoryId, Offset, Term};

/// Stands before how far the data went once what is before it was written, like
/// the name of a command.
pub(super) const POSITION: &[u8] = b"POSITION";

/// How far the data goes.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Position {
    /// The term it was written in.
    pub term: Term,
    /// The offset within the primary's stream.
    pub offset: Offset,
    /// Which stream that is. 0 if this is not exact: the data may have more.
    pub history: HistoryId,
    /// The size of the file that holds just this much.
    pub size: u64,
}

impl Position {
    /// As it stands in the log itself, where its own place says how much holds it.
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        let numbers = [self.term.get(), self.offset.get(), self.history.get()];
        let mut args = vec![POSITION.to_vec()];
        args.extend(numbers.map(|n| n.to_string().into_bytes()));
        crate::resp::encode_command(&args, out);
    }

    pub(super) fn parse(args: &[Bytes]) -> Option<Self> {
        let [term, offset, history] = args else {
            return None;
        };
        let text = |arg: &Bytes| std::str::from_utf8(arg).ok()?.parse().ok();
        Some(Self {
            term: Term::new(text(term)?),
            offset: Offset::new(text(offset)?),
            history: HistoryId::new(text(history)?),
            size: 0,
        })
    }
}

impl Aof {
    /// What `save_position` last wrote.
    pub fn saved_position(&self) -> Option<Position> {
        let text = std::fs::read_to_string(sibling(&self.path, ".position")).ok()?;
        let mut numbers = text.split_whitespace().map(|n| n.parse().ok());
        let term = Term::new(numbers.next()??);
        let offset = Offset::new(numbers.next()??);
        let mut more = || numbers.next().flatten().unwrap_or(0);
        Some(Position {
            term,
            offset,
            history: HistoryId::new(more()),
            size: more(),
        })
    }

    /// The position that the log itself ends with, as far as it has any.
    pub fn logged_position(&self) -> Option<Position> {
        self.marked
    }

    /// Puts `position` after the commands about to be written, so that under
    /// `always` the one sync makes both last. Without replicas nothing is counted,
    /// which is said once if something was before.
    pub fn mark(&mut self, position: Position) {
        // What is pending may be tried for long: it is not to grow with each try.
        if self.stalled.is_some() {
            return;
        }

        let counted = |p: Position| p.offset != Offset::default();
        let due = if counted(position) {
            self.policy == Fsync::Always
        } else {
            self.marked.is_some_and(counted)
        };

        if due && !self.pending.is_empty() {
            position.encode(&mut self.pending);
            self.marked = Some(position);
        }
    }

    /// Keeps how far the data goes beside the log too. To be called
    /// once the commands up to it are written, so that it never says more than
    /// the file holds. Under `always` the log says it for what has commands, so
    /// this is synced only for a term or a history that began without any.
    /// Otherwise a power cut may leave it ahead of the file.
    pub fn save_position(&mut self, position: Position) -> io::Result<()> {
        // Nothing is to be said beside a file that is not there yet.
        if self.is_starting() {
            return Ok(());
        }

        let file = match &mut self.position_file {
            Some(file) => file,
            none => none.insert(options().open(sibling(&self.path, ".position"))?),
        };
        file.seek(io::SeekFrom::Start(0))?;
        // Of one length, so that it is written over whole.
        let Position {
            term,
            offset,
            history,
            size,
        } = position;
        let line = format!("{term:020} {offset:020} {history:020} {size:020}\n");
        file.write_all(line.as_bytes())?;

        let began = Some((term, history));
        let marked = self.marked.map(|m| (m.term, m.history));

        if self.policy == Fsync::Always && marked != began && self.filed != began {
            file.sync_data()?;
            self.filed = began;
        }

        Ok(())
    }

    /// What `save_vote` last wrote.
    pub fn saved_vote(&self) -> Option<(Term, Option<String>)> {
        let text = std::fs::read_to_string(sibling(&self.path, ".vote")).ok()?;
        let (term, voted) = text.trim_end_matches('\n').split_once(' ')?;
        let voted = (!voted.is_empty()).then(|| voted.to_string());
        Some((term.parse().ok()?, voted))
    }

    /// Keeps the newest term heard of and the vote in it, synced whatever the
    /// policy, as they are rarely written.
    pub fn save_vote(&mut self, term: Term, voted: Option<&str>) -> io::Result<()> {
        let temp = sibling(&self.path, ".vote.new");
        let mut file = options().truncate(true).open(&temp)?;
        file.write_all(format!("{term} {}\n", voted.unwrap_or_default()).as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temp, sibling(&self.path, ".vote"))?;
        sync_dir(&self.path)
    }
}
