//! What servers of a cluster tell each other: the records of the sender and of
//! those it knows, and after them what only the sender can say. Written and read
//! here alone.

use std::collections::BTreeMap;
use std::fmt;

use crate::cluster::{Member, Move, NodeId};
use crate::db::Bytes;
use crate::position::Offset;
use crate::slot::Slot;

/// What a sender adds to the records.
#[derive(Debug, PartialEq)]
pub(super) enum Note {
    /// How far its data goes.
    Offset(Offset),
    /// Those it has waited for too long.
    Failing(Vec<NodeId>),
    /// The slots it has on their way.
    Moving(BTreeMap<Slot, Move>),
}

impl Note {
    fn parse(text: &str) -> Option<Self> {
        let mut words = text.split_whitespace();

        match words.next()? {
            "offset" => words.next()?.parse().ok().map(Self::Offset),
            // Words that mean nothing are passed over, one by one.
            "failing" => Some(Self::Failing(
                words.filter_map(|id| id.parse().ok()).collect(),
            )),
            "moving" => Some(Self::Moving(words.filter_map(Move::parse).collect())),
            _ => None,
        }
    }
}

impl fmt::Display for Note {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Offset(offset) => write!(f, "offset {offset}"),
            Self::Failing(ids) => {
                f.write_str("failing")?;
                ids.iter().try_for_each(|id| write!(f, " {id}"))
            }
            Self::Moving(moves) => {
                f.write_str("moving")?;
                moves
                    .iter()
                    .try_for_each(|(&slot, way)| write!(f, " {}", way.text(slot)))
            }
        }
    }
}

/// One telling, read in full.
pub(super) struct Gossip {
    /// Who tells, by its own record.
    pub sender: Member,
    pub passed_on: Vec<Member>,
    pub notes: Vec<Note>,
}

impl Gossip {
    /// `None` unless the sender's record comes first. What else cannot be read
    /// is passed over, as a later version may say more.
    pub fn parse(records: &[Bytes]) -> Option<Self> {
        let mut texts = records.iter().map(|r| std::str::from_utf8(r).ok());
        let sender = Member::parse(texts.next()??)?;
        let (mut passed_on, mut notes) = (Vec::new(), Vec::new());

        for text in texts.flatten() {
            match Member::parse(text) {
                Some(member) => passed_on.push(member),
                None => notes.extend(Note::parse(text)),
            }
        }

        Some(Self {
            sender,
            passed_on,
            notes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notes_read_back() {
        let id = NodeId::random();
        let moving = [(Slot::wrapping(7), Move::To(id))];

        for note in [
            Note::Offset(Offset::new(42)),
            Note::Failing(vec![]),
            Note::Failing(vec![id, NodeId::random()]),
            Note::Moving(BTreeMap::from(moving)),
            Note::Moving(BTreeMap::new()),
        ] {
            assert_eq!(Note::parse(&note.to_string()), Some(note));
        }
    }
}
