//! A set of integers as a sorted array, only as wide as its widest member.

use crate::memory;
use std::cmp::Ordering;

/// The most bytes an `i64` is spelled in.
const LONGEST: usize = 20;

/// An integer as text, kept where it is made.
#[derive(Clone, Copy)]
pub struct Digits {
    bytes: [u8; LONGEST],
    start: u8,
}

impl Digits {
    /// Spells `number`.
    pub fn of(number: i64) -> Self {
        let mut bytes = [0; LONGEST];
        let mut start = LONGEST;
        let mut rest = number.unsigned_abs();

        loop {
            start -= 1;
            bytes[start] = b'0' + (rest % 10) as u8;
            rest /= 10;

            if rest == 0 {
                break;
            }
        }

        if number < 0 {
            start -= 1;
            bytes[start] = b'-';
        }

        Self {
            bytes,
            start: start as u8,
        }
    }

    /// The spelling.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[usize::from(self.start)..]
    }
}

/// The integer `text` spells, if it is spelled the one way it is written back:
/// no `+`, leading zero or `-0`. This is what counts as an integer everywhere.
pub fn integer(text: &[u8]) -> Option<i64> {
    let canonical = matches!(text, [b'0'] | [b'1'..=b'9', ..] | [b'-', b'1'..=b'9', ..]);
    crate::resp::number(text).filter(|_| canonical)
}

/// How many bytes each member takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Width {
    /// Holds an `i16`.
    Two = 2,
    /// Holds an `i32`.
    Four = 4,
    /// Holds an `i64`.
    Eight = 8,
}

impl Width {
    /// The narrowest that holds `number`.
    fn of(number: i64) -> Self {
        if i16::try_from(number).is_ok() {
            Self::Two
        } else if i32::try_from(number).is_ok() {
            Self::Four
        } else {
            Self::Eight
        }
    }

    fn bytes(self) -> usize {
        self as usize
    }
}

/// A member as it is stored: the low bytes, lowest first, with the sign kept.
fn read(member: &[u8]) -> i64 {
    let negative = member.last().is_some_and(|&b| b >= 0x80);
    let mut all = [if negative { 0xff } else { 0 }; 8];
    all[..member.len()].copy_from_slice(member);
    i64::from_le_bytes(all)
}

/// Sorted and without repeats. One allocation: the width, then the members. It
/// only ever gets wider.
#[derive(Clone, Default)]
pub struct IntSet(Box<[u8]>);

impl IntSet {
    /// Of `numbers`, which are in order and without repeats.
    pub fn sorted(numbers: &[i64]) -> Self {
        let ends = [numbers.first(), numbers.last()];
        let widths = ends.into_iter().flatten().map(|&n| Width::of(n));
        let Some(width) = widths.max() else {
            return Self::default();
        };
        let mut bytes = Vec::with_capacity(1 + numbers.len() * width.bytes());
        bytes.push(width as u8);
        numbers
            .iter()
            .for_each(|n| bytes.extend_from_slice(&n.to_le_bytes()[..width.bytes()]));
        Self(bytes.into_boxed_slice())
    }

    /// How wide each member is.
    pub fn width(&self) -> Width {
        match self.0.first() {
            Some(4) => Width::Four,
            Some(8) => Width::Eight,
            _ => Width::Two,
        }
    }

    /// Number of members.
    pub fn len(&self) -> usize {
        self.0.len().saturating_sub(1) / self.width().bytes()
    }

    /// Whether there are no members.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Where the member at `index` starts.
    fn offset(&self, index: usize) -> usize {
        1 + index * self.width().bytes()
    }

    /// The member at `index`, in order of size.
    pub fn get(&self, index: usize) -> Option<i64> {
        let at = self.offset(index);
        self.0.get(at..at + self.width().bytes()).map(read)
    }

    /// Every member, smallest first.
    pub fn iter(&self) -> impl Iterator<Item = i64> {
        let members = self.0.get(1..).unwrap_or_default();
        members.chunks_exact(self.width().bytes()).map(read)
    }

    /// Where `number` is, or else where it would go.
    fn search(&self, number: i64) -> Result<usize, usize> {
        let (mut low, mut high) = (0, self.len());

        while low < high {
            let middle = low + (high - low) / 2;

            match self.get(middle).map(|member| member.cmp(&number)) {
                Some(Ordering::Less) => low = middle + 1,
                Some(Ordering::Equal) => return Ok(middle),
                _ => high = middle,
            }
        }

        Err(low)
    }

    /// Whether `number` is a member.
    pub fn contains(&self, number: i64) -> bool {
        self.search(number).is_ok()
    }

    /// True if `number` is new.
    pub fn insert(&mut self, number: i64) -> bool {
        let Err(at) = self.search(number) else {
            return false;
        };
        let held = self.width();
        let width = held.max(Width::of(number));

        if self.0.is_empty() || width != held {
            let mut wider = Vec::with_capacity(1 + (self.len() + 1) * width.bytes());
            wider.push(width as u8);
            self.iter()
                .for_each(|m| wider.extend_from_slice(&m.to_le_bytes()[..width.bytes()]));
            self.0 = wider.into_boxed_slice();
        }

        let at = self.offset(at);
        let mut grown = std::mem::take(&mut self.0).into_vec();
        // Exactly, as a set is read far more often than it grows.
        grown.reserve_exact(width.bytes());
        grown.splice(
            at..at,
            number.to_le_bytes()[..width.bytes()].iter().copied(),
        );
        self.0 = grown.into_boxed_slice();
        true
    }

    /// False if there was no such member.
    pub fn remove(&mut self, number: i64) -> bool {
        let Ok(at) = self.search(number) else {
            return false;
        };
        let at = self.offset(at);
        let width = self.width().bytes();
        let mut shrunk = std::mem::take(&mut self.0).into_vec();
        shrunk.drain(at..at + width);
        self.0 = shrunk.into_boxed_slice();
        true
    }

    /// Bytes it holds on the heap.
    pub fn heap_size(&self) -> usize {
        memory::taken(self.0.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rstest::rstest;
    use std::collections::BTreeSet;

    #[rstest]
    #[case("")]
    #[case("-")]
    #[case("-0")]
    #[case("+1")]
    #[case("01")]
    #[case("1.0")]
    #[case(" 1")]
    #[case::too_large("9223372036854775808")]
    fn another_spelling_is_not_a_number(#[case] text: &str) {
        assert_eq!(integer(text.as_bytes()), None);
    }

    /// Numbers of every width, near its limits, and few enough to come again.
    fn number() -> impl Strategy<Value = i64> {
        let edge = prop::sample::select(vec![0, 1 << 15, 1 << 31, i64::MAX]);
        (edge, -50_i64..50, any::<bool>()).prop_map(|(edge, by, negative)| {
            let number = edge.saturating_add(by);
            if negative { !number } else { number }
        })
    }

    proptest! {
        #[test]
        fn a_number_is_read_as_it_is_written(n in prop_oneof![number(), any::<i64>()]) {
            let (text, digits) = (n.to_string(), Digits::of(n));
            prop_assert_eq!(digits.as_bytes(), text.as_bytes());
            prop_assert_eq!(integer(text.as_bytes()), Some(n));
        }

        #[test]
        fn behaves_as_a_sorted_set_of_numbers_through_every_width(
            changes in prop::collection::vec((number(), prop::bool::weighted(0.6)), 0..400),
        ) {
            let (mut set, mut model) = (IntSet::default(), BTreeSet::new());

            for (number, adds) in changes {
                if adds {
                    prop_assert_eq!(set.insert(number), model.insert(number));
                } else {
                    prop_assert_eq!(set.remove(number), model.remove(&number));
                }

                prop_assert_eq!(set.contains(number), adds);
                prop_assert_eq!(set.len(), model.len());
            }

            prop_assert!(set.iter().eq(model.iter().copied()));
            let all: Vec<i64> = model.iter().copied().collect();
            prop_assert!(IntSet::sorted(&all).iter().eq(set.iter()));
        }
    }

    #[test]
    fn it_grows_to_the_width_of_what_is_added() {
        let mut set = IntSet::default();
        set.insert(1);
        set.insert(i64::MAX);
        assert_eq!(set.width(), Width::Eight);
        assert!(set.iter().eq([1, i64::MAX]));
    }
}
