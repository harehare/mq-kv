//! A byte string that is kept where it is used if it is short, and apart from it
//! if it is long.

use std::ops::Deref;

use crate::entry::Entry;

/// A string of a key. All integers fit without an allocation: the longest,
/// `i64::MIN`, has 20 characters.
pub type Str = Text<22>;
/// A value in a large hash. Smaller, as many are kept.
pub type Field = Text<14>;

const _: () = assert!(size_of::<Str>() == 24 && size_of::<Field>() == 16);

/// Bytes, of which up to `N` need no allocation.
#[derive(Clone)]
pub struct Text<const N: usize>(Form<N>);

#[derive(Clone)]
enum Form<const N: usize> {
    /// Up to `N` bytes.
    Short { len: u8, bytes: [u8; N] },
    /// More, in an allocation of just that size: an entry with only a name.
    Long(Entry<()>),
    /// More, after a change. Has room to grow, as another change is likely.
    #[expect(
        clippy::box_collection,
        reason = "a `Vec` would add 16 bytes to every form"
    )]
    Growing(Box<Vec<u8>>),
}

impl<const N: usize> Text<N> {
    fn short(text: &[u8]) -> Option<Self> {
        let len = u8::try_from(text.len()).ok()?;
        let mut bytes = [0; N];
        bytes.get_mut(..text.len())?.copy_from_slice(text);
        Some(Self(Form::Short { len, bytes }))
    }

    /// Bytes it holds on the heap.
    pub fn heap_size(&self) -> usize {
        match &self.0 {
            Form::Short { .. } => 0,
            Form::Long(entry) => Entry::<()>::size_for(entry.name().len()),
            Form::Growing(bytes) => size_of::<Vec<u8>>() + bytes.capacity(),
        }
    }

    /// Changes the bytes. Costs a copy the first time and for short ones.
    pub fn edit(&mut self, change: impl FnOnce(&mut Vec<u8>)) {
        if let Form::Growing(bytes) = &mut self.0 {
            return change(bytes);
        }

        let mut bytes = self.to_vec();
        change(&mut bytes);
        *self = Self::short(&bytes).unwrap_or_else(|| Self(Form::Growing(Box::new(bytes))));
    }
}

impl<const N: usize> From<&[u8]> for Text<N> {
    fn from(text: &[u8]) -> Self {
        Self::short(text).unwrap_or_else(|| Self(Form::Long(Entry::new(text, ()))))
    }
}

impl<const N: usize> Default for Text<N> {
    fn default() -> Self {
        Self::from(&[][..])
    }
}

impl<const N: usize> Deref for Text<N> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match &self.0 {
            Form::Short { len, bytes } => &bytes[..usize::from(*len)],
            Form::Long(entry) => entry.name(),
            Form::Growing(bytes) => bytes,
        }
    }
}
