//! A name and its value in one allocation, reached by a pointer of 8 bytes. A
//! `Box<(Box<[u8]>, V)>` would take a second allocation and 16 bytes to find it.
//!
//! ```text
//! | value | length (1 or 5) | name ... | bytes of the value's own ... |
//! ```
//!
//! The length is of all that follows it: one byte under 255, else 255 and a
//! `u32`. So a name of a few more bytes fits the allocator's smaller sizes.
//!
//! What follows the name is nothing, but for a `Trailing` value.

use std::alloc::{self, Layout};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::slice;

/// The value of an entry, which may keep bytes after the name.
pub trait Trail {
    /// How many of the bytes after the value are its own, at the end.
    fn trailing(&self) -> usize {
        0
    }
}

impl Trail for () {}
impl Trail for i32 {}
impl Trail for u32 {}
impl Trail for u64 {}

/// A value that is only bytes, kept after the name: how many there are.
#[derive(Clone, Copy)]
pub struct Trailing(u32);

impl Trail for Trailing {
    fn trailing(&self) -> usize {
        self.0 as usize
    }
}

/// An owned name and value.
pub struct Entry<V> {
    at: NonNull<u8>,
    owns: PhantomData<V>,
}

/// Memory that an entry was moved out of, freed when dropped.
pub struct Husk {
    at: NonNull<u8>,
    layout: Layout,
}

impl Drop for Husk {
    fn drop(&mut self) {
        // SAFETY: only `relocate` makes one, from memory allocated with this
        // layout that nothing else frees or uses.
        unsafe { alloc::dealloc(self.at.as_ptr(), self.layout) };
    }
}

/// Points to an `Entry` without owning it or keeping it alive.
pub struct Ref<V>(NonNull<u8>, PhantomData<*const V>);

impl<V> Clone for Ref<V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V> Copy for Ref<V> {}

// SAFETY: an entry owns its value and name, as a `Box` would.
unsafe impl<V: Send> Send for Entry<V> {}
// SAFETY: as above; a shared entry only gives shared access.
unsafe impl<V: Sync> Sync for Entry<V> {}
// SAFETY: a `Ref` is only of use through `get`, whose caller answers for it.
unsafe impl<V: Send + Sync> Send for Ref<V> {}
// SAFETY: as above.
unsafe impl<V: Send + Sync> Sync for Ref<V> {}

/// The first byte of a length that takes the 4 bytes after it.
const LONG: u8 = u8::MAX;

/// Bytes it takes to keep the length `len`.
const fn width(len: usize) -> usize {
    if len < LONG as usize {
        1
    } else {
        1 + size_of::<u32>()
    }
}

/// Where what follows the length starts, if there are `len` bytes of it.
const fn name_at<V>(len: usize) -> usize {
    size_of::<V>() + width(len)
}

/// Panics at 4 GiB.
fn layout<V>(len: usize) -> Layout {
    assert!(u32::try_from(len).is_ok(), "a name under 4 GiB");
    let size = name_at::<V>(len).checked_add(len);
    size.and_then(|size| Layout::from_size_align(size, align_of::<V>()).ok())
        .expect("a name shorter than the address space")
}

/// Writes the length of what follows the value of the entry at `at`.
///
/// # Safety
///
/// `at` must be of an allocation with the layout for `len`.
unsafe fn write_len<V>(at: NonNull<u8>, len: usize) {
    // SAFETY: the caller says that there is room, and nothing here needs to be
    // aligned.
    unsafe {
        let field = at.add(size_of::<V>());

        if width(len) == 1 {
            field.write(len as u8);
        } else {
            field.write(LONG);
            field.add(1).cast::<u32>().write_unaligned(len as u32);
        }
    }
}

/// The length of what follows the value of the entry at `at`.
///
/// # Safety
///
/// `write_len` must have written it there.
unsafe fn read_len<V>(at: NonNull<u8>) -> usize {
    // SAFETY: the caller says so.
    unsafe {
        let field = at.add(size_of::<V>());

        match field.read() {
            LONG => field.add(1).cast::<u32>().read_unaligned() as usize,
            len => usize::from(len),
        }
    }
}

impl<V> Entry<V> {
    /// Bytes the allocation of one with this many bytes after the value takes.
    pub fn size_for(name_len: usize) -> usize {
        layout::<V>(name_len).size()
    }

    /// Where it starts, for a prefetch.
    pub fn address(&self) -> *const u8 {
        self.at.as_ptr()
    }

    /// Copies `name`, and `rest` after it, into a new allocation. Panics at
    /// 4 GiB.
    fn allocate(name: &[u8], rest: &[u8], value: V) -> Self {
        let len = name.len() + rest.len();
        let layout = layout::<V>(len);

        // SAFETY: the layout holds at least the length, so it is not empty. The
        // parts are within it and apart from each other, and the value, at the
        // start, is aligned. `rest` follows `name`.
        unsafe {
            let Some(at) = NonNull::new(alloc::alloc(layout)) else {
                alloc::handle_alloc_error(layout);
            };
            at.cast::<V>().write(value);
            write_len::<V>(at, len);
            let bytes = at.add(name_at::<V>(len));
            bytes.copy_from_nonoverlapping(NonNull::from(name).cast(), name.len());
            bytes
                .add(name.len())
                .copy_from_nonoverlapping(NonNull::from(rest).cast(), rest.len());

            Self {
                at,
                owns: PhantomData,
            }
        }
    }

    /// Where it keeps the length of what follows the value.
    fn len(&self) -> usize {
        // SAFETY: `allocate` or `set_bytes` wrote it.
        unsafe { read_len::<V>(self.at) }
    }

    /// All that follows the value.
    fn bytes_after(&self) -> &[u8] {
        let len = self.len();
        // SAFETY: that many bytes were written there, and `self` is borrowed.
        unsafe { slice::from_raw_parts(self.at.add(name_at::<V>(len)).as_ptr(), len) }
    }

    /// The value.
    pub fn value(&self) -> &V {
        // SAFETY: `allocate` wrote a value there, and `self` is borrowed.
        unsafe { self.at.cast::<V>().as_ref() }
    }

    /// The value, to change it.
    pub fn value_mut(&mut self) -> &mut V {
        // SAFETY: `new` wrote a value there, and `self` is borrowed alone.
        unsafe { self.at.cast::<V>().as_mut() }
    }

    /// Moves it to a new allocation, returning the old one. No `Ref` to it may
    /// be used any more.
    pub fn relocate(&mut self) -> Husk {
        let layout = layout::<V>(self.len());

        // SAFETY: `allocate` made the old one with this layout, so both are as
        // large. All of it is copied, and the old one is freed without dropping
        // the value, which has moved.
        unsafe {
            let Some(at) = NonNull::new(alloc::alloc(layout)) else {
                alloc::handle_alloc_error(layout);
            };
            at.copy_from_nonoverlapping(self.at, layout.size());
            let old = std::mem::replace(&mut self.at, at);
            Husk { at: old, layout }
        }
    }

    /// Frees the entry but for its value.
    pub fn into_value(self) -> V {
        let entry = std::mem::ManuallyDrop::new(self);

        // SAFETY: `drop` will not run, so the value is read out once and the
        // memory freed once.
        unsafe {
            let value = entry.at.cast::<V>().read();
            entry.free();
            value
        }
    }

    /// # Safety
    ///
    /// To be called once, with nothing using the entry afterwards.
    unsafe fn free(&self) {
        // Not the name, which takes the value to tell, and that may be gone.
        let layout = layout::<V>(self.len());
        // SAFETY: `allocate` made it with this layout.
        unsafe { alloc::dealloc(self.at.as_ptr(), layout) };
    }
}

impl<V> Drop for Entry<V> {
    fn drop(&mut self) {
        // SAFETY: the value is initialized, and nothing can use it any more.
        unsafe {
            self.at.cast::<V>().drop_in_place();
            self.free();
        }
    }
}

impl<V: Clone> Clone for Entry<V> {
    fn clone(&self) -> Self {
        Self::allocate(self.bytes_after(), &[], self.value().clone())
    }
}

impl<V: Trail> Entry<V> {
    /// Copies `name`. Panics if it is 4 GiB or longer.
    pub fn new(name: &[u8], value: V) -> Self {
        Self::allocate(name, &[], value)
    }

    /// The name.
    pub fn name(&self) -> &[u8] {
        // SAFETY: the entry is alive for as long as `self` is borrowed.
        unsafe { Ref::from(self).get().0 }
    }
}

impl Entry<Trailing> {
    /// Copies `name` and `bytes`, which together must be under 4 GiB.
    pub fn pair(name: &[u8], bytes: &[u8]) -> Self {
        let trailing = u32::try_from(bytes.len()).expect("a value under 4 GiB");
        Self::allocate(name, bytes, Trailing(trailing))
    }

    /// The bytes kept as its value.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes_after()[self.name().len()..]
    }

    /// Replaces the value, moving the entry if its size changes.
    pub fn set_bytes(&mut self, bytes: &[u8]) {
        let name = self.name().len();

        if bytes.len() != self.value().trailing() {
            let len = name + bytes.len();

            // The name would move, so all of it is written anew.
            if width(len) != width(self.len()) {
                *self = Self::pair(self.name(), bytes);
                return;
            }

            let trailing = Trailing(u32::try_from(bytes.len()).expect("a value under 4 GiB"));
            let old = layout::<Trailing>(self.len());
            let new = layout::<Trailing>(len);

            // SAFETY: `allocate` or this made it with `old`, whose alignment
            // `new` has too, and `new` has a size. The value and the length are
            // within it, and the length is as wide as before, so the name stays
            // where it was.
            unsafe {
                let at = alloc::realloc(self.at.as_ptr(), old, new.size());
                let Some(at) = NonNull::new(at) else {
                    alloc::handle_alloc_error(new);
                };
                at.cast::<Trailing>().write(trailing);
                write_len::<Trailing>(at, len);
                self.at = at;
            }
        }

        let after = name_at::<Trailing>(self.len()) + name;

        // SAFETY: as many bytes as `bytes` holds follow the name, and `bytes`
        // is not of this entry, which is borrowed alone.
        unsafe {
            self.at
                .add(after)
                .copy_from_nonoverlapping(NonNull::from(bytes).cast(), bytes.len());
        }
    }
}

impl<V> From<&Entry<V>> for Ref<V> {
    fn from(entry: &Entry<V>) -> Self {
        Self(entry.at, PhantomData)
    }
}

impl<V: Trail> Ref<V> {
    /// The name and value.
    ///
    /// # Safety
    ///
    /// The entry must stay alive, and its value unchanged, for `'a`.
    pub unsafe fn get<'a>(self) -> (&'a [u8], &'a V) {
        // SAFETY: an `Entry` wrote the parts at these places, and the caller
        // says that they are still there.
        unsafe {
            let value = self.0.cast::<V>().as_ref();
            let len = read_len::<V>(self.0);
            let name = self.0.add(name_at::<V>(len)).as_ptr();
            (slice::from_raw_parts(name, len - value.trailing()), value)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pair_keeps_its_name_as_its_value_changes() {
        let long = vec![b'x'; 300];
        let mut entry = Entry::pair(b"name", b"first");

        for value in [&b"other"[..], b"", &long, b"a", b"b"] {
            entry.set_bytes(value);
            assert_eq!((entry.name(), entry.bytes()), (&b"name"[..], value));
        }

        let copy = entry.clone();
        let husk = entry.relocate();
        drop(husk);
        assert_eq!((entry.name(), entry.bytes()), (copy.name(), copy.bytes()));
        assert_eq!((copy.name(), copy.bytes()), (&b"name"[..], &b"b"[..]));
    }

    #[test]
    fn a_length_takes_more_room_from_255_bytes() {
        let sizes = [0, 1, 253, 254, 255, 256, 300];

        for name in sizes {
            let name = vec![b'n'; name];
            let mut entry = Entry::pair(&name, b"");

            // Back and forth over the edge, which moves the name.
            for value in sizes.iter().chain(sizes.iter().rev()) {
                let value = vec![b'v'; *value];
                entry.set_bytes(&value);
                assert_eq!((entry.name(), entry.bytes()), (&name[..], &value[..]));
                let husk = entry.relocate();
                drop(husk);
                assert_eq!((entry.name(), entry.bytes()), (&name[..], &value[..]));
            }

            let plain = Entry::new(&name, 7u64);
            assert_eq!((plain.name(), *plain.value()), (&name[..], 7));
            assert_eq!(plain.clone().name(), &name[..]);
        }
    }

    #[test]
    fn a_pair_may_have_no_name() {
        let mut entry = Entry::pair(b"", b"");
        entry.set_bytes(b"value");

        assert_eq!((entry.name(), entry.bytes()), (&b""[..], &b"value"[..]));
    }
}
