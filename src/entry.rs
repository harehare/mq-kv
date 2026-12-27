//! A name and its value in one allocation, reached by a pointer of 8 bytes. A
//! `Box<(Box<[u8]>, V)>` would take a second allocation and 16 bytes to find it.
//!
//! ```text
//! | value | length (u32) | name ... |
//! ```

use std::alloc::{self, Layout};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::slice;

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

/// Where the length is: after the value, which comes first.
const fn length_at<V>() -> usize {
    size_of::<V>().next_multiple_of(align_of::<u32>())
}

const fn name_at<V>() -> usize {
    length_at::<V>() + size_of::<u32>()
}

fn layout<V>(len: usize) -> Layout {
    let align = align_of::<V>().max(align_of::<u32>());
    let size = name_at::<V>().checked_add(len);
    size.and_then(|size| Layout::from_size_align(size, align).ok())
        .expect("a name shorter than the address space")
}

impl<V> Entry<V> {
    /// Bytes the allocation of one with a name this long takes.
    pub fn size_for(name_len: usize) -> usize {
        layout::<V>(name_len).size()
    }

    /// Where it starts, for a prefetch.
    pub fn address(&self) -> *const u8 {
        self.at.as_ptr()
    }

    /// Copies `name`. Panics if it is 4 GiB or longer.
    pub fn new(name: &[u8], value: V) -> Self {
        let len = u32::try_from(name.len()).expect("a name under 4 GiB");
        let layout = layout::<V>(name.len());

        // SAFETY: the layout holds at least the length, so it is not empty. The
        // three parts are within it, apart from each other, and aligned: the
        // value is at the start and the length at a multiple of its alignment.
        unsafe {
            let Some(at) = NonNull::new(alloc::alloc(layout)) else {
                alloc::handle_alloc_error(layout);
            };
            at.cast::<V>().write(value);
            at.add(length_at::<V>()).cast::<u32>().write(len);
            at.add(name_at::<V>())
                .copy_from_nonoverlapping(NonNull::from(name).cast(), name.len());

            Self {
                at,
                owns: PhantomData,
            }
        }
    }

    /// The name.
    pub fn name(&self) -> &[u8] {
        // SAFETY: the entry is alive for as long as `self` is borrowed.
        unsafe { Ref::from(self).get().0 }
    }

    /// The value.
    pub fn value(&self) -> &V {
        // SAFETY: as in `name`.
        unsafe { Ref::from(self).get().1 }
    }

    /// The value, to change it.
    pub fn value_mut(&mut self) -> &mut V {
        // SAFETY: `new` wrote a value there, and `self` is borrowed alone.
        unsafe { self.at.cast::<V>().as_mut() }
    }

    /// Moves it to a new allocation, returning the old one. No `Ref` to it may
    /// be used any more.
    pub fn relocate(&mut self) -> Husk {
        let layout = layout::<V>(self.name().len());

        // SAFETY: `new` allocated the old one with this layout, so both are as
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
        let layout = layout::<V>(self.name().len());
        // SAFETY: `new` allocated it with this layout.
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
        Self::new(self.name(), self.value().clone())
    }
}

impl<V> From<&Entry<V>> for Ref<V> {
    fn from(entry: &Entry<V>) -> Self {
        Self(entry.at, PhantomData)
    }
}

impl<V> Ref<V> {
    /// The name and value.
    ///
    /// # Safety
    ///
    /// The entry must stay alive, and its value unchanged, for `'a`.
    pub unsafe fn get<'a>(self) -> (&'a [u8], &'a V) {
        // SAFETY: `Entry::new` wrote the three parts at these places, and the
        // caller says that they are still there.
        unsafe {
            let len = self.0.add(length_at::<V>()).cast::<u32>().read() as usize;
            let name = slice::from_raw_parts(self.0.add(name_at::<V>()).as_ptr(), len);
            (name, self.0.cast::<V>().as_ref())
        }
    }
}
