//! Working out how much of the heap a value holds, for `MEMORY USAGE`. Large
//! collections are judged from a few of their entries, so that asking does not
//! hold up other clients.

/// How many entries of a large collection to look at. 0 means all of them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Samples(pub usize);

impl Default for Samples {
    fn default() -> Self {
        Self(5)
    }
}

impl Samples {
    /// The total of `len` sizes, from those looked at.
    pub fn total(self, len: usize, sizes: impl Iterator<Item = usize>) -> usize {
        let looked = if self.0 == 0 { len } else { self.0 };
        let (mut seen, mut sum) = (0, 0_usize);

        for size in sizes.take(looked) {
            seen += 1;
            sum = sum.saturating_add(size);
        }

        if seen == 0 || seen == len {
            return sum;
        }

        sum.saturating_mul(len) / seen
    }
}
