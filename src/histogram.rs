//! How many times took how long, in little memory: a time is only kept to within
//! an eighth of itself.

/// Parts that the times from one power of two to the next are split into.
const PARTS: usize = 8;
/// Longer times count as this long, which is over an hour.
const LONGEST: u64 = 1 << 32;
const BUCKETS: usize = bucket(LONGEST) + 1;

/// The bucket of a time. Each ends with the last time in it, so that one ends
/// with every power of two.
const fn bucket(micros: u64) -> usize {
    let n = micros.saturating_sub(1);

    if n < PARTS as u64 {
        return n as usize;
    }

    // How far to shift for as many bits as tell the parts, after a leading one.
    let shift = n.ilog2() - PARTS.ilog2();
    (shift as usize) * PARTS + (n >> shift) as usize
}

/// The longest time in a bucket.
const fn end(bucket: usize) -> u64 {
    if bucket < PARTS {
        return bucket as u64 + 1;
    }

    let shift = bucket / PARTS - 1;
    ((PARTS + bucket % PARTS + 1) as u64) << shift
}

/// Times in microseconds.
pub struct Histogram {
    counts: [u64; BUCKETS],
    total: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            counts: [0; BUCKETS],
            total: 0,
        }
    }
}

impl Histogram {
    /// Adds one time.
    pub fn add(&mut self, micros: u64) {
        self.counts[bucket(micros.min(LONGEST))] += 1;
        self.total += 1;
    }

    /// How many there are.
    pub fn total(&self) -> u64 {
        self.total
    }

    /// How long all but the slowest took, where `percent` are not the slowest.
    pub fn percentile(&self, percent: f64) -> u64 {
        let wanted = (self.total as f64 * percent / 100.0).ceil() as u64;
        let mut seen = 0;
        let found = self.counts.iter().position(|count| {
            seen += count;
            seen >= wanted.max(1)
        });
        found.map_or(0, end)
    }

    /// Powers of two, and how many took no longer; only where that goes up.
    pub fn up_to_powers(&self) -> Vec<(u64, u64)> {
        let mut out: Vec<(u64, u64)> = Vec::new();
        let mut seen = 0;

        for (at, count) in self.counts.iter().enumerate().filter(|(_, n)| **n > 0) {
            seen += count;
            let power = end(at).next_power_of_two();

            match out.last_mut() {
                Some(last) if last.0 == power => last.1 = seen,
                _ => out.push((power, seen)),
            }
        }

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_follow_each_other_and_are_narrow() {
        let mut last = 0;

        for n in 0..100_000 {
            let at = bucket(n);
            assert!(at == last || at == last + 1, "{n}");
            assert!(
                n <= end(at) && end(at) as f64 <= n.max(1) as f64 * 1.125,
                "{n}"
            );
            last = at;
        }

        for power in 0..=32 {
            assert_eq!(end(bucket(1 << power)), 1 << power);
        }
    }

    #[test]
    fn it_tells_how_long_most_took() {
        let mut times = Histogram::default();
        assert_eq!((times.percentile(50.0), times.up_to_powers()), (0, vec![]));

        for n in 1..=1000 {
            times.add(n);
        }

        times.add(u64::MAX);
        assert_eq!(times.total(), 1001);
        assert!((500..=563).contains(&times.percentile(50.0)));
        assert!((990..=1024).contains(&times.percentile(99.0)));
        assert_eq!(times.percentile(100.0), LONGEST);
        assert_eq!(times.up_to_powers()[..4], [(1, 1), (2, 2), (4, 4), (8, 8)]);
        assert_eq!(times.up_to_powers().last(), Some(&(LONGEST, 1001)));
    }
}
