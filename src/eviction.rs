//! Which key to drop when memory is full. Sampled, as Valkey does it.

use std::num::NonZeroUsize;

use crate::db::{Bytes, Databases, Db, DbIndex, now_ms};
use crate::expiry::Place;
use crate::time::UnixMillis;

/// How many keys are looked at for each that has to go, unless set otherwise.
pub const SAMPLES: NonZeroUsize = NonZeroUsize::new(5).unwrap();

/// `n` as a number of keys to look at, if it is one that makes sense.
pub fn samples(n: u64) -> Option<NonZeroUsize> {
    NonZeroUsize::new(usize::try_from(n).ok().filter(|&n| n <= 64)?)
}
/// Keys kept from earlier samples, for the next time one has to go.
const POOL: usize = 16;
/// Longer names are not kept in between, as they would take memory themselves.
const MAX_KEPT_NAME: usize = 256;
/// New keys start here, so they are not the first to go.
const LFU_START: u8 = 5;
/// How much harder each further step of the use count is to reach.
pub const LFU_LOG_FACTOR: u64 = 10;

/// What to delete when `maxmemory` is reached.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Policy {
    /// Refuse writes instead.
    #[default]
    NoEviction,
    /// The least recently used key.
    AllKeysLru,
    /// The least frequently used key.
    AllKeysLfu,
    /// Any key.
    AllKeysRandom,
    /// The least recently used key that expires.
    VolatileLru,
    /// The least frequently used key that expires.
    VolatileLfu,
    /// Any key that expires.
    VolatileRandom,
    /// The key that expires soonest.
    VolatileTtl,
}

const NAMES: [(&str, Policy); 8] = [
    ("noeviction", Policy::NoEviction),
    ("allkeys-lru", Policy::AllKeysLru),
    ("allkeys-lfu", Policy::AllKeysLfu),
    ("allkeys-random", Policy::AllKeysRandom),
    ("volatile-lru", Policy::VolatileLru),
    ("volatile-lfu", Policy::VolatileLfu),
    ("volatile-random", Policy::VolatileRandom),
    ("volatile-ttl", Policy::VolatileTtl),
];

impl Policy {
    /// Every name that `CONFIG` takes.
    pub fn names() -> [&'static str; 8] {
        NAMES.map(|(name, _)| name)
    }

    /// The name used by `CONFIG`.
    pub fn name(self) -> &'static str {
        NAMES
            .iter()
            .find(|(_, p)| *p == self)
            .map_or("noeviction", |(n, _)| n)
    }

    fn only_expiring(self) -> bool {
        matches!(
            self,
            Self::VolatileLru | Self::VolatileLfu | Self::VolatileRandom | Self::VolatileTtl
        )
    }
}

impl std::str::FromStr for Policy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        NAMES
            .iter()
            .find(|(n, _)| *n == s)
            .map(|(_, p)| *p)
            .ok_or_else(|| format!("unknown maxmemory policy '{s}'"))
    }
}

/// xorshift64.
pub struct Rng(u64);

impl Default for Rng {
    fn default() -> Self {
        Self(0x2545_f491_4f6c_dd1d)
    }
}

impl Rng {
    /// A generator started from `seed`.
    pub fn seeded(seed: u64) -> Self {
        // Xorshift never leaves 0.
        Self(seed | 1)
    }

    /// The next pseudo-random number.
    pub fn draw(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// How recently and how often a key was used.
#[derive(Clone, Copy)]
pub struct Access {
    /// Seconds since the epoch.
    at: u32,
    /// Logarithmic counter that loses 1 per idle minute.
    frequency: u8,
}

/// `now` in seconds. While a log is re-run, `now` is 0 so that nothing expires,
/// but what is loaded is no older for that.
fn seconds(now: u64) -> u32 {
    let now = if now == 0 { now_ms() } else { now };
    (now / 1000) as u32
}

impl Access {
    /// The record of a key just created.
    pub fn new(now: u64) -> Self {
        Self {
            at: seconds(now),
            frequency: LFU_START,
        }
    }

    /// The record of a key that comes from elsewhere, with what is known of its
    /// use there: the seconds since the last one, and how often.
    pub fn restored(now: u64, idle: Option<u64>, frequency: Option<u8>) -> Self {
        let mut access = Self::new(now);
        let idle = u32::try_from(idle.unwrap_or(0)).unwrap_or(u32::MAX);
        access.at = access.at.saturating_sub(idle);
        access.frequency = frequency.unwrap_or(access.frequency);
        access
    }

    fn decayed(self, seconds: u32) -> u8 {
        let idle = seconds.saturating_sub(self.at) / 60;
        self.frequency
            .saturating_sub(u8::try_from(idle).unwrap_or(u8::MAX))
    }

    /// Whole seconds since the last use.
    pub fn idle_seconds(self, now: u64) -> u32 {
        seconds(now).saturating_sub(self.at)
    }

    /// How often it is used: a logarithmic count, lower the longer it is idle.
    pub fn frequency(self, now: u64) -> u8 {
        self.decayed(seconds(now))
    }

    /// Records a use.
    pub fn touch(&mut self, now: u64, rng: &mut Rng) {
        let at = seconds(now);
        let mut frequency = self.decayed(at);
        let odds = u64::from(frequency.saturating_sub(LFU_START)) * LFU_LOG_FACTOR + 1;

        if rng.draw().is_multiple_of(odds) {
            frequency = frequency.saturating_add(1);
        }

        *self = Self { at, frequency };
    }
}

/// How much rather a key should go than others; `None` if it may not.
/// `expiry` is only asked for by the policies that need it.
fn rank(access: Access, expiry: Option<UnixMillis>, policy: Policy, now: u64) -> Option<u64> {
    if policy.only_expiring() && expiry.is_none() {
        return None;
    }

    match policy {
        Policy::NoEviction => None,
        Policy::AllKeysRandom | Policy::VolatileRandom => Some(0),
        Policy::AllKeysLru | Policy::VolatileLru => Some(u64::from(u32::MAX - access.at)),
        Policy::AllKeysLfu | Policy::VolatileLfu => {
            Some(u64::from(u8::MAX - access.frequency(now)))
        }
        Policy::VolatileTtl => Some(u64::MAX - expiry?.get()),
    }
}

struct Candidate {
    rank: u64,
    db: DbIndex,
    key: Bytes,
}

/// The best keys to evict among those seen so far, so that each sample adds to
/// what the ones before it found.
#[derive(Default)]
pub struct Pool {
    policy: Policy,
    /// The best one last.
    candidates: Vec<Candidate>,
    /// What the last sample of keys that expire found, kept for its room.
    near: Vec<(Place, UnixMillis)>,
}

impl Pool {
    /// The key to evict next, if the policy allows any.
    pub fn victim(
        &mut self,
        dbs: &mut Databases,
        policy: Policy,
        samples: NonZeroUsize,
        now: u64,
    ) -> Option<(DbIndex, Bytes)> {
        match policy {
            Policy::NoEviction => return None,
            Policy::AllKeysRandom | Policy::VolatileRandom => return any(dbs, policy),
            _ => {}
        }

        // Ranks of different policies do not compare.
        if self.policy != policy {
            self.policy = policy;
            self.candidates.clear();
        }

        loop {
            let mut found = false;

            for at in DbIndex::all() {
                found |= self.sample(&mut dbs[at], at, policy, samples.get(), now);
            }

            if !found {
                return None;
            }

            while let Some(best) = self.candidates.pop() {
                // It may have been used or removed since it was seen.
                let db = &dbs[best.db];
                // Only asked where it matters, as it is another search.
                let expiry = policy.only_expiring().then(|| db.expiry(&best.key));
                let object = db.dict.peek(&best.key);

                match object.and_then(|o| rank(o.access, expiry.flatten(), policy, now)) {
                    Some(rank) if rank >= best.rank => return Some((best.db, best.key)),
                    Some(rank) => self.offer(rank, best.db, &best.key),
                    None => {}
                }
            }
        }
    }

    /// Looks at `many` keys of `db`; false if it has none to take.
    fn sample(&mut self, db: &mut Db, at: DbIndex, policy: Policy, many: usize, now: u64) -> bool {
        if policy.only_expiring() {
            return self.sample_expiring(db, at, policy, many, now);
        }

        if db.dict.is_empty() {
            return false;
        }

        let rng = &mut db.rng;
        db.dict.sample(
            many,
            || rng.draw(),
            |key, object| {
                if let Some(rank) = rank(object.access, None, policy, now) {
                    self.offer(rank, at, key);
                }
            },
        );
        true
    }

    fn sample_expiring(
        &mut self,
        db: &mut Db,
        at: DbIndex,
        policy: Policy,
        many: usize,
        now: u64,
    ) -> bool {
        let mut near = std::mem::take(&mut self.near);
        near.clear();
        db.sample_expiring(many, &mut near);
        // When a key expires is known without looking at it.
        let by_time = policy == Policy::VolatileTtl;

        if !by_time {
            db.dict
                .prefetch_places(near.iter().map(|&(place, _)| place));
        }

        for &(place, expiry) in &near {
            if by_time && !self.has_room_for(u64::MAX - expiry.get()) {
                continue;
            }

            let Some((key, object)) = db.dict.entry_of(place) else {
                continue;
            };

            if let Some(rank) = rank(object.access, Some(expiry), policy, now) {
                self.offer(rank, at, key);
            }
        }

        let found = !near.is_empty();
        self.near = near;
        found
    }

    /// Whether a key of this rank is better than the worst one, or there is room.
    fn has_room_for(&self, rank: u64) -> bool {
        self.candidates.len() < POOL || self.candidates.first().is_some_and(|c| rank > c.rank)
    }

    /// Takes a key in if it is better than the worst one, or there is room.
    fn offer(&mut self, rank: u64, db: DbIndex, key: &[u8]) {
        if !self.has_room_for(rank) || self.candidates.iter().any(|c| c.db == db && c.key == key) {
            return;
        }

        if self.candidates.len() >= POOL {
            self.candidates.remove(0);
        }

        let place = self.candidates.partition_point(|c| c.rank < rank);
        let key = key.to_vec();
        self.candidates.insert(place, Candidate { rank, db, key });
    }

    /// To be called when no more has to go for now.
    pub fn rest(&mut self) {
        self.candidates.retain(|c| c.key.len() <= MAX_KEPT_NAME);
    }
}

/// Any key of the largest database that has one to take.
fn any(dbs: &mut Databases, policy: Policy) -> Option<(DbIndex, Bytes)> {
    let mut by_size: Vec<_> = dbs.iter().map(|(at, db)| (db.dict.len(), at)).collect();
    by_size.sort_unstable_by(|a, b| b.cmp(a));

    by_size
        .into_iter()
        .take_while(|&(len, _)| len > 0)
        .find_map(|(_, at)| {
            let random = dbs[at].rng.draw();
            let db = &dbs[at];
            let key = if policy.only_expiring() {
                db.random_expiring(random)?
            } else {
                db.dict.random(random)?
            };
            Some((at, key.to_vec()))
        })
}
