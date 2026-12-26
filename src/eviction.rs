//! Which key to drop when memory is full. Sampled, as Valkey does it.

use crate::db::{Bytes, Db};

const SAMPLES: usize = 5;
/// New keys start here, so they are not the first to go.
const LFU_START: u8 = 5;
const LFU_LOG_FACTOR: u64 = 10;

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

impl Access {
    /// The record of a key just created.
    pub fn new(now: u64) -> Self {
        Self {
            at: (now / 1000) as u32,
            frequency: LFU_START,
        }
    }

    fn decayed(self, now: u64) -> u8 {
        let idle = ((now / 1000) as u32).saturating_sub(self.at) / 60;
        self.frequency
            .saturating_sub(u8::try_from(idle).unwrap_or(u8::MAX))
    }

    /// Whole seconds since the last use.
    pub fn idle_seconds(self, now: u64) -> u32 {
        ((now / 1000) as u32).saturating_sub(self.at)
    }

    /// How often it is used: a logarithmic count, lower the longer it is idle.
    pub fn frequency(self, now: u64) -> u8 {
        self.decayed(now)
    }

    /// Records a use.
    pub fn touch(&mut self, now: u64, rng: &mut Rng) {
        let mut frequency = self.decayed(now);
        let odds = u64::from(frequency.saturating_sub(LFU_START)) * LFU_LOG_FACTOR + 1;

        if rng.draw().is_multiple_of(odds) {
            frequency = frequency.saturating_add(1);
        }

        *self = Self {
            at: (now / 1000) as u32,
            frequency,
        };
    }
}

/// The key to evict next, if the policy allows any.
pub fn victim(db: &mut Db, policy: Policy, now: u64) -> Option<Bytes> {
    if policy == Policy::NoEviction {
        return None;
    }

    let mut best: Option<(u64, Bytes)> = None;

    for _ in 0..SAMPLES {
        let random = db.rng.draw();

        let key = if policy.only_expiring() {
            db.expires.random(random)
        } else {
            db.dict.random(random)
        };

        let Some(key) = key.map(<[u8]>::to_vec) else {
            break;
        };
        let object = db.dict.peek(&key)?;

        let rank = match policy {
            Policy::AllKeysLru | Policy::VolatileLru => u64::from(u32::MAX - object.access.at),
            Policy::AllKeysLfu | Policy::VolatileLfu => {
                u64::from(u8::MAX - object.access.decayed(now))
            }
            Policy::VolatileTtl => u64::MAX - db.expires.peek(&key)?.get(),
            _ => 0,
        };

        if best.as_ref().is_none_or(|(r, _)| rank > *r) {
            best = Some((rank, key));
        }
    }

    best.map(|(_, key)| key)
}
