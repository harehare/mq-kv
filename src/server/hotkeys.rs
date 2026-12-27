//! `HOTKEYS`: which keys are used most. A share of all uses is counted, over
//! one window of time after another, with room for only a few keys.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use super::Store;
use crate::command::table::{Category, Command, KeyCmd, Spec};
use crate::db::{Bytes, DbIndex};
use crate::eviction::Rng;
use crate::resp::Reply;

/// Keys with a longer name are left out, as every one counted is kept.
const MAX_NAME: usize = 1024;
/// Counters for each key that is to be told: the more there are, the less a
/// key that comes into the count takes over from the one it replaces.
const SPARE: usize = 4;
/// Counters there are at least, so that telling a few keys is no less exact.
const LEAST: usize = 256;

/// What to count.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Settings {
    /// How many keys to tell; 0 turns counting off.
    pub top: usize,
    /// How many of 100 uses are counted.
    pub percent: u8,
    /// How long a window is.
    pub window: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            top: 0,
            percent: 1,
            window: Duration::from_secs(1),
        }
    }
}

type Name = (DbIndex, Bytes);

struct Counter {
    name: Name,
    count: u64,
    /// How much of `count` may be of the keys that were here before.
    over: u64,
}

/// The names that come up most, in fixed space: the Space-Saving algorithm.
/// A name without a counter takes over the lowest one along with its count, so
/// that no name is counted too low, and any that comes up often enough is here.
#[derive(Default)]
struct Top {
    room: usize,
    counters: Vec<Counter>,
    places: HashMap<Name, usize>,
    /// Count and place, the lowest first.
    order: BTreeSet<(u64, usize)>,
}

impl Top {
    fn new(room: usize) -> Self {
        Self {
            room,
            ..Self::default()
        }
    }

    fn note(&mut self, name: Name) {
        let place = match self.places.get(&name) {
            Some(&place) => place,
            None if self.counters.len() < self.room => {
                let place = self.counters.len();
                self.places.insert(name.clone(), place);
                self.counters.push(Counter {
                    name,
                    count: 0,
                    over: 0,
                });
                place
            }
            None => {
                let Some(&(lowest, place)) = self.order.first() else {
                    return;
                };
                let counter = &mut self.counters[place];
                self.places.remove(&counter.name);
                self.places.insert(name.clone(), place);
                counter.name = name;
                counter.over = lowest;
                place
            }
        };
        let counter = &mut self.counters[place];
        self.order.remove(&(counter.count, place));
        counter.count += 1;
        self.order.insert((counter.count, place));
    }

    fn forget(&mut self, db: DbIndex) {
        let kept = std::mem::take(&mut self.counters);
        *self = Self::new(self.room);

        for counter in kept.into_iter().filter(|c| c.name.0 != db) {
            let place = self.counters.len();
            self.places.insert(counter.name.clone(), place);
            self.order.insert((counter.count, place));
            self.counters.push(counter);
        }
    }
}

/// What a window that is over came to.
#[derive(Default)]
struct Done {
    top: Top,
    percent: u8,
    lasted: Duration,
}

impl Done {
    /// Uses per second of what `counter` counted.
    fn rate(&self, counter: &Counter) -> u64 {
        // In the middle of what it may have been.
        let uses = counter.count as f64 - counter.over as f64 / 2.0;
        let all = uses * 100.0 / f64::from(self.percent.max(1));
        (all / self.lasted.as_secs_f64().max(1e-6)).round() as u64
    }
}

/// The keys used most.
pub(super) struct HotKeys {
    settings: Settings,
    live: Top,
    began: Instant,
    done: Done,
    rng: Rng,
}

impl HotKeys {
    /// `None` if `settings` turn it off. What `before` found last stays.
    pub fn new(settings: Settings, before: Option<Self>) -> Option<Self> {
        (settings.top > 0).then(|| Self {
            settings,
            live: Top::new((settings.top * SPARE).max(LEAST)),
            began: Instant::now(),
            done: before.map_or_else(Done::default, |b| b.done),
            rng: Rng::seeded(super::now_ms()),
        })
    }

    /// Counts the keys of a command that was run, if they are drawn.
    pub fn note(&mut self, db: DbIndex, spec: &Spec, args: &[Bytes], reply: &Reply) {
        if !matches!(reply, Reply::Error(_)) {
            self.flushed(spec.command, db);
        }

        let data = matches!(spec.category, Category::Read | Category::Write);

        // Looking into how a key is kept is not a use of it.
        if !data || matches!(spec.command, Command::Inspect(_)) {
            return;
        }

        for key in spec.keys(args) {
            // The high bits, as the low ones of such a generator are weaker.
            let drawn = (self.rng.draw() >> 32) % 100;

            if drawn < u64::from(self.settings.percent) && key.len() <= MAX_NAME {
                self.live.note((db, key.to_vec()));
            }
        }
    }

    /// Ends the window if its time is over.
    pub fn turn(&mut self) {
        let lasted = self.began.elapsed();

        if lasted < self.settings.window {
            return;
        }

        let room = self.live.room;
        let top = std::mem::replace(&mut self.live, Top::new(room));
        self.began = Instant::now();
        // After a long stop, an average over all of it would tell nothing of
        // the last window.
        self.done = if lasted > self.settings.window * 2 {
            Done::default()
        } else {
            Done {
                top,
                percent: self.settings.percent,
                lasted,
            }
        };
    }

    /// Starts over.
    pub fn clear(&mut self) {
        self.live = Top::new(self.live.room);
        self.began = Instant::now();
        self.done = Done::default();
    }

    /// Forgets what was in databases that were emptied.
    fn flushed(&mut self, command: Command, db: DbIndex) {
        match command {
            Command::Keys(KeyCmd::Flushall) => self.clear(),
            Command::Keys(KeyCmd::Flushdb) => {
                self.live.forget(db);
                self.done.top.forget(db);
            }
            _ => {}
        }
    }

    /// The keys of the last whole window and their uses per second, the most
    /// used first.
    fn hottest(&self) -> Vec<(&Name, u64)> {
        let counters = self.done.top.counters.iter();
        let mut found: Vec<_> = counters.map(|c| (&c.name, self.done.rate(c))).collect();
        found.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        found.truncate(self.settings.top);
        found
    }
}

impl Store {
    /// Applies changed settings.
    pub(super) fn set_hot_keys(&mut self, settings: Settings) {
        self.config.hot_keys = settings;
        self.hot_keys = HotKeys::new(settings, self.hot_keys.take());
    }

    /// `HOTKEYS GET|RESET|HELP`
    pub(super) fn hot_keys_command(&mut self, args: &[Bytes]) -> Reply {
        let bulk = |s: &str| Reply::Bulk(s.as_bytes().to_vec());

        match (args[1].to_ascii_uppercase().as_slice(), &args[2..]) {
            (b"GET", []) => {
                let Some(hot) = &mut self.hot_keys else {
                    return Reply::Array(Vec::new());
                };
                hot.turn();
                let entries = hot.hottest().into_iter().map(|((db, key), rate)| {
                    Reply::Map(vec![
                        bulk("key"),
                        Reply::Bulk(key.clone()),
                        bulk("db"),
                        Reply::Int(i64::from(db.get())),
                        bulk("qps"),
                        Reply::Int(i64::try_from(rate).unwrap_or(i64::MAX)),
                    ])
                });
                Reply::Array(entries.collect())
            }
            (b"RESET", []) => {
                if let Some(hot) = &mut self.hot_keys {
                    hot.clear();
                }

                Reply::ok()
            }
            (b"HELP", []) => Reply::Array(
                [
                    "HOTKEYS GET",
                    "    The keys used most in the last whole window, and how often a second.",
                    "    Counting is off unless hotkeys-top-k is set.",
                    "HOTKEYS RESET",
                    "HOTKEYS HELP",
                ]
                .map(bulk)
                .into(),
            ),
            _ => Reply::Error("ERR HOTKEYS takes GET, RESET or HELP".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_comes_up_often_is_found_in_little_room() {
        let mut rng = Rng::default();
        let mut top = Top::new(20);
        let mut real: HashMap<Bytes, u64> = HashMap::new();
        let all = 50_000;

        for _ in 0..all {
            // Three names are half of all; the rest are one of 5,000.
            let name = match rng.draw() >> 32 {
                n if n % 4 == 0 => "a".to_string(),
                n if n % 8 == 1 => "b".to_string(),
                n if n % 8 == 3 => "c".to_string(),
                n => format!("other{}", n / 8 % 5000),
            };
            *real.entry(name.clone().into_bytes()).or_default() += 1;
            top.note((DbIndex::FIRST, name.into_bytes()));
        }

        assert_eq!(top.counters.len(), 20);
        assert_eq!((top.places.len(), top.order.len()), (20, 20));
        assert_eq!(top.counters.iter().map(|c| c.count).sum::<u64>(), all);

        for counter in &top.counters {
            let real = real[&counter.name.1];
            assert!(counter.count >= real && counter.count - counter.over <= real);
        }

        let mut best: Vec<_> = top.counters.iter().collect();
        best.sort_by_key(|c| std::cmp::Reverse(c.count - c.over));
        let names: Vec<_> = best[..3].iter().map(|c| c.name.1[0]).collect();
        assert_eq!(names[0], b'a');
        assert!(names.contains(&b'b') && names.contains(&b'c'));

        top.forget(DbIndex::FIRST);
        assert!(top.counters.is_empty() && top.order.is_empty());
        top.note((DbIndex::FIRST, b"a".to_vec()));
        assert_eq!(top.counters.len(), 1);
    }
}
