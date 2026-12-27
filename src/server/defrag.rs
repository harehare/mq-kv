//! `activedefrag`: packing data together once much memory lies free between it.
//!
//! The system lends memory by the page and only takes back empty ones. After many
//! keys are deleted, those left are spread over nearly all pages. Moving each to
//! a new allocation lets the allocator fill the gaps of some pages, which empties
//! others. What was moved is only freed after a step, as the next allocation
//! would go to the same place again otherwise.

use std::time::{Duration, Instant};

use super::Store;
use crate::db::{DbIndex, Object};
use crate::dict::Leftovers;
use crate::footprint::Samples;
use crate::memory;
use crate::slot::Slot;

/// How much there has to be to do, as `CONFIG` sets it.
#[derive(Debug, Clone, Copy)]
pub struct Threshold {
    /// Bytes that lie free.
    pub bytes: usize,
    /// The same, in percent of what is used.
    pub percent: usize,
}

impl Default for Threshold {
    fn default() -> Self {
        Self {
            bytes: 100 * 1024 * 1024,
            percent: 10,
        }
    }
}

/// The longest a step takes, but for finishing a slot.
const BUDGET: Duration = Duration::from_millis(1);
/// Slots after which what was moved is freed: with more at a time, more pages
/// are taken than are given back.
const SLOTS_PER_STEP: usize = 100;
/// Slots with more keys are passed over, as one is moved in one go.
const MAX_KEYS: usize = 20_000;
/// Bytes of values copied in one slot, as that is done in one go.
const SLOT_BYTES: usize = 4 * 1024 * 1024;
/// Turns of `cron` between two looks at whether there is something to do.
const TURNS: u8 = 10;

/// Where the packing is.
#[derive(Default)]
pub(super) struct Defrag {
    /// What comes next, while it is under way.
    next: Option<(DbIndex, Slot)>,
    /// What lay free after the last time, which could not be helped.
    floor: usize,
    turn: u8,
    /// Keys moved since the start.
    pub moved: u64,
}

impl Defrag {
    pub(super) fn is_running(&self) -> bool {
        self.next.is_some()
    }
}

/// Bytes the system has given that hold nothing.
fn free() -> usize {
    memory::resident().map_or(0, |all| all.saturating_sub(memory::used()))
}

impl Store {
    /// Does a step, if there is something to do.
    pub(super) fn defragment(&mut self) {
        if !self.config.defrag {
            self.defrag = Defrag {
                moved: self.defrag.moved,
                ..Defrag::default()
            };
            return;
        }

        if self.defrag.next.is_none() && !self.is_fragmented() {
            return;
        }

        let (mut db, mut slot) = self.defrag.next.unwrap_or((DbIndex::FIRST, Slot::FIRST));
        let start = Instant::now();
        let mut old = Leftovers::default();

        for _ in 0..SLOTS_PER_STEP {
            let dict = &mut self.dbs[db].dict;

            if let Some(at) = dict.next_used(slot) {
                if dict.slot_len(at) <= MAX_KEYS {
                    self.defrag.moved += dict.slot_len(at) as u64;
                    dict.repack(at, renewer(), &mut old);
                }

                if let Some(next) = at.next() {
                    slot = next;

                    if start.elapsed() < BUDGET {
                        continue;
                    }

                    break;
                }
            }

            // That was the last slot of this database.
            let Some(next) = DbIndex::all().find(|&next| next > db) else {
                drop(old);
                self.defrag.next = None;
                self.defrag.floor = free();
                return;
            };
            (db, slot) = (next, Slot::FIRST);
        }

        self.defrag.next = Some((db, slot));
    }

    fn is_fragmented(&mut self) -> bool {
        self.defrag.turn = (self.defrag.turn + 1) % TURNS;

        if self.defrag.turn != 0 {
            return false;
        }

        let free = free();
        let Threshold { bytes, percent } = self.config.defrag_from;
        self.defrag.floor = self.defrag.floor.min(free);
        // Again only once there is as much more, or it would never rest.
        free > self.defrag.floor.saturating_add(bytes)
            && free / percent.max(1) > memory::used() / 100
    }
}

/// Copies in new allocations of the values of one slot, but for what would keep
/// clients waiting.
fn renewer() -> impl FnMut(&Object) -> Option<Object> {
    let mut left = SLOT_BYTES;

    move |object| {
        if left == 0 || !object.value.is_worth_moving() {
            return None;
        }

        left = left.saturating_sub(object.value.heap_size(Samples(0)));
        Some(Object {
            value: object.value.clone(),
            access: object.access,
        })
    }
}
