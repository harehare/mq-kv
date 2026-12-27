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

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use super::*;
    use crate::db::{Hash, Value};
    use crate::dict::Dict;
    use crate::eviction::Access;

    /// What a value is to hold, kept in the plainest way.
    #[derive(Debug, Clone, PartialEq)]
    enum Model {
        Text(Vec<u8>),
        Fields(BTreeMap<Vec<u8>, Vec<u8>>),
        Ranked(BTreeMap<Vec<u8>, u32>),
    }

    fn read(object: &Object) -> Model {
        match &object.value {
            Value::Str(s) => Model::Text(s.to_vec()),
            Value::Hash(h) => {
                Model::Fields(h.iter().map(|(f, v)| (f.to_vec(), v.to_vec())).collect())
            }
            Value::ZSet(z) => {
                // Goes through the pointers from ranks to members.
                let all: Vec<_> = z.range(0, z.len()).collect();
                assert!(all.is_sorted_by(|a, b| (a.1, a.0) < (b.1, b.0)));
                Model::Ranked(all.iter().map(|(m, s)| (m.to_vec(), *s as u32)).collect())
            }
            _ => unreachable!("no other type is put in"),
        }
    }

    #[test]
    fn repacking_between_changes_loses_nothing() {
        // `cargo miri test` runs some of this as well, which is very slow there.
        let steps = if cfg!(miri) { 36 } else { 1500 };
        let mut state = 1_u64;
        let mut random = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let mut dict: Dict<Object> = Dict::new();
        let mut model: HashMap<Vec<u8>, Model> = HashMap::new();
        let mut repacked_while_growing = 0;

        for step in 0..steps {
            // Grows and shrinks in turns, so that tables are resized both ways.
            let shrinking = step / (steps / 6) % 2 == 1;
            let key = format!("key:{}", random(steps / 12)).into_bytes();
            let part = format!("part:{}", random(300)).into_bytes();

            match random(if shrinking { 20 } else { 10 }) {
                0..=1 => {
                    let text = vec![b'x'; random(300) as usize];
                    let value = Value::Str(text.as_slice().into());
                    let access = Access::new(0);
                    dict.insert(&key, Object { value, access });
                    model.insert(key, Model::Text(text));
                }
                2..=8 => {
                    if !model.contains_key(&key) {
                        let (value, plain) = if random(2) == 0 {
                            (Value::Hash(Hash::default()), Model::Fields(BTreeMap::new()))
                        } else {
                            (
                                Value::ZSet(Default::default()),
                                Model::Ranked(BTreeMap::new()),
                            )
                        };
                        let access = Access::new(0);
                        dict.insert(&key, Object { value, access });
                        model.insert(key.clone(), plain);
                    }

                    let object = dict.get_mut(&key).unwrap();

                    match (&mut object.value, model.get_mut(&key).unwrap()) {
                        // Enough at times to be no longer packed.
                        (Value::Hash(hash), Model::Fields(fields)) => {
                            for n in 0..random(60) {
                                let field = format!("{n}").into_bytes();
                                hash.insert(&field, &part);
                                fields.insert(field, part.clone());
                            }
                            hash.remove(b"3");
                            fields.remove(&b"3"[..]);
                        }
                        (Value::ZSet(set), Model::Ranked(members)) => {
                            for n in 0..random(200) {
                                let member = format!("{n}").into_bytes();
                                let score = random(50) as u32;
                                set.insert(&member, score.into());
                                members.insert(member, score);
                            }
                            set.remove(b"3");
                            members.remove(&b"3"[..]);
                        }
                        (Value::Str(text), Model::Text(bytes)) => {
                            text.edit(|t| t.extend_from_slice(&part));
                            bytes.extend_from_slice(&part);
                        }
                        _ => unreachable!("both were changed alike"),
                    }
                }
                _ => {
                    let removed = dict.remove(&key).as_ref().map(read);
                    assert_eq!(removed, model.remove(&key));
                }
            }

            if step % 7 == 0 {
                repacked_while_growing += u32::from(dict.is_rehashing());
                let mut old = Leftovers::default();
                dict.repack(renewer(), &mut old);

                // Used while the old allocations are there still, too.
                if step % 2 == 0 {
                    drop(old);
                    dict.rehash_step(3);
                } else {
                    dict.rehash_step(3);
                    drop(old);
                }
            }

            if step % (steps / 30) == 0 {
                assert_eq!(dict.len(), model.len());
                let held = dict.iter().map(|(k, o)| (k.to_vec(), read(o)));
                assert_eq!(held.collect::<HashMap<_, _>>(), model);
            }
        }

        assert!(cfg!(miri) || repacked_while_growing > 0);
    }
}
