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
    use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

    use super::*;
    use crate::collections::Set;
    use crate::db::{Hash, Value};
    use crate::dict::Dict;
    use crate::eviction::Access;
    use crate::list::{List, Side};
    use crate::stream::{Group, Stream, StreamId, Trim};

    /// Numbers below what is asked for, the same for the same `SEED`.
    fn random() -> impl FnMut(u64) -> u64 {
        let seed = std::env::var("SEED").ok().and_then(|s| s.parse().ok());
        let mut state = seed.unwrap_or(1_u64).max(1);

        move |below| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        }
    }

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
        // `MIRIFLAGS=-Zmiri-disable-isolation cargo miri test` runs some of this as
        // well, which is very slow there.
        let steps = if cfg!(miri) { 36 } else { 1500 };
        let mut random = random();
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

    #[derive(Debug, Default, PartialEq)]
    struct StreamModel {
        entries: BTreeMap<StreamId, Vec<Vec<u8>>>,
        last: StreamId,
        added: u64,
        max_deleted: StreamId,
        /// Who has what, and how often it was given out.
        pending: BTreeMap<StreamId, (Vec<u8>, u64)>,
        consumers: BTreeSet<Vec<u8>>,
    }

    /// As `Model`, for what has an order or groups.
    #[derive(Debug, PartialEq)]
    enum Longer {
        Items(VecDeque<Vec<u8>>),
        Members(BTreeSet<Vec<u8>>),
        Stream(StreamModel),
    }

    fn read_longer(object: &Object) -> Longer {
        match &object.value {
            Value::List(list) => {
                let items: VecDeque<_> = list.iter().map(<[u8]>::to_vec).collect();
                assert_eq!(items.len(), list.len());
                Longer::Items(items)
            }
            Value::Set(set) => {
                let members: BTreeSet<_> = set.iter().map(|m| m.to_vec()).collect();
                assert_eq!(members.len(), set.len());
                assert!(members.iter().all(|m| set.contains(m)));
                Longer::Members(members)
            }
            Value::Stream(stream) => {
                let log = &stream.log;
                let all = log.range(StreamId::MIN, StreamId::MAX);
                let entries: BTreeMap<_, _> = all
                    .map(|(id, fields)| (id, fields.iter().map(<[u8]>::to_vec).collect()))
                    .collect();
                assert_eq!(entries.len(), log.len());
                let group = &stream.groups[&b"group"[..]];

                // Kept twice, which has to agree.
                for (name, consumer) in group.consumers() {
                    let has = group.pending().iter().filter(|(_, p)| p.consumer == *name);
                    assert!(has.map(|(id, _)| id).eq(consumer.pending().keys()));
                }

                let pending = group.pending().iter();
                Longer::Stream(StreamModel {
                    entries,
                    last: log.last_id(),
                    added: log.added(),
                    max_deleted: log.max_deleted(),
                    pending: pending
                        .map(|(id, p)| (*id, (p.consumer.to_vec(), p.deliveries)))
                        .collect(),
                    consumers: group.consumers().keys().map(|c| c.to_vec()).collect(),
                })
            }
            _ => unreachable!("no other type is put in"),
        }
    }

    fn change_list(
        list: &mut List,
        items: &mut VecDeque<Vec<u8>>,
        random: &mut dyn FnMut(u64) -> u64,
    ) {
        for _ in 0..random(60) {
            let item = vec![b'a' + random(26) as u8; random(300) as usize];
            let at = random(items.len() as u64 + 1) as usize;

            match random(8) {
                0..=1 => {
                    list.push(Side::Left, &item);
                    items.push_front(item);
                }
                2..=3 => {
                    list.push(Side::Right, &item);
                    items.push_back(item);
                }
                4 => {
                    list.insert(at, &item);
                    items.insert(at, item);
                }
                5 => {
                    assert_eq!(list.set(at, &item), at < items.len());

                    if let Some(old) = items.get_mut(at) {
                        *old = item;
                    }
                }
                6 => assert_eq!(list.pop(Side::Left), items.pop_front()),
                _ => assert_eq!(list.pop(Side::Right), items.pop_back()),
            }
        }

        if random(6) == 0 {
            let (skip, take) = (random(20) as usize, random(200) as usize);
            list.trim(skip, take);
            *items = items.iter().skip(skip).take(take).cloned().collect();
        }
    }

    fn change_set(
        set: &mut Set,
        members: &mut BTreeSet<Vec<u8>>,
        random: &mut dyn FnMut(u64) -> u64,
    ) {
        // Some stay integers, of any width; others get words, few or many.
        let words = random(4) == 0;

        for _ in 0..random(80) {
            let number = random(300) as i64 * [1, -200, 70_000, 1 << 40][random(4) as usize];
            let member = if words {
                format!("word:{}", random(300))
            } else {
                number.to_string()
            };
            let member = member.into_bytes();

            if random(4) == 0 {
                assert_eq!(set.remove(&member), members.remove(&member));
            } else {
                assert_eq!(set.insert(&member), members.insert(member));
            }
        }
    }

    fn change_stream(
        stream: &mut Stream,
        model: &mut StreamModel,
        random: &mut dyn FnMut(u64) -> u64,
    ) {
        for _ in 0..random(40) {
            let some = random(model.entries.len().max(1) as u64) as usize;
            let some = model.entries.keys().nth(some).copied();
            let consumer = format!("consumer:{}", random(4)).into_bytes();
            let group = stream.groups.get_mut(&b"group"[..]).unwrap();

            match random(12) {
                0..=5 => {
                    let id = StreamId::new(model.last.ms + random(3), model.last.seq + 1);
                    // The names of the others in its run, or its own.
                    let name = if random(5) == 0 { random(9) } else { 0 };
                    let fields: Vec<_> = (0..1 + random(3))
                        .flat_map(|n| [format!("name:{name}:{n}"), "v".repeat(random(90) as usize)])
                        .map(String::into_bytes)
                        .collect();
                    assert!(stream.log.append(id, fields.iter().map(Vec::as_slice)));
                    model.entries.insert(id, fields);
                    model.last = id;
                    model.added += 1;
                }
                6 => {
                    if let Some(id) = some {
                        assert!(stream.log.delete(id));
                        assert!(!stream.log.delete(id));
                        model.entries.remove(&id);
                        model.max_deleted = model.max_deleted.max(id);
                    }
                }
                7..=8 => {
                    if let Some(id) = some {
                        let times = random(9);
                        group.touch(&consumer, 1);
                        group.assign(id, &consumer, 1, times);
                        model.consumers.insert(consumer.clone());
                        model.pending.insert(id, (consumer, times));
                    }
                }
                9 => {
                    // Perhaps one that is deleted by now.
                    let some = random(model.pending.len().max(1) as u64) as usize;

                    if let Some(id) = model.pending.keys().nth(some).copied() {
                        assert!(group.acknowledge(id));
                        model.pending.remove(&id);
                    }
                }
                10 if random(4) == 0 => {
                    let had = model.pending.values().filter(|p| p.0 == consumer).count();
                    assert_eq!(group.remove_consumer(&consumer), had);
                    model.consumers.remove(&consumer);
                    model.pending.retain(|_, p| p.0 != consumer);
                }
                11 if random(4) == 0 => {
                    let len = random(200) as usize;
                    let over = model.entries.len().saturating_sub(len);
                    assert_eq!(stream.log.trim(Trim::MaxLen(len as u64)), over);
                    model.entries = model.entries.split_off(
                        &model
                            .entries
                            .keys()
                            .nth(over)
                            .copied()
                            .unwrap_or(StreamId::MAX),
                    );
                }
                _ => {}
            }
        }
    }

    /// Which way a value is kept, as each has its own way to be copied.
    fn form(value: &Value) -> &'static str {
        match value {
            Value::List(list) if list.is_packed() => "small list",
            Value::List(_) => "large list",
            Value::Set(set) => set.encoding(),
            Value::Stream(_) => "stream",
            _ => "other",
        }
    }

    /// A walk over a set, a step at a time while it changes.
    struct Scan {
        key: Vec<u8>,
        cursor: u64,
        /// Members that were there all the time.
        due: BTreeSet<Vec<u8>>,
    }

    #[test]
    fn lists_sets_and_streams_are_repacked_between_changes() {
        let steps = if cfg!(miri) { 24 } else { 2000 };
        let mut random = random();
        let mut dict: Dict<Object> = Dict::new();
        let mut model: BTreeMap<Vec<u8>, Longer> = BTreeMap::new();
        let mut moved: BTreeMap<&str, u32> = BTreeMap::new();
        let mut passed_over = 0;
        let mut scan: Option<Scan> = None;
        let mut scanned = 0;

        for step in 0..steps {
            let key = format!("key:{}", random(24)).into_bytes();

            if random(12) == 0 {
                let removed = dict.remove(&key).as_ref().map(read_longer);
                assert_eq!(removed, model.remove(&key));
                scan = scan.filter(|scan| scan.key != key);
            } else {
                if !model.contains_key(&key) {
                    let (value, plain) = match random(3) {
                        0 => (Value::List(List::default()), Longer::Items(VecDeque::new())),
                        1 => (Value::Set(Set::default()), Longer::Members(BTreeSet::new())),
                        _ => {
                            let mut stream = Box::new(Stream::default());
                            let group = Group::new(StreamId::MIN, None);
                            stream.groups.insert(b"group".to_vec(), group);
                            (
                                Value::Stream(stream),
                                Longer::Stream(StreamModel::default()),
                            )
                        }
                    };
                    let access = Access::new(0);
                    dict.insert(&key, Object { value, access });
                    model.insert(key.clone(), plain);
                }

                let object = dict.get_mut(&key).unwrap();

                match (&mut object.value, model.get_mut(&key).unwrap()) {
                    (Value::List(list), Longer::Items(items)) => {
                        change_list(list, items, &mut random);
                    }
                    (Value::Set(set), Longer::Members(members)) => {
                        change_set(set, members, &mut random);

                        if let Some(scan) = scan.as_mut().filter(|scan| scan.key == key) {
                            scan.due.retain(|m| members.contains(m));
                        } else if scan.is_none() && set.encoding() == "hashtable" {
                            let due = members.clone();
                            scan = Some(Scan {
                                key,
                                cursor: 0,
                                due,
                            });
                        }
                    }
                    (Value::Stream(stream), Longer::Stream(plain)) => {
                        change_stream(stream, plain, &mut random);
                    }
                    _ => unreachable!("both were changed alike"),
                }
            }

            if let Some(going) = &mut scan
                && let Some(Value::Set(set)) = dict.get(&going.key).map(|o| &o.value)
            {
                going.cursor = set.scan(going.cursor, 10, |member, _| {
                    going.due.remove(member);
                });

                if going.cursor == 0 {
                    assert!(going.due.is_empty(), "step {step}: {:?}", going.due);
                    scan = None;
                    scanned += 1;
                }
            }

            if step % 3 == 0 {
                let mut old = Leftovers::default();
                let mut renew = renewer();
                dict.repack(
                    |object| {
                        let Some(new) = renew(object) else {
                            passed_over += 1;
                            return None;
                        };
                        let form = form(&object.value);
                        assert_eq!(form, self::form(&new.value));
                        *moved.entry(form).or_default() += 1;
                        Some(new)
                    },
                    &mut old,
                );
            }

            if step % (steps / 24) == 0 {
                let held = dict.iter().map(|(k, o)| (k.to_vec(), read_longer(o)));
                assert_eq!(held.collect::<BTreeMap<_, _>>(), model, "step {step}");
            }
        }

        if !cfg!(miri) {
            let forms = [
                "hashtable",
                "intset",
                "large list",
                "listpack",
                "small list",
                "stream",
            ];
            assert!(moved.keys().eq(&forms), "{moved:?}");
            assert!(moved.values().all(|&n| n > 50), "{moved:?}");
            assert!(passed_over > 0 && scanned > 5, "{passed_over} {scanned}");
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "slow there, and only about sizes")]
    fn what_takes_long_to_copy_is_not_moved() {
        let stream = |groups: usize, pending: u64, name: usize| {
            let mut stream = Box::new(Stream::default());

            for n in 0..groups {
                let mut group = Group::new(StreamId::MIN, None);

                for n in 0..pending {
                    group.assign(StreamId::new(1, n), &vec![b'c'; name], 1, 1);
                }

                stream.groups.insert(n.to_string().into_bytes(), group);
            }

            Value::Stream(stream)
        };
        assert!(stream(3, 20, 10).is_worth_moving());
        // Though there is no entry at all.
        assert!(!stream(1, 5000, 10).is_worth_moving());
        assert!(!stream(5000, 0, 10).is_worth_moving());
        // The pending entries share the name, which is counted once.
        assert!(stream(1, 300, 40_000).is_worth_moving());
    }
}
