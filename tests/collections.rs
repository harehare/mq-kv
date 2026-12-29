//! The collections against the standard library's, with random changes. Sizes and
//! lengths go over the limits of the packed forms and back.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;

use mq_kv::collections::{Set, SortedSet};
use mq_kv::db::{End, Hash};
use mq_kv::eviction::Rng;
use mq_kv::list::{List, Side};
use mq_kv::pack::Pack;
use mq_kv::text::{Str, Text};
use mq_kv::time::UnixMillis;

fn at_ms(ms: u64) -> UnixMillis {
    UnixMillis::saturating(ms)
}

struct Random(Rng);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        // The low bits of the generator are its weakest.
        ((self.0.draw() >> 16) % n as u64) as usize
    }

    /// Mostly short, at times around the lengths where the encoding changes.
    fn item(&mut self) -> Vec<u8> {
        let len = match self.below(40) {
            0 => 60 + self.below(10),
            1 => 120 + self.below(20),
            2 => self.below(6000),
            _ => self.below(12),
        };
        (0..len).map(|_| self.0.draw() as u8).collect()
    }

    /// One of `n` names, so that they repeat.
    fn name(&mut self, n: usize) -> Vec<u8> {
        match self.below(n) {
            0 => vec![b'x'; 100],
            i => format!("name{i}").into_bytes(),
        }
    }
}

fn runs(steps: usize, mut run: impl FnMut(&mut Random, usize)) {
    // The interpreter that looks for undefined behavior is slow.
    let (seeds, steps) = if cfg!(miri) {
        (3, steps / 5)
    } else {
        (30, steps)
    };

    for seed in 1..=seeds {
        run(&mut Random(Rng::seeded(seed)), steps);
    }
}

#[test]
fn a_pack_agrees_with_a_vec() {
    runs(400, |random, steps| {
        let (mut pack, mut model) = (Pack::default(), Vec::new());

        for _ in 0..steps {
            let item = random.item();
            let at = random.below(model.len() + 1);
            let position = pack.nth(at).map(|(position, _)| position);

            match (random.below(6), position) {
                (0, _) => {
                    pack.push_front(&item);
                    model.insert(0, item);
                }
                (1, _) => {
                    pack.push_back(&item);
                    model.push(item);
                }
                (2, Some(position)) => {
                    let new = pack.insert(position, &item);
                    assert_eq!(pack.nth(at), Some((new, item.as_slice())));
                    model.insert(at, item);
                }
                (3, Some(position)) => {
                    pack.replace(position, &item);
                    model[at] = item;
                }
                (_, Some(position)) => {
                    pack.remove(position);
                    model.remove(at);
                }
                _ => {}
            }

            assert_eq!(pack.len(), model.len());
            assert!(pack.iter().eq(model.iter()));
            assert!(pack.iter().rev().eq(model.iter().rev()));
        }

        let half = pack.split_half();
        assert_eq!(pack.len(), model.len() / 2);
        assert!(pack.iter().chain(half.iter()).eq(model.iter()));
    });
}

#[test]
fn a_list_agrees_with_a_deque() {
    let mut large = 0;

    runs(1500, |random, steps| {
        let (mut list, mut model) = (List::default(), VecDeque::<Vec<u8>>::new());

        for step in 0..steps {
            let item = random.item();
            let at = random.below(model.len() + 1);

            match random.below(if step < steps / 2 { 8 } else { 12 }) {
                0..=2 => {
                    list.push(Side::Left, &item);
                    model.push_front(item);
                }
                3..=4 => {
                    list.push(Side::Right, &item);
                    model.push_back(item);
                }
                5 => {
                    list.insert(at, &item);
                    model.insert(at, item);
                }
                6 => {
                    assert_eq!(list.set(at, &item), at < model.len());

                    if let Some(held) = model.get_mut(at) {
                        *held = item;
                    }
                }
                7 if random.below(100) == 0 => {
                    let take = random.below(model.len() + 1);
                    list.trim(at, take);
                    model.truncate(at + take);
                    model.drain(..at);
                }
                8..=9 => assert_eq!(list.pop(Side::Left), model.pop_front()),
                _ => assert_eq!(list.pop(Side::Right), model.pop_back()),
            }

            let at = random.below(model.len() + 1);
            let take = random.below(50);
            assert_eq!(list.len(), model.len());
            assert_eq!(list.get(at), model.get(at).map(Vec::as_slice));
            assert!(
                list.range(at, take)
                    .eq(model.iter().skip(at).take(take).map(Vec::as_slice))
            );

            if step % 50 == 0 {
                assert!(list.iter().eq(model.iter().map(Vec::as_slice)));
                assert!(list.iter().rev().eq(model.iter().rev().map(Vec::as_slice)));
            }
        }

        large += usize::from(matches!(list, List::Large(_)));
        list.trim(0, 0);
        assert!(list.is_empty() && list.iter().next().is_none());
    });

    assert!(large > 0);
}

#[test]
fn a_hash_and_a_set_agree_with_a_map() {
    runs(1500, |random, steps| {
        let names = [5, 100, 400][random.below(3)];
        let (mut hash, mut set) = (Hash::default(), Set::default());
        let mut model = BTreeMap::<Vec<u8>, (Vec<u8>, Option<UnixMillis>)>::new();

        for step in 0..steps {
            let (name, value) = (random.name(names), random.item());

            match random.below(5) {
                0 => {
                    let there = model.remove(&name).is_some();
                    assert_eq!(hash.remove(&name), there);
                    assert_eq!(set.remove(&name), there);
                }
                1 => {
                    hash.expire_at(&name, at_ms(step as u64));

                    if let Some((_, at)) = model.get_mut(&name) {
                        *at = Some(at_ms(step as u64));
                    }
                }
                _ => {
                    let new = !model.contains_key(&name);
                    assert_eq!(hash.insert(&name, &value), new);
                    assert_eq!(set.insert(&name), new);
                    model.insert(name.clone(), (value, None));
                }
            }

            let held = model.get(&name);
            assert_eq!(hash.get(&name), held.map(|(value, _)| value.as_slice()));
            assert_eq!(hash.expiry(&name), held.and_then(|(_, at)| *at));
            assert_eq!(set.contains(&name), held.is_some());
            assert_eq!((hash.len(), set.len()), (model.len(), model.len()));
        }

        let mut fields: Vec<_> = hash.iter().collect();
        fields.sort_unstable();
        assert!(
            fields
                .into_iter()
                .eq(model.iter().map(|(name, (value, _))| (&**name, &**value)))
        );
        let mut members: Vec<_> = set.iter().map(|m| m.to_vec()).collect();
        members.sort_unstable();
        assert!(members.iter().eq(model.keys()));

        let due = model.values().filter(|(_, at)| at.is_some()).count();
        assert_eq!(hash.is_volatile(), due > 0);
        assert_eq!(hash.take_expired(steps as u64).len(), due);
        assert!(!hash.is_volatile() && hash.len() == model.len() - due);
    });
}

#[test]
fn a_sorted_set_agrees_with_a_sorted_vec() {
    const SCORES: [f64; 14] = [
        0.0,
        -0.0,
        1.0,
        -1.0,
        0.5,
        127.0,
        128.0,
        -129.0,
        32768.0,
        2147483647.0,
        2147483648.0,
        -2147483649.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];

    runs(1500, |random, steps| {
        let names = [5, 100, 400][random.below(3)];
        let (mut set, mut model) = (SortedSet::default(), Vec::<(f64, Vec<u8>)>::new());

        for _ in 0..steps {
            let name = random.name(names);
            let score = match random.below(2) {
                0 => SCORES[random.below(SCORES.len())],
                _ => random.below(1000) as f64 / 4.0,
            };
            let at = model.iter().position(|(_, held)| *held == name);

            match random.below(12) {
                0..=2 => {
                    assert_eq!(set.remove(&name), at.is_some());
                    at.map(|at| model.remove(at));
                }
                3 => {
                    let count = random.below(3).min(model.len());
                    let lowest = random.below(2) == 0;
                    let end = if lowest { End::Lowest } else { End::Highest };
                    let mut gone: Vec<_> = if lowest {
                        model.drain(..count).collect()
                    } else {
                        model.drain(model.len() - count..).rev().collect()
                    };
                    let popped = set.pop(count, end).into_iter();
                    assert!(popped.eq(gone.drain(..).map(|(s, m)| (m, s))));
                }
                _ => {
                    at.map(|at| model.remove(at));
                    assert_eq!(set.insert(&name, score), at.is_none());
                    model.push((score + 0.0, name.clone()));
                    model.sort_by(|a, b| a.partial_cmp(b).unwrap());
                }
            }

            let held = model.iter().find(|(_, held)| *held == name);
            assert_eq!(set.score(&name), held.map(|(score, _)| *score));
            assert_eq!(set.len(), model.len());
            let whole = model.iter().map(|(s, m)| (&**m, *s));
            assert!(set.iter().eq(whole.clone()));
            assert!(set.iter().rev().eq(whole.clone().rev()));
            assert!(
                set.by_score(Bound::Excluded(score), Bound::Included(200.0))
                    .eq(whole.filter(|&(_, s)| s > score && s <= 200.0))
            );
        }
    });
}

#[test]
fn ranks_and_ranges_hold_while_blocks_split_and_join() {
    let (steps, seeds, checks) = if cfg!(miri) {
        (800, 1, 4)
    } else {
        (8_000, 3, 30)
    };

    for seed in 1..=seeds {
        let mut random = Random(Rng::seeded(seed));
        let (mut set, mut model) = (SortedSet::default(), BTreeMap::<Vec<u8>, f64>::new());

        for step in 0..steps {
            // Grows, then shrinks to nothing.
            let grows = step < steps / 2;
            let name = if grows || random.below(4) == 0 {
                random.name(steps)
            } else {
                let nth = random.below(model.len().max(1));
                model.keys().nth(nth).cloned().unwrap_or_default()
            };

            if random.below(8) < if grows { 7 } else { 1 } {
                // Many of the same score, so that names decide too.
                let score = random.below(steps / 8) as f64;
                assert_eq!(
                    set.insert(&name, score),
                    model.insert(name, score).is_none()
                );
            } else {
                assert_eq!(set.remove(&name), model.remove(&name).is_some());
            }

            if step % (steps / checks) != 0 && step + 1 != steps {
                continue;
            }

            let mut sorted: Vec<(&[u8], f64)> = model.iter().map(|(m, s)| (&**m, *s)).collect();
            sorted.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(b.0)));
            let copy = set.clone();
            assert!(set.iter().eq(sorted.iter().copied()));
            assert!(copy.iter().rev().eq(sorted.iter().rev().copied()));

            for _ in 0..checks {
                let (skip, take) = (random.below(sorted.len() + 2), random.below(700));
                let expected = || sorted.iter().skip(skip).take(take).copied();
                assert!(set.range(skip, take).eq(expected()));
                assert!(
                    set.range(skip, take)
                        .rev()
                        .eq(expected().collect::<Vec<_>>().into_iter().rev())
                );
                let rank = sorted.get(skip).map(|&(name, _)| set.rank(name));
                assert_eq!(rank.flatten(), rank.map(|_| skip));

                let (a, b) = (
                    random.below(steps / 8) as f64,
                    random.below(steps / 8) as f64,
                );
                let within = sorted.iter().filter(|&&(_, s)| s >= a && s < b);
                let (_, count) = set.between(Bound::Included(a), Bound::Excluded(b));
                assert_eq!(count, within.count());
            }
        }

        assert_eq!(set.rank(b"missing"), None);
    }
}

#[test]
fn a_text_agrees_with_a_vec_as_it_changes_form() {
    runs(300, |random, steps| {
        let (mut text, mut model) = (Str::default(), Vec::new());

        for _ in 0..steps {
            let item = random.item();

            match random.below(6) {
                0 => {
                    text = item.as_slice().into();
                    model = item;
                }
                1 => {
                    let len = random.below(40);
                    text.edit(|bytes| bytes.truncate(len));
                    model.truncate(len);
                }
                _ => {
                    text.edit(|bytes| bytes.extend_from_slice(&item));
                    model.extend_from_slice(&item);
                }
            }

            assert_eq!(*text, *model);
            assert_eq!(*text.clone(), *model);
            assert_eq!(*Text::<14>::from(&*model), *model);
        }
    });
}

#[test]
fn a_hash_agrees_with_a_map_as_fields_come_to_expire() {
    runs(200, |random, steps| {
        let mut hash = Hash::default();
        let mut model = std::collections::HashMap::<Vec<u8>, (Vec<u8>, Option<UnixMillis>)>::new();

        for _ in 0..steps {
            let (field, value) = (vec![b'a' + random.below(12) as u8], random.item());

            match random.below(7) {
                0 => assert_eq!(hash.remove(&field), model.remove(&field).is_some()),
                1 => {
                    hash.expire_at(&field, at_ms(10));

                    if let Some(held) = model.get_mut(&field) {
                        held.1 = Some(at_ms(10));
                    }
                }
                2 => {
                    let had = model.get_mut(&field).and_then(|held| held.1.take());
                    assert_eq!(hash.persist(&field), had.is_some());
                }
                3 if random.below(8) == 0 => {
                    let mut gone = hash.take_expired(10);
                    gone.sort_unstable();
                    let mut due: Vec<_> = model
                        .iter()
                        .filter(|(_, held)| held.1.is_some())
                        .map(|(field, _)| field.clone())
                        .collect();
                    due.sort_unstable();
                    assert_eq!(gone, due);
                    model.retain(|_, held| held.1.is_none());
                }
                _ => {
                    let new = model.insert(field.clone(), (value.clone(), None)).is_none();
                    assert_eq!(hash.insert(&field, &value), new);
                }
            }

            assert_eq!(hash.len(), model.len());
            assert_eq!(
                hash.expiry(&field),
                model.get(&field).and_then(|held| held.1)
            );
            assert_eq!(hash.get(&field), model.get(&field).map(|held| &held.0[..]));
            assert_eq!(
                hash.is_volatile(),
                model.values().any(|held| held.1.is_some())
            );
        }
    });
}
