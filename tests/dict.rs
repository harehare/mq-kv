use std::collections::{HashMap, HashSet};

use mq_kv::dict::Dict;

/// xorshift64, so runs are reproducible.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

fn name(n: u64) -> [u8; 8] {
    n.to_be_bytes()
}

#[test]
fn agrees_with_std_hash_map() {
    let mut rng = Rng(1);
    let mut dict = Dict::new();
    let mut model = HashMap::new();
    let mut rehashing_ops = 0;

    // Alternate between filling and draining to force growth and shrinking.
    for round in 0..8 {
        let insert_share = if round % 2 == 0 { 7 } else { 1 };

        for i in 0..20_000 {
            let key = rng.below(4096);
            rehashing_ops += usize::from(dict.is_rehashing());

            match rng.below(10) {
                n if n < insert_share => {
                    assert_eq!(dict.insert(&name(key), i), model.insert(key, i))
                }
                8 => assert_eq!(dict.get(&name(key)), model.get(&key)),
                _ => assert_eq!(dict.remove(&name(key)), model.remove(&key)),
            }

            assert_eq!(dict.len(), model.len());
        }
    }

    assert!(rehashing_ops > 0);

    for (k, v) in &model {
        assert_eq!(dict.get(&name(*k)), Some(v));
    }
}

#[test]
fn shrinks_after_mass_removal() {
    let mut dict = Dict::new();

    for i in 0..10_000 {
        dict.insert(&name(i), ());
    }

    let grown = dict.capacity();

    for i in 0..10_000 {
        dict.remove(&name(i));
    }

    while dict.is_rehashing() {
        dict.rehash_step(100);
    }

    assert!(dict.is_empty());
    assert!(
        dict.capacity() < grown / 100,
        "{} of {grown}",
        dict.capacity()
    );
}

#[test]
fn scan_sees_every_stable_key_across_resizes() {
    for seed in 1..200 {
        let mut rng = Rng(seed);
        let mut dict = Dict::new();
        let stable = rng.below(300);

        for k in 0..stable {
            dict.insert(&name(k), ());
        }

        let mut seen = HashSet::new();
        let mut cursor = 0;
        let mut extra = 1000;
        let mut live = Vec::new();

        for steps in 0.. {
            assert!(steps < 100_000, "scan did not finish, seed {seed}");
            cursor = dict.scan(cursor, |k, _| {
                seen.insert(k.to_vec());
            });

            if cursor == 0 {
                break;
            }

            // Churn unrelated keys in bursts so the table grows and shrinks.
            let grow = (steps / 16) % 2 == 0;

            for _ in 0..rng.below(64) {
                if grow && live.len() < 3000 {
                    dict.insert(&name(extra), ());
                    live.push(extra);
                    extra += 1;
                } else if let Some(k) = live.pop() {
                    dict.remove(&name(k));
                }
            }
        }

        for k in 0..stable {
            assert!(seen.contains(name(k).as_slice()), "missed {k}, seed {seed}");
        }
    }
}
