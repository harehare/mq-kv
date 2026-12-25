use std::collections::{HashMap, HashSet};

use mq_kv::keyspace::Keyspace;

fn key(i: u32) -> Vec<u8> {
    // A third of the keys share one slot, so that its table resizes too.
    if i.is_multiple_of(3) {
        format!("{{tag}}{i}").into_bytes()
    } else {
        format!("k{i}").into_bytes()
    }
}

#[test]
fn agrees_with_std_hash_map() {
    let mut space = Keyspace::default();
    let mut model = HashMap::new();

    for i in 0..30_000u32 {
        let k = key(i.wrapping_mul(2_654_435_761) % 500);

        if (i / 2000) % 2 == 0 && i % 4 != 0 {
            assert_eq!(space.insert(&k, i), model.insert(k, i));
        } else {
            assert_eq!(space.remove(&k), model.remove(&k));
        }

        assert_eq!(space.len(), model.len());
        // Has no effect, on whatever is there or is not.
        space.prefetch(&[&key(i % 500), &key(i % 7), b""]);
    }

    for (k, v) in &model {
        assert_eq!(space.peek(k), Some(v));
    }
}

#[test]
fn scan_sees_every_stable_key_while_slots_come_and_go() {
    let mut space = Keyspace::default();

    for i in 0..300 {
        space.insert(&key(i), ());
    }

    let mut seen = HashSet::new();
    let (mut cursor, mut extra) = (0, 1000u32);

    for step in 0.. {
        assert!(step < 100_000, "scan did not finish");
        cursor = space.scan(cursor, |k, _| {
            seen.insert(k.to_vec());
        });

        if cursor == 0 {
            break;
        }

        if step % 64 < 32 {
            space.insert(&key(extra), ());
            extra += 1;
        } else if extra > 1000 {
            extra -= 1;
            space.remove(&key(extra));
        }
    }

    for i in 0..300 {
        assert!(seen.contains(&key(i)), "missed {i}");
    }
}
