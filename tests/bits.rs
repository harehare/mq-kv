//! The bit commands against a plain model, over offsets that cross bytes.

use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::eviction::Rng;
use mq_kv::resp::Reply;

fn run(db: &mut Db, line: &str) -> Reply {
    let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
    command::execute(&mut Context::new(db, 1, &mut Log::default()), &args)
}

#[test]
fn counts_and_positions_agree_with_looking_bit_by_bit() {
    let mut db = Db::new();
    let mut rng = Rng::seeded(7);
    let mut below = |n: u64| (rng.draw() >> 16) % n;
    let mut model = [false; 96];
    run(&mut db, "SETBIT b 95 0");

    for _ in 0..3000 {
        // Long runs of the same bit, so that whole bytes are alike.
        let (at, len, bit) = (below(96), below(20), below(2));

        for i in at..(at + len).min(96) {
            run(&mut db, &format!("SETBIT b {i} {bit}"));
            model[i as usize] = bit == 1;
        }

        let (from, to) = (below(96), below(96));
        let part = model.get(from as usize..=to as usize).unwrap_or_default();
        let ones = part.iter().filter(|&&b| b).count() as i64;
        assert_eq!(
            run(&mut db, &format!("BITCOUNT b {from} {to} BIT")),
            Reply::Int(ones)
        );

        for wanted in [false, true] {
            let found = part.iter().position(|&b| b == wanted);
            let found = found.map_or(-1, |i| from as i64 + i as i64);
            let line = format!("BITPOS b {} {from} {to} BIT", u8::from(wanted));
            assert_eq!(run(&mut db, &line), Reply::Int(found), "{line}");
        }
    }
}

#[test]
fn a_field_reads_back_what_it_was_set_to() {
    let mut db = Db::new();

    for width in 1..=64 {
        for offset in [0, 1, 7, 13] {
            let kind = format!("i{width}");
            // The least value: all of one bit.
            let least = if width == 64 {
                i64::MIN
            } else {
                -(1_i64 << (width - 1))
            };
            let line = format!(
                "BITFIELD f{width}-{offset} SET {kind} {offset} {least} GET {kind} {offset}"
            );
            assert_eq!(
                run(&mut db, &line),
                Reply::Array(vec![Reply::Int(0), Reply::Int(least)]),
                "{line}"
            );
        }
    }
}
