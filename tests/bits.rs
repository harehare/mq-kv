//! The bit commands against a plain model, over offsets that cross bytes.

use mq_kv::command::{self, Context, Log};
use mq_kv::db::Db;
use mq_kv::resp::Reply;
use proptest::prelude::*;
use rstest::rstest;

fn run(db: &mut Db, line: &str) -> Reply {
    let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
    command::execute(&mut Context::new(db, 1, &mut Log::default()), &args)
}

proptest! {
    #[test]
    fn counts_and_positions_agree_with_looking_bit_by_bit(
        // Long runs of the same bit, so that whole bytes are alike.
        runs in prop::collection::vec((0..96_usize, 0..20_usize, any::<bool>()), 0..40),
        asked in prop::collection::vec((0..96_usize, 0..96_usize), 1..40),
    ) {
        let mut db = Db::new();
        let mut model = [false; 96];
        run(&mut db, "SETBIT b 95 0");

        for (at, len, bit) in runs {
            for (i, held) in model.iter_mut().enumerate().skip(at).take(len) {
                run(&mut db, &format!("SETBIT b {i} {}", u8::from(bit)));
                *held = bit;
            }
        }

        for (from, to) in asked {
            let part = model.get(from..=to).unwrap_or_default();
            let ones = part.iter().filter(|&&b| b).count() as i64;
            let line = format!("BITCOUNT b {from} {to} BIT");
            prop_assert_eq!(run(&mut db, &line), Reply::Int(ones), "{}", line);

            for wanted in [false, true] {
                let found = part.iter().position(|&b| b == wanted);
                let found = found.map_or(-1, |i| (from + i) as i64);
                let line = format!("BITPOS b {} {from} {to} BIT", u8::from(wanted));
                prop_assert_eq!(run(&mut db, &line), Reply::Int(found), "{}", line);
            }
        }
    }

    #[test]
    fn a_field_reads_back_what_it_was_set_to(
        width in 1..=64_u32,
        offset in 0..40_u32,
        bits in any::<i64>(),
    ) {
        // As many of the bits as it holds, with their sign.
        let value = bits >> (64 - width);
        let field = format!("i{width} {offset}");
        let reply = run(&mut Db::new(), &format!("BITFIELD f SET {field} {value} GET {field}"));
        prop_assert_eq!(reply, Reply::Array(vec![Reply::Int(0), Reply::Int(value)]));
    }
}

/// The least value: all of one bit.
#[rstest]
fn the_least_value_of_a_field_is_read_back(
    #[values(1, 7, 8, 9, 31, 32, 33, 63, 64)] width: u32,
    #[values(0, 1, 7, 13)] offset: u32,
) {
    let (least, field) = (i64::MIN >> (64 - width), format!("i{width} {offset}"));
    let reply = run(
        &mut Db::new(),
        &format!("BITFIELD f SET {field} {least} GET {field}"),
    );
    assert_eq!(reply, Reply::Array(vec![Reply::Int(0), Reply::Int(least)]));
}
