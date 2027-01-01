//! What a client sends: read whole, and as it arrives in parts.

#![no_main]

use libfuzzer_sys::fuzz_target;
use mq_kv::resp::{self, BulkLimit, Partial};

fuzz_target!(|data: &[u8]| {
    let Some((&step, data)) = data.split_first() else {
        return;
    };
    let limit = BulkLimit::new(1 << 20).unwrap();
    let whole = resp::parse_within(data, limit);

    if let Ok(Some((_, used))) = &whole {
        assert!(*used <= data.len() && *used > 0);
    }

    // The first command reads the same however it is cut up.
    let mut partial = Partial::default();
    let step = usize::from(step).max(1);
    let mut end = 0;

    loop {
        end = (end + step).min(data.len());
        let part = partial.parse(&data[..end], limit);

        match part {
            Ok(None) if end < data.len() => {}
            Ok(part) => {
                assert_eq!(Ok(part), whole.as_ref().map(Clone::clone).map_err(|_| ()));
                break;
            }
            Err(_) => break,
        }
    }
});
