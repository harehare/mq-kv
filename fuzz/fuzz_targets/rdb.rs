//! A dump of Valkey or Redis that may be damaged or made to harm.

#![no_main]

use libfuzzer_sys::fuzz_target;
use mq_kv::rdb;

fuzz_target!(|data: &[u8]| {
    // The header is given, and no checksum, so that it is the rest that is read.
    let mut file = b"VALKEY080".to_vec();
    file.extend_from_slice(data);
    file.extend_from_slice(&[0; 8]);
    let _ = rdb::load(&file, 1_000);
});
