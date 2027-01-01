//! A log that may be torn or damaged.

#![no_main]

use libfuzzer_sys::fuzz_target;
use mq_kv::aof;

fuzz_target!(|data: &[u8]| {
    let path = std::env::temp_dir().join(format!("mq-kv-fuzz-{}.aof", std::process::id()));
    std::fs::write(&path, data).unwrap();
    let _ = aof::read(&path);
});
