//! Data commands, one a line with its words between spaces, and then what they
//! left, written as a dump and read back.

#![no_main]

use libfuzzer_sys::fuzz_target;
use mq_kv::command::table::{self, Category, Command, MarkdownCmd};
use mq_kv::command::{Log, run_in};
use mq_kv::db::{Databases, DbIndex};
use mq_kv::rdb;

/// A time that expiries can be before or after.
const NOW: u64 = 1_800_000_000_000;

fuzz_target!(|data: &[u8]| {
    let mut dbs = Databases::default();
    let mut log = Log::default();

    for line in data.split(|&b| b == b'\n').take(64) {
        let args: Vec<Vec<u8>> = line
            .split(|&b| b == b' ')
            .map(<[u8]>::to_vec)
            .collect();
        let Some(spec) = table::classify(&args) else {
            continue;
        };
        // mq programs are not bounded in memory, which is known.
        let skipped = matches!(
            spec.command,
            Command::Server(_)
                | Command::PubSub(_)
                | Command::Transaction(_)
                | Command::Connection(_)
                | Command::Markdown(MarkdownCmd::Query)
        );

        if skipped
            || !matches!(spec.category, Category::Read | Category::Write)
            || !spec.accepts(args.len())
        {
            continue;
        }

        run_in(&mut dbs, DbIndex::FIRST, NOW, &mut log, spec.command, &args);
    }

    let (file, dumped) = rdb::dump(&dbs, NOW);
    let (_, loaded) = rdb::load(&file, NOW).expect("what was written is read");
    assert_eq!(loaded.keys, dumped.keys);
});
