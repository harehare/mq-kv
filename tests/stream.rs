//! Streams and consumer groups, and that replaying what a command logs gives the
//! same data as running it did.

use std::collections::BTreeMap;

use mq_kv::command::{self, Context, Log};
use mq_kv::db::{Db, Value};
use mq_kv::eviction::Rng;
use mq_kv::resp::Reply;
use mq_kv::stream::{EntryLog, Stream, StreamId, Trim};

/// A database, and another that only gets what the first logs.
#[derive(Default)]
struct Pair {
    db: Db,
    replayed: Db,
    now: u64,
}

impl Pair {
    fn run(&mut self, line: &str) -> Reply {
        let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
        let mut log = Log::recording();
        let reply = command::execute(&mut Context::new(&mut self.db, self.now, &mut log), &args);

        for command in log.take() {
            let mut none = Log::default();
            // Replaying has no clock.
            let reply = command::execute(
                &mut Context::new(&mut self.replayed, 0, &mut none),
                &command.args,
            );
            assert!(!matches!(reply, Reply::Error(_)), "{command:?}: {reply:?}");
        }

        reply
    }

    fn assert_same(&self, key: &str) {
        let (a, b) = (stream(&self.db, key), stream(&self.replayed, key));
        assert_eq!(shape(a), shape(b));
    }
}

fn stream<'a>(db: &'a Db, key: &str) -> &'a Stream {
    match db.value(key.as_bytes()) {
        Some(Value::Stream(stream)) => stream,
        _ => panic!("{key} is not a stream"),
    }
}

fn shape(stream: &Stream) -> String {
    let log = &stream.log;
    let entries: Vec<_> = log.range(StreamId::MIN, StreamId::MAX).collect();
    let groups: Vec<_> = stream
        .groups
        .iter()
        .map(|(name, g)| {
            let consumers: Vec<_> = g
                .consumers()
                .iter()
                .map(|(name, c)| (name, c.pending()))
                .collect();
            (
                name,
                g.last_delivered,
                g.entries_read,
                g.pending(),
                consumers,
            )
        })
        .collect();
    format!(
        "{entries:?} {} {} {} {groups:?}",
        log.last_id(),
        log.added(),
        log.max_deleted()
    )
}

fn text(reply: &Reply) -> String {
    match reply {
        Reply::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
        Reply::Int(n) => n.to_string(),
        Reply::Error(e) => e.to_string(),
        Reply::Null | Reply::NullArray => "nil".into(),
        Reply::Simple(s) => s.to_string(),
        Reply::Status(s) => s.clone(),
        Reply::Array(items) | Reply::Map(items) => {
            let items: Vec<_> = items.iter().map(text).collect();
            format!("[{}]", items.join(" "))
        }
        other => format!("{other:?}"),
    }
}

#[test]
fn ids_go_up_whatever_the_clock_does() {
    let mut pair = Pair {
        now: 100,
        ..Pair::default()
    };
    assert_eq!(text(&pair.run("XADD s * f v")), "100-0");
    assert_eq!(text(&pair.run("XADD s * f v")), "100-1");
    pair.now = 50;
    assert_eq!(text(&pair.run("XADD s * f v")), "100-2");
    assert!(text(&pair.run("XADD s 100-2 f v")).starts_with("ERR"));
    assert_eq!(text(&pair.run("XADD s 100-* f v")), "100-3");
    assert_eq!(text(&pair.run("XADD s MAXLEN 2 200-* f v")), "200-0");
    assert_eq!(text(&pair.run("XLEN s")), "2");
    pair.assert_same("s");
    assert_eq!(text(&pair.run("XADD none NOMKSTREAM * f v")), "nil");
    assert!(pair.db.value(b"none").is_none());
}

#[test]
fn replaying_the_log_of_a_group_gives_the_same_group() {
    let mut pair = Pair {
        now: 1000,
        ..Pair::default()
    };

    for i in 1..=20 {
        pair.run(&format!("XADD s {i}-0 n {i}"));
    }

    for line in [
        "XGROUP CREATE s g 0",
        "XREADGROUP GROUP g alice COUNT 5 STREAMS s >",
        "XREADGROUP GROUP g bob COUNT 5 STREAMS s >",
        "XREADGROUP GROUP g carol NOACK COUNT 3 STREAMS s >",
        "XACK s g 1-0 2-0 99-0",
        "XDEL s 3-0 7-0",
        "XREADGROUP GROUP g alice STREAMS s 0",
        "XCLAIM s g carol 0 3-0 4-0 5-0",
        "XCLAIM s g carol 0 15-0 FORCE",
        "XAUTOCLAIM s g dave 0 0 COUNT 3",
        "XGROUP DELCONSUMER s g bob",
        "XGROUP SETID s g 10-0",
        "XREADGROUP GROUP g erin COUNT 2 STREAMS s >",
        "XTRIM s MINID 9",
        "XSETID s 500-0 ENTRIESADDED 90 MAXDELETEDID 7-0",
    ] {
        let reply = pair.run(line);
        assert!(!matches!(reply, Reply::Error(_)), "{line}: {reply:?}");
        pair.assert_same("s");
        pair.now += 10;
    }

    assert_eq!(
        text(&pair.run("XREADGROUP GROUP none a STREAMS s >")),
        "NOGROUP No such key 's' or consumer group 'none' in XREADGROUP with GROUP option"
    );
}

#[test]
fn a_stream_stays_when_emptied() {
    let mut pair = Pair::default();
    pair.run("XADD s 1-1 f v");
    pair.run("XDEL s 1-1");
    assert_eq!(text(&pair.run("TYPE s")), "stream");
    assert_eq!(text(&pair.run("XLEN s")), "0");
    pair.assert_same("s");
}

/// Names and values in turn.
type Parts = Vec<Vec<u8>>;

fn parts(fields: mq_kv::stream::Fields) -> Parts {
    fields.iter().map(<[u8]>::to_vec).collect()
}

#[test]
fn a_log_agrees_with_a_map_as_entries_are_packed_and_removed() {
    let (seeds, steps) = if cfg!(miri) { (2, 300) } else { (20, 3000) };

    for seed in 1..=seeds {
        let mut rng = Rng::seeded(seed);
        let mut below = move |n: u64| (rng.draw() >> 16) % n;
        let mut log = EntryLog::default();
        let mut model: BTreeMap<StreamId, Parts> = BTreeMap::new();
        let mut last = StreamId::MIN;

        for _ in 0..steps {
            // An ID near those there are, present or not.
            let near = StreamId::new(below(last.ms + 2), below(3));

            match below(20) {
                0 => assert_eq!(log.delete(near), model.remove(&near).is_some()),
                1 if below(10) == 0 => {
                    let keep = below(model.len() as u64 + 2);
                    let cut = model.len().saturating_sub(keep as usize);
                    assert_eq!(log.trim(Trim::MaxLen(keep)), cut);
                    (0..cut).for_each(|_| _ = model.pop_first());
                }
                2 if below(10) == 0 => {
                    let cut = model.keys().filter(|&&id| id < near).count();
                    assert_eq!(log.trim(Trim::MinId(near)), cut);
                    model.retain(|&id, _| id >= near);
                }
                _ => {
                    last = if below(3) == 0 {
                        StreamId::new(last.ms, last.seq + 1)
                    } else {
                        StreamId::new(last.ms + 1 + below(300), below(2))
                    };
                    // Mostly the same names; at times a value that fills a node.
                    let long = if below(200) == 0 { 5000 } else { 0 };
                    let mut entry: Parts = vec![b"a".to_vec(), vec![b'v'; long]];

                    match below(8) {
                        0 => entry = vec![b"b".to_vec(), below(1000).to_string().into()],
                        1 => entry.extend([b"b".to_vec(), vec![b'w'; below(200) as usize]]),
                        _ => {}
                    }

                    assert!(log.append(last, entry.iter().map(Vec::as_slice)));
                    model.insert(last, entry);
                }
            }

            assert_eq!(log.len(), model.len());
            assert_eq!(log.get(near).map(parts), model.get(&near).cloned());

            let other = StreamId::new(near.ms + below(2000), 2);
            let wanted: Vec<_> = model
                .range(near..=other)
                .take(5)
                .map(|(&id, e)| (id, e.clone()))
                .collect();
            let got = log.range(near, other).take(5);
            assert_eq!(
                got.map(|(id, f)| (id, parts(f))).collect::<Vec<_>>(),
                wanted
            );

            let wanted: Vec<_> = model.range(near..=other).rev().take(5).collect();
            let got: Vec<_> = log.range_back(near, other).take(5).collect();
            assert_eq!(got.len(), wanted.len());
            let same = got.into_iter().zip(wanted);
            same.for_each(|((id, f), (&want, e))| assert_eq!((id, &parts(f)), (want, e)));

            let next = model.range(near..).map(|(&id, _)| id).find(|&id| id > near);
            assert_eq!(log.after(near).next().map(|(id, _)| id), next);
        }

        let all = log.range(StreamId::MIN, StreamId::MAX);
        let all: BTreeMap<_, _> = all.map(|(id, f)| (id, parts(f))).collect();
        assert_eq!(all, model);
    }
}

/// Whatever is logged must be accepted when it is read back, or the server
/// would not start.
#[test]
fn counts_at_their_limit_are_still_read_back() {
    let mut pair = Pair {
        now: 1000,
        ..Pair::default()
    };
    let max = i64::MAX;

    for line in [
        "XADD s 1-0 f v".to_string(),
        "XADD s 2-0 f v".to_string(),
        "XGROUP CREATE s g 0".to_string(),
        format!("XGROUP CREATE s full 0 ENTRIESREAD {max}"),
        "XREADGROUP GROUP full c STREAMS s >".to_string(),
        "XREADGROUP GROUP g c STREAMS s >".to_string(),
        format!("XCLAIM s g c 0 1-0 RETRYCOUNT {max}"),
        "XREADGROUP GROUP g c STREAMS s 0".to_string(),
        "XAUTOCLAIM s g d 0 0".to_string(),
        "XCLAIM s g c 0 1-0".to_string(),
        format!("XSETID s 2-0 ENTRIESADDED {max}"),
        "XADD s 3-0 f v".to_string(),
    ] {
        // `Pair::run` fails if the other database refuses what was logged.
        let reply = pair.run(&line);
        assert!(!matches!(reply, Reply::Error(_)), "{line}: {reply:?}");
        pair.assert_same("s");
    }

    assert_eq!(stream(&pair.db, "s").log.added(), max.unsigned_abs());
}

#[test]
fn deleting_by_reference_is_logged_as_what_it_did() {
    let mut pair = Pair {
        now: 1000,
        ..Pair::default()
    };

    for line in [
        "XADD s 1-0 f v",
        "XADD s 2-0 f v",
        "XADD s 3-0 f v",
        "XADD s 4-0 f v",
        "XGROUP CREATE s a 0",
        "XGROUP CREATE s b 0",
        "XREADGROUP GROUP a c COUNT 3 STREAMS s >",
        "XREADGROUP GROUP b c COUNT 2 STREAMS s >",
        "XDELEX s ACKED IDS 2 1-0 4-0",
        "XDELEX s KEEPREF IDS 1 1-0",
        "XDELEX s DELREF IDS 2 2-0 9-9",
        "XACKDEL s a IDS 2 3-0 9-9",
        "XACKDEL s b ACKED IDS 1 1-0",
    ] {
        let reply = pair.run(line);
        assert!(!matches!(reply, Reply::Error(_)), "{line}: {reply:?}");
        pair.assert_same("s");
    }
}

#[test]
fn a_read_takes_over_what_has_waited_long_and_then_reads_on() {
    let mut pair = Pair {
        now: 1000,
        ..Pair::default()
    };

    for line in [
        "XGROUP CREATE s g 0 MKSTREAM",
        "XADD s 1-0 n 1",
        "XADD s 2-0 n 2",
        "XADD s 3-0 n 3",
        "XREADGROUP GROUP g a COUNT 3 STREAMS s >",
    ] {
        pair.run(line);
    }

    // 2-0 has now waited the longest, then 1-0 and 3-0 alike.
    pair.now = 1100;
    pair.run("XCLAIM s g a 0 1-0 3-0");
    pair.now = 1200;
    pair.run("XADD s 4-0 n 4");
    pair.run("XADD s 5-0 n 5");

    // Not yet long enough for any: only what is new, told as such.
    let reply = pair.run("XREADGROUP GROUP g b COUNT 1 CLAIM 500 STREAMS s >");
    assert_eq!(ids_and_counts(&reply), [("4-0".into(), 0, 0)]);
    pair.assert_same("s");

    // The longest waiting first, then new ones, `COUNT` for both together.
    let reply = pair.run("XREADGROUP GROUP g b COUNT 3 CLAIM 100 STREAMS s >");
    let wanted = [("2-0", 200, 1), ("1-0", 100, 2), ("3-0", 100, 2)];
    assert_eq!(
        ids_and_counts(&reply),
        wanted.map(|(id, idle, n)| (id.to_string(), idle, n))
    );
    pair.assert_same("s");

    // A deleted one is passed over and stays pending; one's own can be taken.
    pair.run("XDEL s 2-0");
    pair.now = 1300;
    let reply = pair.run("XREADGROUP GROUP g b CLAIM 0 NOACK STREAMS s >");
    let ids: Vec<_> = ids_and_counts(&reply).into_iter().map(|e| e.0).collect();
    assert_eq!(ids, ["1-0", "3-0", "4-0", "5-0"]);
    let held = text(&pair.run("XPENDING s g"));
    assert!(held.contains('4'), "{held}");
    pair.assert_same("s");

    // History is as without `CLAIM`.
    let reply = pair.run("XREADGROUP GROUP g a CLAIM 0 STREAMS s 0");
    assert!(!text(&reply).contains(":"), "{reply:?}");

    for (line, why) in [
        (
            "XREADGROUP GROUP g a CLAIM -1 STREAMS s >",
            "must be a positive",
        ),
        ("XREADGROUP GROUP g a CLAIM x STREAMS s >", "not an integer"),
        ("XREAD CLAIM 1 STREAMS s 0", "only supported by XREADGROUP"),
    ] {
        let reply = text(&pair.run(line));
        assert!(reply.contains(why), "{line}: {reply}");
    }
}

/// The ID, waiting time and times given out of each entry of a `CLAIM` reply.
fn ids_and_counts(reply: &Reply) -> Vec<(String, i64, i64)> {
    let Reply::Array(streams) = reply else {
        panic!("{reply:?}");
    };
    let Reply::Array(stream) = &streams[0] else {
        panic!("{reply:?}");
    };
    let Reply::Array(entries) = &stream[1] else {
        panic!("{reply:?}");
    };

    entries
        .iter()
        .map(|entry| match entry {
            Reply::Array(e) => match e.as_slice() {
                [id, _, Reply::Int(idle), Reply::Int(count)] => (text(id), *idle, *count),
                _ => panic!("{entry:?}"),
            },
            _ => panic!("{entry:?}"),
        })
        .collect()
}

fn bulk(reply: &Reply) -> String {
    match reply {
        Reply::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
        other => panic!("{other:?}"),
    }
}

fn records(db: &Db) -> Vec<String> {
    let dedup = stream(db, "s").dedup.as_ref().expect("idempotent IDs");
    let mut records: Vec<String> = dedup.records().map(|r| format!("{r:?}")).collect();
    records.sort();
    records.push(format!("{:?}", dedup.config()));
    records
}

#[test]
fn what_a_producer_sends_twice_is_added_once() {
    let mut pair = Pair {
        now: 1_000,
        ..Pair::default()
    };
    let first = bulk(&pair.run("XADD s IDMP p1 m1 * a 1"));
    // Whatever it holds this time, and with nothing trimmed away for it.
    assert_eq!(bulk(&pair.run("XADD s IDMP p1 m1 MAXLEN 0 * a 2")), first);
    assert_ne!(bulk(&pair.run("XADD s IDMP p2 m1 * a 1")), first);
    let auto = bulk(&pair.run("XADD s IDMPAUTO p1 * a 1 b 2"));
    assert_eq!(bulk(&pair.run("XADD s IDMPAUTO p1 * a 1 b 2")), auto);
    assert_ne!(bulk(&pair.run("XADD s IDMPAUTO p1 * a 1b 2 c")), auto);
    assert_eq!(stream(&pair.db, "s").log.len(), 4);
    // Trimming the entry away does not forget what added it.
    pair.run("XTRIM s MAXLEN 0");
    assert_eq!(bulk(&pair.run("XADD s IDMP p1 m1 * a 1")), first);
    pair.assert_same("s");
    assert_eq!(records(&pair.db), records(&pair.replayed));

    pair.now += 100_000;
    assert_ne!(bulk(&pair.run("XADD s IDMP p1 m1 * a 1")), first);
}

#[test]
fn idempotent_ids_are_checked_and_configured() {
    let mut pair = Pair {
        now: 1_000,
        ..Pair::default()
    };
    let error = |reply: Reply| match reply {
        Reply::Error(e) => e,
        other => panic!("{other:?}"),
    };
    assert!(error(pair.run("XADD s IDMP p m 5-5 a 1")).contains("auto-generated"));
    assert!(error(pair.run("XCFGSET s IDMP-MAXSIZE 1")).contains("no such key"));
    pair.run("XADD s IDMP p m1 * a 1");
    assert!(error(pair.run("XCFGSET s IDMP-MAXSIZE 0")).contains("invalid maxsize"));
    assert!(error(pair.run("XCFGSET s IDMP-DURATION 86401")).contains("invalid duration"));
    assert!(error(pair.run("XCFGSET s IDMP-DURATION")).contains("syntax"));
    let first = bulk(&pair.run("XADD s IDMP p m1 * a 1"));

    // Setting it forgets what was seen, and keeps what was not named.
    pair.run("XCFGSET s IDMP-MAXSIZE 1");
    assert_ne!(bulk(&pair.run("XADD s IDMP p m1 * a 1")), first);
    let second = bulk(&pair.run("XADD s IDMP p m2 * a 1"));
    assert_ne!(bulk(&pair.run("XADD s IDMP p m1 * a 1")), second);
    let config = stream(&pair.db, "s").dedup.as_ref().unwrap().config();
    assert_eq!((config.duration_s, config.max_size), (100, 1));
    pair.assert_same("s");
    assert_eq!(records(&pair.db), records(&pair.replayed));
}
