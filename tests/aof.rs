mod common;

use std::io::Write;
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use mq_kv::aof::{self, Aof, Fsync};
use mq_kv::command::{self, Context, Log};
use mq_kv::db::{Databases, Db, DbIndex, Value};
use mq_kv::resp::Reply;
use mq_kv::stream::{Stream, StreamId};

fn temp(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("mq-kv-{}-{name}.aof", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

fn load(path: &Path) -> std::io::Result<Db> {
    // A process being started has a copy of every open file for a moment, and
    // with it the lock of a log that was closed meanwhile.
    let _alone = common::starting();
    let mut dbs = Databases::default();
    Aof::open(path, Fsync::No, &mut dbs)?;
    Ok(std::mem::take(&mut dbs[DbIndex::FIRST]))
}

fn string(db: &mut Db, key: &str) -> Option<String> {
    match db.value(key.as_bytes()) {
        Some(Value::Str(v)) => Some(String::from_utf8_lossy(v).into_owned()),
        _ => None,
    }
}

#[test]
fn drops_an_unfinished_tail() {
    let path = temp("tail");
    let whole = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
    let mut file = std::fs::File::create(&path).unwrap();
    file.write_all(whole).unwrap();
    file.write_all(b"*3\r\n$3\r\nSET\r\n$1\r").unwrap();
    let mut db = load(&path).unwrap();
    assert_eq!(string(&mut db, "k").as_deref(), Some("v"));
    assert_eq!(std::fs::read(&path).unwrap(), whole);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn zeros_that_a_power_cut_left_at_the_end_are_dropped() {
    // The length of a file may reach the disk and what was written not.
    let path = temp("zeros");
    let whole = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";

    for (tail, zeros) in [
        (&b""[..], 1),
        (b"", 100_000),
        // More than is read at a time.
        (b"", 3_000_000),
        // A command of which only the start came through, or only its length.
        (b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nab", 3),
        (b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nab", 100),
        (b"*1\r\n$5\r\nMULTI\r\n", 9000),
    ] {
        let log = [&whole[..], tail, &vec![0; zeros]].concat();
        std::fs::write(&path, &log).unwrap();
        let report = aof::check(&path).unwrap();
        assert!(report.damage.is_none(), "{report}");
        assert_eq!(
            (report.size, report.good),
            (log.len() as u64, whole.len() as u64)
        );

        let mut db = load(&path).unwrap();
        assert_eq!(string(&mut db, "k").as_deref(), Some("v"));
        assert_eq!(std::fs::read(&path).unwrap(), whole);
    }

    // Zeros with something after them are not the end of what was written.
    std::fs::write(&path, [&whole[..], &[0; 100], whole].concat()).unwrap();
    assert!(load(&path).is_err());
    assert!(aof::check(&path).unwrap().damage.is_some());
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn refuses_corruption() {
    let path = temp("corrupt");
    std::fs::write(&path, b"*1\r\n$4\r\nNOPE\r\n").unwrap();
    assert!(load(&path).is_err());
    assert_eq!(std::fs::read(&path).unwrap().len(), 14);
    std::fs::remove_file(path).unwrap();
}

/// A key that had not expired when it was written keeps its history.
#[test]
fn replay_does_not_expire_midway() {
    let path = temp("replay");
    std::fs::write(
        &path,
        b"*5\r\n$3\r\nSET\r\n$1\r\nn\r\n$1\r\n5\r\n$4\r\nPXAT\r\n$1\r\n1\r\n*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n",
    )
    .unwrap();
    let mut db = load(&path).unwrap();
    assert_eq!(string(&mut db, "n").as_deref(), Some("6"));
    assert!(db.is_expired(b"n", 2));
    std::fs::remove_file(path).unwrap();
}

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(path: &Path) -> (Server, TcpStream) {
    start_with(path, &[])
}

fn start_with(path: &Path, extra: &[&str]) -> (Server, TcpStream) {
    start_by(Command::new(env!("CARGO_BIN_EXE_mq-kv")), path, extra)
}

/// Starts a server with `command`, which takes the arguments of one.
fn start_by(mut command: Command, path: &Path, extra: &[&str]) -> (Server, TcpStream) {
    let addr = common::free_addr();
    let alone = common::starting();
    let child = command
        .args(["--aof", path.to_str().unwrap(), "--appendfsync", "always"])
        .args(extra)
        .arg(addr.to_string())
        .spawn()
        .unwrap();
    drop(alone);
    let server = Server(child);
    let started = Instant::now();

    loop {
        if let Ok(stream) = TcpStream::connect(addr) {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            return (server, stream);
        }

        assert!(
            started.elapsed() < Duration::from_secs(10),
            "server did not start"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn expect(stream: &mut TcpStream, send: &str, want: &str) {
    use std::io::Read;
    stream.write_all(send.as_bytes()).unwrap();
    let mut got = vec![0; want.len()];
    stream
        .read_exact(&mut got)
        .unwrap_or_else(|e| panic!("{send:?}: {e}"));
    assert_eq!(String::from_utf8_lossy(&got), want);
}

#[test]
fn acknowledged_writes_survive_a_kill() {
    let path = temp("kill");
    let (server, mut c) = start(&path);
    expect(
        &mut c,
        "SET k v EXAT 4000000000\r\nRPUSH l a b\r\nINCR n\r\n",
        "+OK\r\n:2\r\n:1\r\n",
    );
    drop(server);
    let (_server, mut c) = start(&path);
    expect(
        &mut c,
        // Not `TTL`, which depends on how long the restart took.
        "GET k\r\nEXPIRETIME k\r\nLRANGE l 0 -1\r\nGET n\r\n",
        "$1\r\nv\r\n:4000000000\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\n1\r\n",
    );
    std::fs::remove_file(path).unwrap();
}

/// Replies to many clients are sent after one write to the log, which has to come
/// first. Here one such write fails, and nobody may be told of what was in it.
// Limits the size of a file with the shell.
#[cfg(unix)]
#[test]
fn clients_are_only_told_what_is_in_the_log() {
    use std::io::Read;

    let path = temp("many");
    let mut limited = Command::new("sh");
    // In blocks of 512 bytes: room for about a thousand commands.
    let script = "ulimit -f 64; exec \"$0\" \"$@\"";
    limited.args(["-c", script, env!("CARGO_BIN_EXE_mq-kv")]);
    let (mut server, first) = start_by(limited, &path, &[]);
    let addr = first.peer_addr().unwrap();

    let clients: Vec<_> = (0..20)
        .map(|client| {
            std::thread::spawn(move || {
                let mut stream = TcpStream::connect(addr).unwrap();
                let mut told = 0;
                let mut reply = [0; 64];

                // Until the server is gone.
                while stream
                    .write_all(format!("INCR n{client}\r\n").as_bytes())
                    .is_ok()
                {
                    match stream.read(&mut reply) {
                        Ok(n) if n > 0 => told += 1,
                        _ => break,
                    }
                }

                told
            })
        })
        .collect();

    let told: Vec<u64> = clients.into_iter().map(|c| c.join().unwrap()).collect();
    assert!(!server.0.wait().unwrap().success());
    assert!(told.iter().all(|&n| n > 0), "{told:?}");
    let mut db = load(&path).unwrap();

    for (client, told) in told.into_iter().enumerate() {
        let kept: u64 = string(&mut db, &format!("n{client}"))
            .unwrap()
            .parse()
            .unwrap();
        // One more may have been logged, with nobody told.
        assert!(kept == told || kept == told + 1, "{kept} of {told}");
    }

    std::fs::remove_file(path).unwrap();
}

fn aof_of(db: &mut Databases, path: &Path) -> Aof {
    // As in `load`.
    let _alone = common::starting();
    Aof::open(path, Fsync::No, db).unwrap()
}

fn run(db: &mut Databases, aof: &mut Aof, line: &str) {
    let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
    let mut log = Log::recording();
    let mut ctx = Context::new(&mut db[DbIndex::FIRST], 1000, &mut log);
    let reply = command::execute(&mut ctx, &args);
    assert!(!matches!(reply, Reply::Error(_)), "{line}: {reply:?}");

    for command in log.commands() {
        aof.append(command);
    }
}

fn finish(aof: &mut Aof) {
    let started = Instant::now();

    while aof.is_rewriting() {
        aof.finish_rewrite().unwrap();
        assert!(started.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A stream's entries, counters and groups. When a consumer was last heard
/// from is not kept.
fn stream_items(stream: &Stream) -> Vec<String> {
    let log = &stream.log;
    let mut items: Vec<String> = log
        .range(StreamId::MIN, StreamId::MAX)
        .map(|(id, fields)| format!("{id} {:?}", fields.iter().collect::<Vec<_>>()))
        .collect();
    items.push(format!(
        "last {} added {} deleted {}",
        log.last_id(),
        log.added(),
        log.max_deleted()
    ));

    for (name, group) in &stream.groups {
        items.push(format!(
            "group {name:?} {} {:?} {:?}",
            group.last_delivered,
            group.entries_read,
            group.consumers().keys().collect::<Vec<_>>()
        ));
        items.extend(group.pending().iter().map(|(id, p)| format!("{id} {p:?}")));
    }

    items
}

/// Every key, value and expiry, in a comparable order.
fn dump(db: &Db) -> Vec<String> {
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    let mut out: Vec<String> = db
        .dict
        .iter()
        .map(|(key, object)| {
            let value = &object.value;

            let mut items: Vec<String> = match value {
                Value::Str(v) => vec![text(v)],
                Value::Markdown(d) => vec![d.source().to_string()],
                Value::Memory(m) => {
                    let mut notes: Vec<String> =
                        m.entries().map(|(id, e)| format!("{id} {e:?}")).collect();
                    notes.push(format!("next {}", m.next_id()));
                    notes
                }
                Value::Hash(h) => h.iter().map(|(f, v)| text(f) + "=" + &text(v)).collect(),
                Value::List(l) => l.iter().map(&text).collect(),
                Value::Set(s) => s.iter().map(|m| text(&m)).collect(),
                Value::ZSet(z) => z.iter().map(|(m, s)| format!("{}={s}", text(m))).collect(),
                Value::Stream(s) => stream_items(s),
                Value::PathHash(p) => p
                    .iter()
                    .map(|(path, hash)| {
                        let mut fields: Vec<String> =
                            hash.iter().map(|(f, v)| text(f) + "=" + &text(v)).collect();
                        fields.sort();
                        format!("{} {fields:?}", text(path))
                    })
                    .collect(),
            };

            if matches!(value, Value::Hash(_) | Value::Set(_)) {
                items.sort();
            }

            let expiry = db.expiry(key);
            format!("{} {} {items:?} {expiry:?}", text(key), value.kind().name())
        })
        .collect();
    out.sort();
    out
}

#[test]
fn rewrite_keeps_the_data_and_what_came_after() {
    let path = temp("rewrite");
    let mut db = Databases::default();
    let mut aof = aof_of(&mut db, &path);

    for i in 0..200 {
        for line in [
            "INCR n".to_string(),
            format!("RPUSH l {i}"),
            format!("HSET h f{i} {i}"),
            // One path with more fields than a command of the rewrite takes.
            format!("PHSET p /a FIELDS 1 f{i} {i}"),
            format!("PHMSET p /b/{} FIELDS 1 f {i}", i % 7),
            format!("SADD s {i}"),
            format!("ZADD z {i}.5 m{i}"),
            format!("SET k{} v", i % 3),
        ] {
            run(&mut db, &mut aof, &line);
        }
    }

    run(&mut db, &mut aof, "MD.APPEND doc log first");
    run(&mut db, &mut aof, "MD.APPEND doc log second");

    for line in [
        "MEM.ADD mem commit-style IMPORTANCE 9 TAG rule",
        "MEM.ADD mem working-on-wal TTL 1d",
        "MEM.ADD mem doomed",
        "MEM.SEARCH mem commit",
        "MEM.DEL mem 3",
    ] {
        run(&mut db, &mut aof, line);
    }

    for line in ["ZADD z inf top", "PEXPIREAT l 9000", "SET e v PXAT 8000"] {
        run(&mut db, &mut aof, line);
    }

    for line in [
        "XADD x 1-1 a 1",
        "XADD x * b 2",
        "XADD x * c 3",
        "XADD x * d 4",
        "XGROUP CREATE x g 0",
        "XGROUP CREATE x empty $ ENTRIESREAD 4",
        "XREADGROUP GROUP g alice COUNT 2 STREAMS x >",
        "XREADGROUP GROUP g bob COUNT 1 STREAMS x >",
        "XCLAIM x g bob 0 1-1",
        "XACK x g 1-1",
        "XDEL x 1-1",
        // Still pending: it must stay so.
        "XDEL x 1000-0",
        "XGROUP CREATECONSUMER x g idle",
        "XGROUP CREATE emptied g $ MKSTREAM",
        "XADD trimmed MAXLEN 0 5-5 f v",
    ] {
        run(&mut db, &mut aof, line);
    }

    run(&mut db, &mut aof, "SET gone v PXAT 500");
    aof.commit().unwrap();
    let before = aof.size();

    // Not yet committed: it must not be applied twice.
    run(&mut db, &mut aof, "INCR n");
    aof.start_rewrite(&db, 1000);
    run(&mut db, &mut aof, "INCR n");
    run(&mut db, &mut aof, "RPUSH l tail");
    finish(&mut aof);
    run(&mut db, &mut aof, "INCR n");
    aof.commit().unwrap();
    assert!(aof.size() < before, "{} !< {before}", aof.size());
    assert_eq!(aof.size(), std::fs::metadata(&path).unwrap().len());
    drop(aof);

    db[DbIndex::FIRST].remove(b"gone");
    let loaded = load(&path).unwrap();
    assert_eq!(dump(&loaded), dump(&db[DbIndex::FIRST]));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_failed_rewrite_keeps_the_old_file() {
    let path = temp("failed");
    let mut db = Databases::default();
    let mut aof = aof_of(&mut db, &path);
    run(&mut db, &mut aof, "SET k v");
    // A directory in the way of the temporary file.
    let blocker = path.canonicalize().unwrap().with_extension("aof.rewrite");
    std::fs::create_dir(&blocker).unwrap();
    aof.start_rewrite(&db, 1000);
    finish(&mut aof);
    run(&mut db, &mut aof, "SET j w");
    aof.commit().unwrap();
    drop(aof);
    std::fs::remove_dir(blocker).unwrap();
    assert_eq!(dump(&load(&path).unwrap()), dump(&db[DbIndex::FIRST]));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn server_rewrites_by_itself_and_survives_a_kill() {
    let path = temp("auto");
    let (server, mut c) = start_with(&path, &["--aof-rewrite-min-size", "2000"]);

    let mut n = 0;
    let mut increment = || {
        n += 1;
        expect(&mut c, "INCR n\r\n", &format!(":{n}\r\n"));
        n
    };

    (0..500).for_each(|_| _ = increment());
    let started = Instant::now();
    let mut last = 500;

    // Written to all along: what came in during a rewrite is in the new file,
    // which on a slow machine is much, and only more writes begin another.
    while std::fs::metadata(&path).unwrap().len() > 4000 {
        assert!(started.elapsed() < Duration::from_secs(30), "not rewritten");
        last = increment();
        std::thread::sleep(Duration::from_millis(1));
    }

    drop(server);
    let (_server, mut c) = start_with(&path, &[]);
    let value = last.to_string();
    let told = format!("${}\r\n{value}\r\n", value.len());
    expect(&mut c, "GET n\r\n", &told);
    std::fs::remove_file(path).unwrap();
}

/// Older versions added to numbers spelled as Valkey refuses them.
#[test]
fn replay_accepts_what_clients_no_longer_may() {
    let path = temp("spelling");
    let mut log = Vec::new();

    for line in ["SET n 007", "INCR n", "HSET h f +5", "HINCRBY h f 1"] {
        let args: Vec<Vec<u8>> = line.split(' ').map(|a| a.as_bytes().to_vec()).collect();
        mq_kv::resp::encode_command(&args, &mut log);
    }

    std::fs::write(&path, log).unwrap();
    let mut db = load(&path).unwrap();
    assert_eq!(string(&mut db, "n").as_deref(), Some("8"));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn a_rewrite_loads_when_the_last_id_was_lowered_below_a_trimmed_pending_entry() {
    let path = temp("lowered");
    let mut db = Databases::default();
    let mut aof = aof_of(&mut db, &path);

    for line in [
        "XADD s 1-1 a b",
        "XADD s 2-1 a b",
        "XGROUP CREATE s g 0",
        "XREADGROUP GROUP g c STREAMS s >",
        "XTRIM s MAXLEN 0",
        "XSETID s 0-0",
    ] {
        run(&mut db, &mut aof, line);
    }

    aof.commit().unwrap();
    aof.start_rewrite(&db, 1000);
    finish(&mut aof);
    drop(aof);

    assert_eq!(dump(&load(&path).unwrap()), dump(&db[DbIndex::FIRST]));
    std::fs::remove_file(path).unwrap();
}

/// What is logged must be readable: an expiry too far off would stop the next
/// start.
#[test]
fn an_expiry_too_far_off_is_refused() {
    let mut db = mq_kv::db::Db::new();
    let mut log = mq_kv::command::Log::recording();
    let far = "9223372036854775";

    for command in [
        format!("SET k v EX {far}"),
        format!("SETEX k {far} v"),
        format!("MSETEX 1 k v EX {far}"),
        format!("HSETEX h EX {far} FIELDS 1 f v"),
        format!("INCREX n EX {far}"),
        "SET k v PX 9223372036854775807".to_string(),
        "RESTORE k 9223372036854775807 x".to_string(),
    ] {
        let args: Vec<Vec<u8>> = command.split(' ').map(|a| a.into()).collect();
        let mut ctx = mq_kv::command::Context::new(&mut db, 1_000_000, &mut log);
        let reply = mq_kv::command::execute(&mut ctx, &args);
        assert!(
            matches!(reply, mq_kv::resp::Reply::Error(_)),
            "{command}: {reply:?}"
        );
    }

    assert!(log.is_empty());
}
