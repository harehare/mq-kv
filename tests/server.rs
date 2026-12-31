mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::num::NonZeroUsize;
use std::time::Duration;

use mq_kv::server::{Config, Store};

fn start() -> SocketAddr {
    let listener = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || mq_kv::server::run(listener, Default::default()));
    addr
}

fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
}

fn expect(stream: &mut TcpStream, want: &[u8]) {
    let mut got = vec![0; want.len()];
    stream.read_exact(&mut got).unwrap();
    assert_eq!(String::from_utf8_lossy(&got), String::from_utf8_lossy(want));
}

#[test]
fn pipelined_commands() {
    let mut c = connect(start());
    c.write_all(
        b"PING\r\nSET k v\r\nGET k\r\nSCAN 0 MATCH k*\r\nDEL k x\r\nGET k\r\nDBSIZE\r\nNOPE\r\n",
    )
    .unwrap();
    expect(&mut c, b"+PONG\r\n+OK\r\n$1\r\nv\r\n*2\r\n$1\r\n0\r\n*1\r\n$1\r\nk\r\n:1\r\n$-1\r\n:0\r\n-ERR unknown command 'NOPE', with args beginning with: \r\n");
}

#[test]
fn large_value_and_second_client() {
    let addr = start();
    let value = vec![b'x'; 8 * 1024 * 1024];
    let mut a = connect(addr);
    write!(a, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", value.len()).unwrap();
    a.write_all(&value).unwrap();
    a.write_all(b"\r\n").unwrap();
    expect(&mut a, b"+OK\r\n");

    let mut b = connect(addr);
    b.write_all(b"GET k\r\n").unwrap();
    expect(&mut b, format!("${}\r\n", value.len()).as_bytes());
    expect(&mut b, &value);
}

#[test]
fn protocol_error_closes_connection() {
    let mut c = connect(start());
    c.write_all(b"*x\r\n").unwrap();
    let mut reply = String::new();
    c.read_to_string(&mut reply).unwrap();
    assert_eq!(reply, "-ERR Protocol error: invalid multibulk length\r\n");
}

fn start_store(config: Config) -> SocketAddr {
    let listener = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || mq_kv::server::run(listener, Store::new(config)));
    addr
}

fn line(reader: &mut BufReader<TcpStream>, command: &str) -> String {
    write!(reader.get_mut(), "{command}\r\n").unwrap();
    let mut reply = String::new();
    reader.read_line(&mut reply).unwrap();
    reply.trim_end().to_string()
}

#[test]
fn requires_the_password() {
    let addr = start_store(Config {
        password: Some("secret".into()),
        ..Config::default()
    });
    let mut c = BufReader::new(connect(addr));

    for command in ["GET k", "PING", "HELLO 2", "BGREWRITEAOF", "INFO"] {
        assert!(line(&mut c, command).starts_with("-NOAUTH"), "{command}");
    }

    assert!(line(&mut c, "AUTH nope").starts_with("-WRONGPASS"));
    assert!(line(&mut c, "AUTH admin secret").starts_with("-WRONGPASS"));
    assert_eq!(line(&mut c, "AUTH secret"), "+OK");
    assert_eq!(line(&mut c, "PING"), "+PONG");

    // One client's login does not carry over to another.
    let mut other = BufReader::new(connect(addr));
    assert!(line(&mut other, "PING").starts_with("-NOAUTH"));
    assert_eq!(line(&mut other, "HELLO 2 AUTH default secret"), "*10");
}

#[test]
fn a_full_server_refuses_writes_but_still_deletes() {
    // The test process's own memory already exceeds one byte.
    let addr = start_store(Config {
        max_memory: NonZeroUsize::new(1),
        ..Config::default()
    });
    let mut c = BufReader::new(connect(addr));
    assert!(line(&mut c, "SET k v").starts_with("-OOM"));
    assert_eq!(line(&mut c, "DEL k"), ":0");
    assert_eq!(line(&mut c, "PING"), "+PONG");
}

#[test]
fn hello_switches_the_protocol() {
    let mut c = connect(start());
    c.write_all(b"HSET h f v\r\nGET none\r\n").unwrap();
    expect(&mut c, b":1\r\n$-1\r\n");

    c.write_all(b"HELLO 3\r\n").unwrap();
    let mut lines = BufReader::new(c.try_clone().unwrap());
    let mut line = String::new();

    while line != "master\r\n" {
        line.clear();
        assert!(lines.read_line(&mut line).unwrap() > 0);
    }

    c.write_all(b"HGETALL h\r\nGET none\r\n").unwrap();
    expect(&mut c, b"%1\r\n$1\r\nf\r\n$1\r\nv\r\n_\r\n");

    // Subscribed, a RESP3 client may still run anything.
    c.write_all(b"SUBSCRIBE c\r\nPUBLISH c hi\r\n").unwrap();
    expect(&mut c, b">3\r\n$9\r\nsubscribe\r\n$1\r\nc\r\n:1\r\n");
    // Its own message comes after the reply.
    expect(
        &mut c,
        b":1\r\n>3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$2\r\nhi\r\n",
    );

    c.write_all(b"RESET\r\nHGETALL h\r\n").unwrap();
    expect(&mut c, b"+RESET\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n");
}

#[test]
fn keyspace_events_are_published() {
    let mut config = Config::default();
    assert!(!config.set_notify("KQ"));
    assert!(config.set_notify("Exe"));
    let addr = common::start(move || config);
    let (mut events, mut client) = (common::Client::new(addr), common::Client::new(addr));
    events.run("PSUBSCRIBE __key*");

    // Only expiries and evictions were asked for.
    client.run("SET k v PX 20");
    assert_eq!(events.read(), "[pmessage __key* __keyevent@0__:expired k]");

    assert_eq!(client.run("CONFIG SET notify-keyspace-events KA"), "+OK");
    client.run("RPUSH l a");
    client.run("LPOP l");

    for want in ["l rpush", "l lpop", "l del"] {
        let (key, event) = want.split_once(' ').unwrap();
        assert_eq!(
            events.read(),
            format!("[pmessage __key* __keyspace@0__:{key} {event}]")
        );
    }
}

/// Commands of any size, up to past what is read at once, with the end of the
/// stream right behind them or a little later.
#[test]
fn a_client_that_hangs_up_is_answered_and_forgotten() {
    let addr = start();
    let mut watcher = common::Client::new(addr);

    for size in [1, 100, 16 * 1024 - 28, 16 * 1024, 16 * 1024 + 1, 100_000] {
        for pause in [0, 5] {
            let value = "x".repeat(size);
            let command = format!("*2\r\n$4\r\nECHO\r\n${size}\r\n{value}\r\n");
            let mut client = connect(addr);
            client.write_all(command.as_bytes()).unwrap();
            std::thread::sleep(Duration::from_millis(pause));
            client.shutdown(Shutdown::Write).unwrap();

            let mut reply = String::new();
            client.read_to_string(&mut reply).unwrap();
            assert_eq!(reply, format!("${size}\r\n{value}\r\n"));
        }
    }

    // Nothing more to say, so only the event tells that they left.
    let mut quiet: Vec<TcpStream> = (0..20).map(|_| connect(addr)).collect();
    for client in &mut quiet {
        client.write_all(b"PING\r\n").unwrap();
    }
    drop(quiet);
    watcher.until("INFO clients", |info| {
        info.contains("connected_clients:1\r")
    });
}

/// Commands are parsed ahead, but each still sees what the ones before it did.
#[test]
fn commands_sent_together_run_one_after_another() {
    // With their keys loaded ahead, and without.
    for prefetch_from in [0, usize::MAX] {
        sent_together(start_store(Config {
            prefetch_from,
            ..Config::default()
        }));
    }
}

fn sent_together(addr: SocketAddr) {
    let mut client = connect(addr);
    let mut input = String::new();
    let mut want = String::new();

    for i in 1..=100 {
        input += "INCR n\r\nDEL gone\r\nSET gone x\r\nMULTI\r\nINCR n\r\nEXEC\r\nGET n\r\n";
        let (n, len) = (2 * i, (2 * i).to_string().len());
        want += &format!(
            ":{}\r\n:{}\r\n+OK\r\n+OK\r\n+QUEUED\r\n*1\r\n:{n}\r\n${len}\r\n{n}\r\n",
            n - 1,
            u8::from(i > 1),
        );
    }

    // In pieces that end anywhere.
    for piece in input.as_bytes().chunks(1000) {
        client.write_all(piece).unwrap();
    }
    expect(&mut client, want.as_bytes());

    // What follows a wait stays put until it ends.
    client
        .write_all(b"PING\r\nBLPOP list 0\r\nGET gone\r\nRPUSH list b\r\nLLEN list\r\n")
        .unwrap();
    expect(&mut client, b"+PONG\r\n");
    let mut other = connect(addr);
    other.write_all(b"SET gone y\r\nRPUSH list a\r\n").unwrap();
    expect(&mut other, b"+OK\r\n:1\r\n");
    expect(
        &mut client,
        b"*2\r\n$4\r\nlist\r\n$1\r\na\r\n$1\r\ny\r\n:1\r\n:1\r\n",
    );

    // Nothing after QUIT runs, nor after what is not a command.
    client.write_all(b"PING\r\nQUIT\r\nDEL gone\r\n").unwrap();
    expect(&mut client, b"+PONG\r\n+OK\r\n");
    let mut wrong = connect(addr);
    wrong.write_all(b"PING\r\n*x\r\nDEL gone\r\n").unwrap();
    expect(
        &mut wrong,
        b"+PONG\r\n-ERR Protocol error: invalid multibulk length\r\n",
    );
    other.write_all(b"EXISTS gone\r\n").unwrap();
    expect(&mut other, b":1\r\n");
}

/// A browser can be made to send this to a server on its own machine.
#[test]
fn an_http_request_runs_nothing() {
    let addr = common::start(mq_kv::server::Config::default);
    let mut client = common::Client::new(addr);
    client.run("SET kept 1");

    for request in [
        "POST / HTTP/1.1\r\nContent-Length: 10\r\n\r\nFLUSHALL\r\n",
        "GET / HTTP/1.1\r\nHost: localhost\r\n\r\nFLUSHALL\r\n",
    ] {
        let mut browser = common::Client::new(addr);
        browser.write(request.as_bytes());
        assert!(browser.closed());
    }

    assert_eq!(client.run("GET kept"), "1");
}

/// What tools that watch a server read, counted as it happens.
#[test]
fn info_counts_traffic_subscribers_and_watched_keys() {
    let addr = start();
    let (mut client, mut listener) = (common::Client::new(addr), common::Client::new(addr));
    listener.run("SUBSCRIBE news");
    client.run("WATCH a b");
    let info = client.run("INFO");
    let field = |name: &str| {
        let line = info
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'));
        line.unwrap_or_else(|| panic!("no {name} in {info}"))
            .to_string()
    };

    assert_eq!(field("pubsub_channels"), "1");
    assert_eq!(field("pubsub_clients"), "1");
    assert_eq!(field("watching_clients"), "1");
    assert_eq!(field("total_watched_keys"), "2");
    assert!(field("total_net_input_bytes").parse::<u64>().unwrap() > 30);
    assert!(field("total_net_output_bytes").parse::<u64>().unwrap() > 10);
    assert!(field("used_cpu_user").parse::<f64>().unwrap() >= 0.0);
    assert_eq!(field("run_id").len(), 40);
    assert_eq!(field("repl_backlog_active"), "0");
    assert_eq!(field("aof_rewrite_in_progress"), "0");
}
