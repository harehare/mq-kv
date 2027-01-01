use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use mq_kv::server::{Config, Store};
use mq_kv::transport::{tls_client_config, tls_config};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};

struct Pki {
    ca: CertificateDer<'static>,
    client: (CertificateDer<'static>, PrivateKeyDer<'static>),
    dir: PathBuf,
}

fn pki(name: &str) -> Pki {
    let ca_key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(params, ca_key);
    let leaf = |names: &str| {
        let key = KeyPair::generate().unwrap();
        let params = CertificateParams::new(vec![names.to_string()]).unwrap();
        (params.signed_by(&key, &issuer).unwrap(), key)
    };
    let (server, server_key) = leaf("localhost");
    let (client, client_key) = leaf("client");

    let dir = std::env::temp_dir().join(format!("mq-kv-tls-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("ca.pem"), ca.pem()).unwrap();
    std::fs::write(dir.join("cert.pem"), server.pem()).unwrap();
    std::fs::write(dir.join("key.pem"), server_key.serialize_pem()).unwrap();
    Pki {
        ca: ca.der().clone(),
        client: (
            client.der().clone(),
            PrivatePkcs8KeyDer::from(client_key.serialize_der()).into(),
        ),
        dir,
    }
}

fn start(pki: &Pki, require_client: bool) -> SocketAddr {
    start_with(pki, require_client, NonZeroUsize::MIN)
}

fn start_with(pki: &Pki, require_client: bool, io_threads: NonZeroUsize) -> SocketAddr {
    let ca = pki.dir.join("ca.pem");
    let tls = tls_config(
        &pki.dir.join("cert.pem"),
        &pki.dir.join("key.pem"),
        require_client.then_some(ca.as_path()),
    )
    .unwrap();
    let listener = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Config {
        tls: Some(tls),
        io_threads,
        ..Config::default()
    };
    std::thread::spawn(move || mq_kv::server::run(listener, Store::new(config)));
    addr
}

fn connect(
    addr: SocketAddr,
    pki: &Pki,
    with_certificate: bool,
) -> StreamOwned<ClientConnection, TcpStream> {
    let mut roots = RootCertStore::empty();
    roots.add(pki.ca.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    let config = if with_certificate {
        builder
            .with_client_auth_cert(vec![pki.client.0.clone()], pki.client.1.clone_key())
            .unwrap()
    } else {
        builder.with_no_client_auth()
    };

    let name = ServerName::try_from("localhost").unwrap();
    let socket = TcpStream::connect(addr).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    StreamOwned::new(
        ClientConnection::new(Arc::new(config), name).unwrap(),
        socket,
    )
}

fn expect<S: Read>(stream: &mut S, want: &[u8]) {
    let mut got = vec![0; want.len()];
    stream.read_exact(&mut got).unwrap();
    assert!(
        got == want,
        "{:?}",
        String::from_utf8_lossy(&got[..got.len().min(80)])
    );
}

#[test]
fn large_values_and_pipelines_over_tls() {
    let pki = pki("large");
    let mut c = connect(start(&pki, false), &pki, false);
    let value = vec![b'x'; 8 * 1024 * 1024];
    write!(c, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", value.len()).unwrap();
    c.write_all(&value).unwrap();
    c.write_all(b"\r\n").unwrap();
    expect(&mut c, b"+OK\r\n");

    // Far more than the socket and TLS buffers hold, read only afterwards.
    c.write_all(b"GET k\r\nGET k\r\nPING\r\n").unwrap();
    std::thread::sleep(Duration::from_millis(200));

    for _ in 0..2 {
        expect(&mut c, format!("${}\r\n", value.len()).as_bytes());
        expect(&mut c, &value);
        expect(&mut c, b"\r\n");
    }

    expect(&mut c, b"+PONG\r\n");
    std::fs::remove_dir_all(&pki.dir).unwrap();
}

#[test]
fn many_clients_over_tls_with_threads_for_it() {
    let pki = pki("threads");
    let addr = start_with(&pki, false, NonZeroUsize::new(4).unwrap());
    let mut clients: Vec<_> = (0..24).map(|_| connect(addr, &pki, false)).collect();
    // More than one TLS record, and than is read at once.
    let values: Vec<String> = (b'a'..b'a' + 24)
        .map(|letter| String::from(letter as char).repeat(100_000))
        .collect();

    for round in 0..5 {
        // All have asked before any reads, so that they are served together.
        for (number, client) in clients.iter_mut().enumerate() {
            let value = &values[(number + round) % values.len()];
            let key = format!("k{number:02}");
            write!(
                client,
                "*3\r\n$3\r\nSET\r\n$3\r\n{key}\r\n$100000\r\n{value}\r\nGET {key}\r\nPING\r\n"
            )
            .unwrap();
        }

        for (number, client) in clients.iter_mut().enumerate() {
            let value = &values[(number + round) % values.len()];
            let want = format!("+OK\r\n$100000\r\n{value}\r\n+PONG\r\n");
            expect(client, want.as_bytes());
        }
    }

    std::fs::remove_dir_all(&pki.dir).unwrap();
}

#[test]
fn plaintext_is_refused() {
    let pki = pki("plain");
    let addr = start(&pki, false);
    let mut plain = TcpStream::connect(addr).unwrap();
    plain
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    plain.write_all(b"PING\r\n").unwrap();
    let mut reply = Vec::new();
    // Either a TLS alert and a close, or a reset.
    let _ = plain.read_to_end(&mut reply);
    assert!(!reply.windows(4).any(|w| w == b"PONG"));
    let mut c = connect(addr, &pki, false);
    c.write_all(b"PING\r\n").unwrap();
    expect(&mut c, b"+PONG\r\n");
    std::fs::remove_dir_all(&pki.dir).unwrap();
}

#[test]
fn client_certificates_can_be_required() {
    let pki = pki("mutual");
    let addr = start(&pki, true);
    let mut with = connect(addr, &pki, true);
    with.write_all(b"PING\r\n").unwrap();
    expect(&mut with, b"+PONG\r\n");

    let mut without = connect(addr, &pki, false);
    let mut reply = [0; 7];
    let refused = without
        .write_all(b"PING\r\n")
        .and_then(|()| without.read_exact(&mut reply));
    assert!(refused.is_err());
    std::fs::remove_dir_all(&pki.dir).unwrap();
}

#[test]
fn keys_move_over_tls() {
    let pki = pki("migrate");
    let target = start(&pki, true);
    let ca = pki.dir.join("ca.pem");
    let (cert, key) = (pki.dir.join("cert.pem"), pki.dir.join("key.pem"));
    let run = |with_certificate: bool| {
        let identity = with_certificate.then_some((cert.as_path(), key.as_path()));
        let tls = tls_client_config(&ca, identity).unwrap();
        let listener = mio::net::TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut config = Config::default();
        config.primary.tls = Some(tls);
        std::thread::spawn(move || mq_kv::server::run(listener, Store::new(config)));
        let mut c = TcpStream::connect(addr).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        c.write_all(b"SET k v\r\n").unwrap();
        expect(&mut c, b"+OK\r\n");
        c
    };
    let port = target.port();

    // Neither without the certificate it asks for, nor by a name that its own
    // one does not have.
    for (with_certificate, host) in [(false, "localhost"), (true, "127.0.0.1")] {
        let mut c = run(with_certificate);
        write!(c, "MIGRATE {host} {port} k 0 5000\r\nEXISTS k\r\n").unwrap();
        expect(&mut c, b"-IOERR ");
        let mut rest = Vec::new();

        while !rest.ends_with(b":1\r\n") {
            let mut byte = [0];
            c.read_exact(&mut byte).unwrap();
            rest.push(byte[0]);
        }
    }

    let mut c = run(true);
    write!(c, "MIGRATE localhost {port} k 0 5000\r\nEXISTS k\r\n").unwrap();
    expect(&mut c, b"+OK\r\n:0\r\n");
    let mut there = connect(target, &pki, true);
    there.write_all(b"GET k\r\n").unwrap();
    expect(&mut there, b"$1\r\nv\r\n");
    std::fs::remove_dir_all(&pki.dir).unwrap();
}
