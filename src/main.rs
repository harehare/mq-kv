use std::io;
use std::net::ToSocketAddrs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use mq_kv::acl::Acl;
use mq_kv::aof::{self, Aof, AutoRewrite, Fix, Fsync};
use mq_kv::config_file;
use mq_kv::eviction::{self, Policy};
use mq_kv::server::{self, Config, Store, parse_bytes};
use mq_kv::transport::{tls_client_config, tls_config};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

const USAGE: &str = "usage: mq-kv [FILE] [options] [ADDR]
FILE is a configuration file with a setting on each line, such as `maxmemory 1gb`.
It takes the options below without their dashes and the names of CONFIG SET, which
are options too. Options given here win over the file.
persistence  --aof PATH  --appendfsync always|everysec|no
             --aof-rewrite-min-size BYTES  --aof-rewrite-percentage N
             --check-aof FILE [--fix cut|keep], instead of starting a server
backup       --backup-dir DIR  --backup-every SECONDS  --backup-keep N
limits       --maxmemory BYTES[kb|mb|gb]  --maxmemory-policy NAME
             --maxmemory-samples N  --activedefrag yes|no
             --maxclients N  --timeout SECONDS
             --slowlog-log-slower-than MICROS  --slowlog-max-len N
events       --notify-keyspace-events FLAGS
migration    --import-rdb FILE, to fill an empty server from a dump of Valkey or Redis
access       --requirepass PASSWORD  --aclfile PATH  --protected-mode yes|no
             --tls-cert FILE  --tls-key FILE  --tls-ca-cert FILE
replication  --replicaof HOST PORT  --primaryuser NAME  --primaryauth PASSWORD
             --repl-tls-ca FILE
             --min-replicas-to-write N  --min-replicas-max-lag SECONDS
             --sync-replicas N  --sync-timeout MILLIS  --repl-backlog-size BYTES
              --group-size N
             --group HOST:PORT,HOST:PORT,...  --group-me HOST:PORT
cluster      --cluster-enabled yes|no  --cluster-config-file PATH  --cluster-announce-ip IP
Passwords can also be set with MQKV_PASSWORD and MQKV_PRIMARY_PASSWORD, which
other users cannot see in `ps`.";

fn bytes(text: &str) -> io::Result<usize> {
    parse_bytes(text).ok_or_else(|| io::Error::other(format!("invalid size '{text}'")))
}

fn number<T: std::str::FromStr>(text: &str) -> io::Result<T> {
    text.parse()
        .map_err(|_| io::Error::other(format!("invalid number '{text}'")))
}

/// A time, where 0 means none.
fn time(text: &str, unit: fn(u64) -> Duration) -> io::Result<Option<Duration>> {
    let n: u64 = number(text)?;
    Ok((n > 0).then(|| unit(n)))
}

/// A number, where a negative one means none.
fn limit(text: &str) -> io::Result<Option<u64>> {
    let n: i64 = number(text)?;
    Ok(u64::try_from(n).ok())
}

/// Looks over the log or backup at `path`, and mends it if asked to. Fails if it
/// is left damaged.
fn check_aof(path: &Path, fix: Option<Fix>) -> io::Result<()> {
    if let Some(how) = fix
        && let Some(original) = aof::fix(path, how)?
    {
        println!("mended; the original is {}", original.display());
    }

    let report = aof::check(path)?;
    println!("{report}");

    match report.damage {
        Some(_) => Err(io::Error::other(format!("{} is damaged", path.display()))),
        None => Ok(()),
    }
}

/// The options a configuration file stands for, each with its line.
fn read_config(path: &Path) -> io::Result<Vec<(String, Option<usize>)>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| io::Error::other(format!("{}: {e}", path.display())))?;
    let mut args = Vec::new();

    for (number, line) in (1..).zip(text.lines()) {
        let wrong = |what: &str| {
            let path = path.display();
            io::Error::other(format!("{path}, line {number}: {what}"))
        };
        let mut words = config_file::words(line)
            .ok_or_else(|| wrong("unbalanced quotes"))?
            .into_iter();
        let Some(name) = words.next() else {
            continue;
        };
        let name = name.to_ascii_lowercase();
        let values = if matches!(name.as_str(), "replicaof" | "slaveof") {
            2
        } else {
            1
        };

        // Each line must be one option, or its words would be read as others.
        if words.len() != values || matches!(name.as_str(), "help" | "check-aof" | "fix") {
            return Err(wrong("not a setting with its value"));
        }

        args.push((format!("--{name}"), Some(number)));
        args.extend(words.map(|word| (word, Some(number))));
    }

    Ok(args)
}

fn run() -> io::Result<()> {
    let mut addr = "127.0.0.1:6380".to_string();
    let (mut group, mut group_me) = (None, None);
    let mut path = None;
    let (mut to_check, mut fix) = (None, None);
    let mut import = None;
    let (mut clustered, mut cluster_file, mut announced) = (false, None, None);
    let mut policy = Fsync::default();
    let mut auto = AutoRewrite::default();
    let mut config = Config {
        password: std::env::var("MQKV_PASSWORD")
            .ok()
            .filter(|p| !p.is_empty()),
        ..Config::default()
    };
    config.primary.password = std::env::var("MQKV_PRIMARY_PASSWORD")
        .ok()
        .filter(|p| !p.is_empty());
    let (mut backup_dir, mut backup_every, mut backup_keep) = (None, 0, 7);
    let (mut primary, mut repl_ca) = (None, None);
    let mut given: Vec<String> = std::env::args().skip(1).collect();
    // As in `valkey-server FILE`. What is not an address is taken for a file.
    let file = given
        .first()
        .filter(|first| !first.starts_with('-') && first.to_socket_addrs().is_err())
        .map(PathBuf::from);
    let mut args = Vec::new();

    if let Some(path) = &file {
        given.remove(0);
        args = read_config(path)?;
    }

    args.extend(given.into_iter().map(|arg| (arg, None)));
    let mut args = args.into_iter();
    // Settings with no option of their own.
    let mut settings = Vec::new();
    // Where in the file the option at hand is.
    let mut at: Option<usize> = None;
    let usage = || io::Error::other(USAGE);
    let (mut cert, mut key, mut client_ca) = (None, None, None);

    let mut help = false;
    let mut parse = || -> io::Result<()> {
        let mut args = std::iter::from_fn(|| {
            args.next().map(|(arg, line)| {
                at = line;
                arg
            })
        });

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--aof" => path = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "--check-aof" => to_check = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "--fix" => {
                    let value = args.next().ok_or_else(usage)?;
                    fix = Some(value.parse().map_err(io::Error::other)?);
                }
                "--import-rdb" => import = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "--appendfsync" => {
                    let value = args.next().ok_or_else(usage)?;
                    policy = value.parse().map_err(io::Error::other)?;
                }
                "--aof-rewrite-min-size" | "--auto-aof-rewrite-min-size" => {
                    let value = args.next().ok_or_else(usage)?;
                    auto.min_size = value.parse().map_err(io::Error::other)?;
                }
                "--aof-rewrite-percentage" | "--auto-aof-rewrite-percentage" => {
                    let value = args.next().ok_or_else(usage)?;
                    auto.percentage = value.parse().map_err(io::Error::other)?;
                }
                "--maxmemory" => {
                    config.max_memory = NonZeroUsize::new(bytes(&args.next().ok_or_else(usage)?)?);
                }
                "--maxmemory-policy" => {
                    let value = args.next().ok_or_else(usage)?;
                    config.policy = value.parse::<Policy>().map_err(io::Error::other)?;
                }
                "--activedefrag" => {
                    config.defrag = match args.next().as_deref() {
                        Some("yes") => true,
                        Some("no") => false,
                        _ => return Err(usage()),
                    };
                }
                "--maxmemory-samples" => {
                    let value = args.next().ok_or_else(usage)?;
                    let samples = value.parse().ok().and_then(eviction::samples);
                    config.samples = samples.ok_or_else(usage)?;
                }
                "--requirepass" => {
                    config.password =
                        Some(args.next().ok_or_else(usage)?).filter(|p| !p.is_empty());
                }
                "--maxclients" => config.max_clients = number(&args.next().ok_or_else(usage)?)?,
                "--timeout" => {
                    let value = args.next().ok_or_else(usage)?;
                    config.idle_timeout = time(&value, Duration::from_secs)?;
                }
                "--slowlog-log-slower-than" => {
                    let value = args.next().ok_or_else(usage)?;
                    config.slower_than = limit(&value)?.map(Duration::from_micros);
                }
                "--slowlog-max-len" => {
                    config.slowlog_max = number(&args.next().ok_or_else(usage)?)?;
                }
                "--notify-keyspace-events" => {
                    let flags = args.next().ok_or_else(usage)?;

                    if !config.set_notify(&flags) {
                        return Err(io::Error::other(format!("invalid event flags '{flags}'")));
                    }
                }
                "--aclfile" => config.acl_file = Some(args.next().ok_or_else(usage)?.into()),
                "--backup-dir" => backup_dir = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "--backup-every" => backup_every = number(&args.next().ok_or_else(usage)?)?,
                "--backup-keep" => backup_keep = number(&args.next().ok_or_else(usage)?)?,
                "--min-replicas-to-write" => {
                    config.min_replicas = number(&args.next().ok_or_else(usage)?)?;
                }
                "--min-replicas-max-lag" => {
                    let value = args.next().ok_or_else(usage)?;
                    config.min_replicas_max_lag = time(&value, Duration::from_secs)?;
                }
                "--sync-replicas" => {
                    config.sync_replicas = number(&args.next().ok_or_else(usage)?)?;
                }
                "--repl-backlog-size" => {
                    config.backlog_size = bytes(&args.next().ok_or_else(usage)?)?;
                }
                "--group" => {
                    let value = args.next().ok_or_else(usage)?;
                    group = Some(value.split(',').map(String::from).collect::<Vec<_>>());
                }
                "--group-me" => group_me = Some(args.next().ok_or_else(usage)?),
                "--cluster-enabled" => {
                    clustered = match args.next().as_deref() {
                        Some("yes") => true,
                        Some("no") => false,
                        _ => return Err(usage()),
                    };
                }
                "--cluster-config-file" => {
                    cluster_file = Some(PathBuf::from(args.next().ok_or_else(usage)?));
                }
                "--cluster-announce-ip" => {
                    let ip = args.next().ok_or_else(usage)?;
                    announced = Some(ip.parse().map_err(|_| usage())?);
                }
                "--group-size" => {
                    config.group_size = NonZeroUsize::new(number(&args.next().ok_or_else(usage)?)?);
                }
                "--sync-timeout" => {
                    let value = args.next().ok_or_else(usage)?;
                    config.sync_timeout = time(&value, Duration::from_millis)?;
                }
                "--replicaof" | "--slaveof" => {
                    let host = args.next().ok_or_else(usage)?;
                    primary = Some((host, number(&args.next().ok_or_else(usage)?)?));
                }
                "--primaryuser" => config.primary.user = Some(args.next().ok_or_else(usage)?),
                "--primaryauth" => config.primary.password = Some(args.next().ok_or_else(usage)?),
                "--repl-tls-ca" => repl_ca = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "--tls-cert" => cert = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "--tls-key" => key = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "--tls-ca-cert" => client_ca = Some(PathBuf::from(args.next().ok_or_else(usage)?)),
                "-h" | "--help" => help = true,
                "--bind" => {
                    let host = args.next().ok_or_else(usage)?;
                    let port = addr.rsplit_once(':').map_or("6380", |(_, port)| port);
                    addr = format!("{host}:{port}");
                }
                "--port" => {
                    let port: u16 = number(&args.next().ok_or_else(usage)?)?;
                    let host = addr.rsplit_once(':').map_or("127.0.0.1", |(host, _)| host);
                    addr = format!("{host}:{port}");
                }
                a => match a.strip_prefix("--") {
                    Some(name) => {
                        let value = args.next().ok_or_else(usage)?;
                        settings.push((name.to_string(), value));
                    }
                    None if a.starts_with('-') => return Err(usage()),
                    None => addr = arg,
                },
            }
        }

        Ok(())
    };
    let parsed = parse();

    if let (Err(e), Some(line), Some(path)) = (&parsed, at, &file) {
        return Err(io::Error::other(format!(
            "{}, line {line}: {e}",
            path.display()
        )));
    }

    parsed?;

    if help {
        println!("{USAGE}");
        return Ok(());
    }

    if let Some(path) = to_check {
        return check_aof(&path, fix);
    }

    if fix.is_some() {
        return Err(io::Error::other("--fix needs --check-aof"));
    }

    if backup_every > 0 && backup_dir.is_none() {
        return Err(io::Error::other("--backup-every needs --backup-dir"));
    }

    if let Some(ca) = repl_ca {
        let identity = cert.as_deref().zip(key.as_deref());
        config.primary.tls = Some(tls_client_config(&ca, identity)?);
    }

    config.tls = match (cert, key) {
        (Some(cert), Some(key)) => Some(tls_config(&cert, &key, client_ca.as_deref())?),
        (None, None) if client_ca.is_none() => None,
        _ => return Err(io::Error::other("TLS needs both --tls-cert and --tls-key")),
    };

    let acl = match config.acl_file.as_deref().map(std::fs::read_to_string) {
        Some(Ok(text)) => Some(Acl::from_file(&text).map_err(io::Error::other)?),
        // Created by `ACL SAVE`.
        Some(Err(e)) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => None,
    };

    let mut store = Store::new(config);

    if let Some(acl) = acl {
        store.acl = acl;

        if let Some(password) = &store.config.password {
            store.acl.set_default_password(password);
        }
    }

    store.backups.dir = backup_dir;
    store.backups.every = backup_every;
    store.backups.keep = backup_keep;

    if let Some(path) = path {
        let mut aof = Aof::open(&path, policy, &mut store.dbs)?;
        aof.auto = auto;
        store.set_aof(aof);
    }

    if let Some(file) = &import {
        if primary.is_some() || group.is_some() {
            return Err(io::Error::other(
                "--import-rdb does not go with --replicaof or --group",
            ));
        }

        let loaded = store
            .import_rdb(file)
            .map_err(|e| io::Error::other(format!("cannot import {}: {e}", file.display())))?;
        eprintln!(
            "mq-kv: imported {} keys, leaving out {} that had expired",
            loaded.keys, loaded.expired
        );
    }

    if clustered {
        if primary.is_some() || group.is_some() || import.is_some() {
            return Err(io::Error::other(
                "cluster mode does not go with --replicaof, --group or --import-rdb",
            ));
        }

        let file = cluster_file.unwrap_or_else(|| "nodes.conf".into());
        let bound = addr.to_socket_addrs()?.next();
        let bound = bound.ok_or_else(|| io::Error::other("no such address"))?;
        store.join_cluster(file, bound, announced)?;
    }

    if let Some(members) = group {
        if primary.is_some() {
            return Err(io::Error::other("a --group chooses its primary itself"));
        }

        let me = group_me.as_deref().unwrap_or(&addr);
        store.join_group(members, me).map_err(io::Error::other)?;
    }

    for (name, value) in settings {
        if !store.configure(&name, &value) {
            return Err(io::Error::other(format!(
                "cannot set '{name}' to '{value}'"
            )));
        }
    }

    if !store.dbs.is_empty() {
        store.confirm_loaded_data();
    }

    let listener = mio::net::TcpListener::bind(addr.parse().map_err(io::Error::other)?)?;

    if store.acl.anonymous().is_some() && !listener.local_addr()?.ip().is_loopback() {
        eprintln!(
            "mq-kv: warning: listening beyond loopback without a password; {}",
            if store.config.protected_mode {
                "protected mode refuses other machines"
            } else {
                "anyone who can connect can read and delete everything"
            }
        );
    }

    eprintln!("mq-kv listening on {addr}");

    if let Some((host, port)) = primary {
        store.follow(host, port);
    }

    if let Some(file) = file {
        store.use_config_file(file);
    }

    store.stop_when(stop_signals()?);
    server::run(listener, store)
}

/// A flag that `SIGTERM` and `SIGINT` set. A second signal ends the process at
/// once, for when stopping takes too long.
// Only once the data is loaded: until then there is nothing to make durable, and
// no loop to look at the flag.
fn stop_signals() -> io::Result<Arc<AtomicBool>> {
    let asked = Arc::new(AtomicBool::new(false));

    for signal in [SIGTERM, SIGINT] {
        // In this order, so that the first signal only sets the flag.
        flag::register_conditional_shutdown(signal, 1, Arc::clone(&asked))?;
        flag::register(signal, Arc::clone(&asked))?;
    }

    Ok(asked)
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mq-kv: {e}");
            ExitCode::FAILURE
        }
    }
}
