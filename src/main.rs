#[cfg(feature = "cli")]
mod cli;
mod options;
mod valkey_conf;

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use mq_kv::acl::Acl;
use mq_kv::aof::{self, Aof, Fix};
use mq_kv::db::now_ms;
use mq_kv::server::{self, Store};
use mq_kv::transport::{Listener, tls_client_config, tls_config};
use mq_kv::{backup, rdb};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::flag;

use options::Options;
use valkey_conf::Verdict;

/// Writes what the log holds as a dump that Valkey loads.
fn export_rdb(options: &Options, target: &Path) -> io::Result<()> {
    let source = options
        .aof()
        .ok_or_else(|| io::Error::other("--export-rdb needs --aof"))?;
    let dbs =
        aof::read(source).map_err(|e| io::Error::other(format!("{}: {e}", source.display())))?;
    let (file, dumped) = rdb::dump(&dbs, now_ms());
    backup::write_private(target, &file)?;
    println!("wrote {} keys to {}", dumped.keys, target.display());

    for (kind, count) in dumped.left_out {
        println!("left out {count} of type {kind}, which Valkey does not have");
    }

    Ok(())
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

fn run() -> io::Result<()> {
    let Some(options) = Options::read(std::env::args().skip(1).collect())? else {
        return Ok(());
    };

    #[cfg(feature = "cli")]
    if let Some(options::Subcommands::Cli(client)) = &options.subcommand {
        // What went wrong was told by the reply.
        if !cli::run(client)? {
            std::process::exit(1);
        }

        return Ok(());
    }

    // As Valkey does: what follows is found from there.
    let file = options.file.as_ref().map(std::path::absolute).transpose()?;

    if let Some(dir) = &options.dir {
        std::env::set_current_dir(dir)
            .map_err(|e| io::Error::other(format!("--dir {}: {e}", dir.display())))?;
    }

    if let Some(path) = &options.check_aof {
        return check_aof(path, options.fix);
    }

    if let Some(target) = &options.export_rdb {
        return export_rdb(&options, target);
    }

    options.check_combination()?;
    options.check_foreign_log()?;
    let primary = options.primary()?;
    let mut config = options.config();
    let identity = (options.tls_cert.as_deref(), options.tls_key.as_deref());

    if let Some(ca) = &options.repl_tls_ca {
        let identity = identity.0.zip(identity.1);
        config.primary.tls = Some(tls_client_config(ca, identity)?);
    }

    let client_ca = options.tls_ca_cert.as_deref();
    config.tls = match identity {
        (Some(cert), Some(key)) => Some(tls_config(cert, key, client_ca)?),
        (None, None) if client_ca.is_none() => None,
        _ => return Err(io::Error::other("TLS needs both --tls-cert and --tls-key")),
    };

    let acl = match config.acl_file.as_deref().map(std::fs::read_to_string) {
        Some(Ok(text)) => Some(Acl::from_file(&text).map_err(io::Error::other)?),
        // Created by `ACL SAVE`.
        Some(Err(e)) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => None,
    };

    let log = &mut config.log;
    let named = options.log_path().to_path_buf();
    log.path = named;
    log.policy = options.appendfsync.unwrap_or_default();

    if let Some(size) = options.aof_rewrite_min_size {
        log.auto.min_size = size as u64;
    }

    if let Some(percentage) = options.aof_rewrite_percentage {
        log.auto.percentage = percentage;
    }

    let auto = log.auto;
    config.bind = options.hosts();
    let mut store = Store::new(config);

    if let Some(acl) = acl {
        store.acl = acl;

        if let Some(password) = &store.config.password {
            store.acl.set_default_password(password);
        }
    }

    store.backups.dir = options.backup_dir.clone();
    store.backups.every = options.backup_every;
    store.backups.keep = options.backup_keep;

    if let Some(path) = options.aof() {
        let mut aof = Aof::open(
            path,
            options.appendfsync.unwrap_or_default(),
            &mut store.dbs,
        )?;

        aof.auto = auto;
        store.set_aof(aof);
    }

    if let Some(file) = &options.import_rdb {
        let loaded = store
            .import_rdb(file)
            .map_err(|e| io::Error::other(format!("cannot import {}: {e}", file.display())))?;
        eprintln!(
            "mq-kv: imported {} keys, leaving out {} that had expired",
            loaded.keys, loaded.expired
        );
    }

    // Before anything that tells others where this server is: with port 0, only
    // now is that known.
    let listener = mio::net::TcpListener::bind(options.addr.parse().map_err(io::Error::other)?)?;
    let addr = match listener.local_addr()? {
        bound if options.addr.ends_with(":0") => bound.to_string(),
        _ => options.addr.clone(),
    };

    if options.clustered() {
        let file = options
            .cluster_config_file
            .clone()
            .unwrap_or_else(|| "nodes.conf".into());
        let bound = addr.to_socket_addrs()?.next();
        let bound = bound.ok_or_else(|| io::Error::other("no such address"))?;
        let timeout = Duration::from_millis(options.cluster_node_timeout);
        let announced = options.cluster_announce_ip;
        let spare = options.cluster_spare_beyond();
        store.join_cluster(file, bound, announced, timeout, spare)?;
    }

    if let Some(members) = options.group.clone() {
        let me = options.group_me.as_deref().unwrap_or(&addr);
        store.join_group(members, me).map_err(io::Error::other)?;
    }

    // Before the settings are moved out of the options.
    let lossy = options.loses_data_of_file();
    let mut ignored = Vec::new();

    for (name, value) in &options.settings {
        if store.configure(name, value) {
            continue;
        }

        let refused = format!("cannot set '{name}' to '{value}'");

        match valkey_conf::judge(name, value) {
            Verdict::Accepted => {}
            Verdict::Ignored => ignored.push(name.as_str()),
            Verdict::Only(values) => {
                let values = values.join("' or '");
                return Err(io::Error::other(format!(
                    "{refused}: mq-kv only works as with '{values}'"
                )));
            }
            Verdict::Unknown => return Err(io::Error::other(refused)),
        }
    }

    if !ignored.is_empty() {
        ignored.dedup();
        eprintln!(
            "mq-kv: warning: ignoring settings for what mq-kv has not got: {}",
            ignored.join(", ")
        );
    }

    if !store.dbs.is_empty() {
        store.confirm_loaded_data();
    }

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

    if lossy {
        eprintln!(
            "mq-kv: warning: nothing is written to disk, so a restart loses all data. Unlike \
             Valkey, mq-kv saves no snapshots: set `appendonly yes`, or `save \"\"` if that is meant"
        );
    }

    // Before it is said to listen, so that the file is there for who waits for
    // that. It is removed again when the server stops.
    #[cfg(unix)]
    let unix = match options.unixsocket.as_deref().map(Path::new) {
        Some(path) if !path.as_os_str().is_empty() => {
            Some(unix_socket(path, options.unixsocketperm)?)
        }
        _ => None,
    };

    eprintln!("mq-kv listening on {addr}");

    if let Some(primary) = primary {
        store.follow(primary);
    }

    if let Some(file) = file {
        store.use_config_file(file);
    }

    store.stop_when(stop_signals()?);
    let port = listener.local_addr()?.port();
    let mut listeners = vec![Listener::from(listener)];

    for (addr, optional) in &options.also {
        let bound = addr
            .parse()
            .map_err(io::Error::other)
            .and_then(|mut addr: SocketAddr| {
                addr.set_port(port);
                mio::net::TcpListener::bind(addr)
            });

        match bound {
            Ok(listener) => {
                eprintln!("mq-kv also listening on {}", listener.local_addr()?);
                listeners.push(listener.into());
            }
            Err(e) if *optional => eprintln!("mq-kv: warning: not listening on {addr}: {e}"),
            Err(e) => return Err(io::Error::other(format!("cannot listen on {addr}: {e}"))),
        }
    }

    #[cfg(not(unix))]
    if options
        .unixsocket
        .as_ref()
        .is_some_and(|path| !path.is_empty())
    {
        return Err(io::Error::other("--unixsocket is not supported here"));
    }

    #[cfg(unix)]
    let _socket = unix.map(|(listener, file)| {
        eprintln!("mq-kv also listening on {}", file.0.display());
        listeners.push(listener);
        file
    });

    server::run_all(listeners, store)
}

/// A socket file, which goes when this does.
#[cfg(unix)]
struct SocketFile(PathBuf);

#[cfg(unix)]
impl Drop for SocketFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Listens on `path`, in place of a socket that nothing answers on any more.
#[cfg(unix)]
fn unix_socket(path: &Path, mode: Option<u32>) -> io::Result<(Listener, SocketFile)> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};

    let fail = |e: &dyn std::fmt::Display| {
        io::Error::other(format!("cannot listen on {}: {e}", path.display()))
    };

    if let Ok(found) = std::fs::symlink_metadata(path) {
        if !found.file_type().is_socket() {
            return Err(fail(&"a file that is not a socket is there"));
        }

        if std::os::unix::net::UnixStream::connect(path).is_ok() {
            return Err(fail(&"a server is listening on it"));
        }

        std::fs::remove_file(path).map_err(|e| fail(&e))?;
    }

    let listener = mio::net::UnixListener::bind(path).map_err(|e| fail(&e))?;
    let file = SocketFile(path.to_path_buf());

    if let Some(mode) = mode.filter(|&mode| mode != 0) {
        let permissions = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(path, permissions).map_err(|e| fail(&e))?;
    }

    Ok((Listener::Unix(listener, path.to_path_buf()), file))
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
