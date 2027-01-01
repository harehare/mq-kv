//! What the command line and the configuration file ask for.

use std::io;
use std::net::{IpAddr, ToSocketAddrs};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{ArgMatches, CommandFactory, FromArgMatches, Parser, ValueEnum};

use crate::valkey_conf;
use mq_kv::address::Address;
use mq_kv::aof::{Fix, Fsync};
use mq_kv::config_file;
use mq_kv::eviction::{self, Policy};
use mq_kv::server::{Config, parse_bytes};

const ABOUT: &str = "An in-memory key-value store for Markdown and agent memory";

const AFTER_HELP: &str = "\
FILE is a configuration file with a setting on each line, such as `maxmemory 1gb`.
It takes the options above without their dashes. The names of CONFIG SET are
settings and options too. Options given on the command line win over the file.

Passwords can be set in the environment, where other users cannot see them in `ps`.";

/// Names and values, as `CONFIG SET` takes them.
type Settings = Vec<(String, String)>;

const DEFAULT_ADDR: &str = "127.0.0.1:6380";
/// Where `--appendonly yes` logs without `--aof`.
const DEFAULT_AOF: &str = "appendonly.aof";

#[derive(Clone, Copy, ValueEnum)]
pub enum YesNo {
    Yes,
    No,
}

impl From<YesNo> for bool {
    fn from(answer: YesNo) -> Self {
        matches!(answer, YesNo::Yes)
    }
}

fn size(text: &str) -> Result<usize, String> {
    parse_bytes(text).ok_or_else(|| format!("invalid size '{text}'"))
}

fn samples(text: &str) -> Result<NonZeroUsize, String> {
    let samples = text.parse().ok().and_then(eviction::samples);
    samples.ok_or_else(|| format!("invalid number of samples '{text}'"))
}

fn event_flags(text: &str) -> Result<String, String> {
    match Config::default().set_notify(text) {
        true => Ok(text.to_string()),
        false => Err(format!("invalid event flags '{text}'")),
    }
}

/// A time, where 0 means none.
fn time(n: u64, unit: fn(u64) -> Duration) -> Option<Duration> {
    (n > 0).then(|| unit(n))
}

/// Puts `given` in place of what was there, if it was given at all.
fn set<T, U>(field: &mut U, given: Option<T>, value: impl FnOnce(T) -> U) {
    if let Some(given) = given {
        *field = value(given);
    }
}

/// Permissions in octal, as `chmod` takes them.
fn mode(given: &str) -> Result<u32, String> {
    let mode = u32::from_str_radix(given, 8).ok().filter(|&m| m <= 0o777);
    mode.ok_or_else(|| "must be an octal mode up to 777".into())
}

/// A number of threads for I/O, more than which would only get in the way.
#[cfg(feature = "io-threads")]
fn io_threads(given: &str) -> Result<NonZeroUsize, String> {
    let number = given.parse().ok().filter(|n: &NonZeroUsize| n.get() <= 64);
    number.ok_or_else(|| "must be from 1 to 64".into())
}

/// What is run instead of the server.
#[cfg(feature = "cli")]
#[derive(clap::Subcommand)]
pub enum Subcommands {
    // Boxed: far larger than none.
    Cli(Box<crate::cli::Options>),
}

// What is left out keeps the value `Config` gives it.
#[derive(Parser)]
#[command(
    name = "mq-kv",
    version,
    about = ABOUT,
    after_help = AFTER_HELP,
    override_usage = "mq-kv [FILE] [OPTIONS] [ADDR]",
    // After an option, `cli` is not taken for the subcommand.
    args_conflicts_with_subcommands = true,
    disable_help_subcommand = true,
    args_override_self = true
)]
pub struct Options {
    #[cfg(feature = "cli")]
    #[command(subcommand)]
    pub subcommand: Option<Subcommands>,
    /// Where to listen [default: 127.0.0.1:6380]
    #[arg(value_name = "ADDR")]
    address: Option<String>,
    /// The hosts of ADDR, one or several with spaces between. One after `-` may
    /// be missing
    #[arg(long, value_name = "HOSTS", allow_hyphen_values = true)]
    bind: Option<String>,
    /// The port of ADDR alone; with 0, a free one, told when listening
    #[arg(long)]
    port: Option<u16>,
    /// Listen on this socket file too, without TLS
    #[arg(long, value_name = "PATH")]
    pub unixsocket: Option<String>,
    /// The mode of the socket file, such as 700; 0 leaves it to the umask
    #[arg(long, value_name = "MODE", value_parser = mode)]
    pub unixsocketperm: Option<u32>,

    /// Where to work: other paths are from here
    #[arg(long, value_name = "DIR", help_heading = "Persistence")]
    pub dir: Option<PathBuf>,
    /// Log every change, and load it at the next start
    #[arg(long, value_name = "PATH", help_heading = "Persistence")]
    aof: Option<PathBuf>,
    /// Log to --aof, or else to --appendfilename; no logs nowhere
    #[arg(long, value_name = "yes|no", help_heading = "Persistence")]
    appendonly: Option<YesNo>,
    /// The log of --appendonly yes [default: appendonly.aof]
    #[arg(long, value_name = "NAME", help_heading = "Persistence")]
    appendfilename: Option<PathBuf>,
    /// Where Valkey would keep its log, which is not to be started over
    #[arg(long, value_name = "NAME", help_heading = "Persistence")]
    appenddirname: Option<PathBuf>,
    /// always, everysec or no
    #[arg(long, value_name = "WHEN", value_parser = str::parse::<Fsync>, help_heading = "Persistence")]
    pub appendfsync: Option<Fsync>,
    /// Do not rewrite a log smaller than this
    #[arg(
        long,
        value_name = "BYTES",
        value_parser = size,
        alias = "auto-aof-rewrite-min-size",
        help_heading = "Persistence"
    )]
    pub aof_rewrite_min_size: Option<usize>,
    /// Rewrite a log that has grown by this much; 0 never does
    #[arg(
        long,
        value_name = "PERCENT",
        alias = "auto-aof-rewrite-percentage",
        help_heading = "Persistence"
    )]
    pub aof_rewrite_percentage: Option<u64>,
    /// Look over a log or backup, instead of starting a server
    #[arg(long, value_name = "FILE", help_heading = "Persistence")]
    pub check_aof: Option<PathBuf>,
    /// With --check-aof, mend it: cut or keep
    #[arg(long, value_name = "HOW", value_parser = str::parse::<Fix>, help_heading = "Persistence")]
    pub fix: Option<Fix>,
    /// Fill an empty server from a dump of Valkey or Redis
    #[arg(long, value_name = "FILE", help_heading = "Persistence")]
    pub import_rdb: Option<PathBuf>,
    /// Write the data of --aof as a dump for Valkey, and exit
    #[arg(
        long,
        value_name = "FILE",
        requires = "aof",
        help_heading = "Persistence"
    )]
    pub export_rdb: Option<PathBuf>,

    /// Where BGSAVE and --backup-every write
    #[arg(long, value_name = "DIR", help_heading = "Backup")]
    pub backup_dir: Option<PathBuf>,
    /// 0 makes none by itself
    #[arg(
        long,
        value_name = "SECONDS",
        default_value_t = 0,
        help_heading = "Backup"
    )]
    pub backup_every: u64,
    /// How many backups to keep
    #[arg(long, value_name = "N", default_value_t = 7, help_heading = "Backup")]
    pub backup_keep: usize,

    /// kb, mb and gb are understood; 0 is no limit
    #[arg(long, value_name = "BYTES", value_parser = size, help_heading = "Limits")]
    maxmemory: Option<usize>,
    /// What to evict at the limit, such as allkeys-lru
    #[arg(long, value_name = "NAME", value_parser = str::parse::<Policy>, help_heading = "Limits")]
    maxmemory_policy: Option<Policy>,
    /// Keys compared to choose one to evict
    #[arg(long, value_name = "N", value_parser = samples, help_heading = "Limits")]
    maxmemory_samples: Option<NonZeroUsize>,
    /// Gather values into less memory while idle
    #[arg(long, value_name = "yes|no", help_heading = "Limits")]
    activedefrag: Option<YesNo>,
    /// Threads that write replies; commands run on one in any case
    #[cfg(feature = "io-threads")]
    #[arg(long, value_name = "N", value_parser = io_threads, help_heading = "Limits")]
    io_threads: Option<NonZeroUsize>,
    /// Connections at once
    #[arg(long, value_name = "N", help_heading = "Limits")]
    maxclients: Option<usize>,
    /// Close connections idle this long; 0 never does
    #[arg(long, value_name = "SECONDS", help_heading = "Limits")]
    timeout: Option<u64>,
    /// Commands slower than this are logged; -1 logs none
    #[arg(
        long,
        value_name = "MICROS",
        allow_negative_numbers = true,
        help_heading = "Limits"
    )]
    slowlog_log_slower_than: Option<i64>,
    /// Entries the slow log holds
    #[arg(long, value_name = "N", help_heading = "Limits")]
    slowlog_max_len: Option<usize>,
    /// Which changes are published, as in Valkey
    #[arg(long, value_name = "FLAGS", value_parser = event_flags, help_heading = "Events")]
    notify_keyspace_events: Option<String>,

    /// Ask clients for this password
    #[arg(
        long,
        value_name = "PASSWORD",
        env = "MQKV_PASSWORD",
        hide_env_values = true,
        allow_hyphen_values = true,
        help_heading = "Access"
    )]
    requirepass: Option<String>,
    /// Users and what they may do
    #[arg(long, value_name = "PATH", help_heading = "Access")]
    aclfile: Option<PathBuf>,
    /// Without a password, refuse other machines
    #[arg(long, value_name = "yes|no", help_heading = "Access")]
    protected_mode: Option<YesNo>,
    /// Serve TLS with this certificate
    #[arg(long, value_name = "FILE", help_heading = "Access")]
    pub tls_cert: Option<PathBuf>,
    /// The key of the certificate
    #[arg(long, value_name = "FILE", help_heading = "Access")]
    pub tls_key: Option<PathBuf>,
    /// Ask clients for a certificate signed by these
    #[arg(long, value_name = "FILE", help_heading = "Access")]
    pub tls_ca_cert: Option<PathBuf>,

    /// Follow this primary
    #[arg(long, alias = "slaveof", num_args = 2, value_names = ["HOST", "PORT"], help_heading = "Replication")]
    replicaof: Option<Vec<String>>,
    /// The user to log in to the primary as
    #[arg(
        long,
        alias = "masteruser",
        value_name = "NAME",
        allow_hyphen_values = true,
        help_heading = "Replication"
    )]
    primaryuser: Option<String>,
    /// The password of the primary
    #[arg(
        long,
        alias = "masterauth",
        value_name = "PASSWORD",
        env = "MQKV_PRIMARY_PASSWORD",
        hide_env_values = true,
        allow_hyphen_values = true,
        help_heading = "Replication"
    )]
    primaryauth: Option<String>,
    /// Speak TLS to the primary, trusting these
    #[arg(long, value_name = "FILE", help_heading = "Replication")]
    pub repl_tls_ca: Option<PathBuf>,
    /// Refuse writes with fewer replicas than this
    #[arg(long, value_name = "N", help_heading = "Replication")]
    min_replicas_to_write: Option<usize>,
    /// How far behind those may be
    #[arg(long, value_name = "SECONDS", help_heading = "Replication")]
    min_replicas_max_lag: Option<u64>,
    /// Answer writes once this many replicas have them
    #[arg(long, value_name = "N", help_heading = "Replication")]
    sync_replicas: Option<usize>,
    /// How long to wait for them; 0 is for ever
    #[arg(long, value_name = "MILLIS", help_heading = "Replication")]
    sync_timeout: Option<u64>,
    /// Kept for replicas to resume from
    #[arg(long, value_name = "BYTES", value_parser = size, help_heading = "Replication")]
    repl_backlog_size: Option<usize>,
    /// The servers that elect a primary among themselves
    #[arg(
        long,
        value_name = "HOST:PORT,...",
        value_delimiter = ',',
        help_heading = "Replication"
    )]
    pub group: Option<Vec<String>>,
    /// Which of the group this one is
    #[arg(long, value_name = "HOST:PORT", help_heading = "Replication")]
    pub group_me: Option<String>,
    /// How many the group has
    #[arg(long, value_name = "N", help_heading = "Replication")]
    group_size: Option<usize>,

    /// Serve a share of the hash slots
    #[arg(long, value_name = "yes|no", help_heading = "Cluster")]
    cluster_enabled: Option<YesNo>,
    /// What the server keeps of the cluster [default: nodes.conf]
    #[arg(long, value_name = "PATH", help_heading = "Cluster")]
    pub cluster_config_file: Option<PathBuf>,
    /// Where clients and the others reach this server
    #[arg(long, value_name = "IP", help_heading = "Cluster")]
    pub cluster_announce_ip: Option<IpAddr>,
    /// A server silent for this long has failed
    #[arg(long, value_name = "MILLIS", default_value_t = 15_000, value_parser = clap::value_parser!(u64).range(100..), help_heading = "Cluster")]
    pub cluster_node_timeout: u64,
    /// Let a replica move to a primary that has lost all of its own [default: yes]
    #[arg(long, value_name = "yes|no", help_heading = "Cluster")]
    cluster_allow_replica_migration: Option<YesNo>,
    /// How many replicas a primary keeps when others move from it
    #[arg(long, value_name = "N", default_value_t = 1, help_heading = "Cluster")]
    cluster_migration_barrier: usize,

    /// The file the settings began with, which `CONFIG REWRITE` writes.
    #[arg(skip)]
    pub file: Option<PathBuf>,
    /// Settings with no option of their own, as `CONFIG SET` takes them.
    #[arg(skip)]
    pub settings: Settings,
    #[arg(skip)]
    pub addr: String,
    /// Further addresses to listen on, and whether each may be missing.
    #[arg(skip)]
    pub also: Vec<(String, bool)>,
}

/// The settings a configuration file stands for, each with its line and the
/// words the command line would have for it.
fn read_config(path: &Path) -> io::Result<Vec<(usize, Vec<String>)>> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| io::Error::other(format!("{}: {e}", path.display())))?;
    let mut settings = Vec::new();

    for (number, line) in (1..).zip(text.lines()) {
        let wrong = |what: &str| at_line(path, number, what);
        let mut words = config_file::words(line)
            .ok_or_else(|| wrong("unbalanced quotes"))?
            .into_iter();
        let Some(name) = words.next() else {
            continue;
        };
        let name = name.to_ascii_lowercase();
        let mut words: Vec<String> = words.collect();

        if valkey_conf::SEVERAL_WORDS.contains(&name.as_str()) && words.len() > 1 {
            words = vec![words.join(" ")];
        }

        let values = if matches!(name.as_str(), "replicaof" | "slaveof") {
            2
        } else {
            1
        };
        let refused = matches!(
            name.as_str(),
            "help" | "version" | "check-aof" | "fix" | "export-rdb"
        );

        // Each line must be one option, or its words would be read as others.
        if words.len() != values || refused {
            return Err(wrong("not a setting with its value"));
        }

        let option = std::iter::once(format!("--{name}"));
        settings.push((number, option.chain(words).collect()));
    }

    Ok(settings)
}

/// `host:port`, as Valkey writes hosts.
fn address(host: &str, port: &str) -> String {
    let host = match host {
        "*" => "0.0.0.0",
        "::*" => "::",
        host => host,
    };

    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn at_line(path: &Path, number: usize, what: &str) -> io::Error {
    let path = path.display();
    io::Error::other(format!("{path}, line {number}: {what}"))
}

/// Takes out of `words` what names no option here, to be given to `CONFIG SET`.
fn split_settings(words: Vec<String>) -> io::Result<(Vec<String>, Settings)> {
    let command = Options::command();
    // How many values each option takes.
    let values = |name: &str| {
        if matches!(name, "help" | "version") {
            return Some(0);
        }

        let arg = command.get_arguments().find(|arg| {
            arg.get_long() == Some(name)
                || arg.get_all_aliases().is_some_and(|all| all.contains(&name))
        })?;
        Some(arg.get_num_args().map_or(1, |range| range.min_values()))
    };
    let (mut kept, mut settings) = (Vec::new(), Vec::new());
    let mut words = words.into_iter();

    while let Some(word) = words.next() {
        let Some(name) = word.strip_prefix("--").filter(|name| !name.is_empty()) else {
            kept.push(word);
            continue;
        };
        let (name, joined) = match name.split_once('=') {
            Some((name, value)) => (name, Some(value.to_string())),
            None => (name, None),
        };

        match values(name) {
            Some(count) => {
                let count = if joined.is_some() { 0 } else { count };
                kept.push(word.clone());
                // Its values are not names, whatever they look like.
                kept.extend(words.by_ref().take(count));
            }
            None => {
                let name = name.to_string();
                let value = joined.or_else(|| words.next()).ok_or_else(|| {
                    io::Error::other(format!("a value is required for '--{name}'"))
                })?;
                settings.push((name, value));
            }
        }
    }

    Ok((kept, settings))
}

fn matches(words: &[String]) -> Result<ArgMatches, clap::Error> {
    let program = std::iter::once("mq-kv".to_string());
    Options::command().try_get_matches_from(program.chain(words.iter().cloned()))
}

impl Options {
    /// Reads the arguments the program was given, and the file that the first
    /// names. `None` if they only asked for help or the version.
    pub fn read(mut given: Vec<String>) -> io::Result<Option<Self>> {
        // What follows is for the client, not settings of a server. A file of
        // this name is still read as `./cli`.
        #[cfg(feature = "cli")]
        if given.first().is_some_and(|first| first == "cli") {
            return Self::parsed(&given).map(|m| m.map(|(options, _)| options));
        }

        // As in `valkey-server FILE`. What is not an address is taken for a file.
        let file = given
            .first()
            .filter(|first| !first.starts_with('-') && first.to_socket_addrs().is_err())
            .map(PathBuf::from);
        let mut words = Vec::new();

        if let Some(path) = &file {
            given.remove(0);

            for (number, line) in read_config(path)? {
                // Tried alone, so that what is wrong is told with its line.
                let (kept, _) = split_settings(line.clone())?;

                if let Err(e) = matches(&kept) {
                    let message = e.to_string();
                    let first = message.lines().next().unwrap_or_default();
                    let first = first.strip_prefix("error: ").unwrap_or(first);
                    return Err(at_line(path, number, first));
                }

                words.extend(line);
            }
        }

        words.extend(given);
        let (words, settings) = split_settings(words)?;
        let Some((mut options, matches)) = Self::parsed(&words)? else {
            return Ok(None);
        };
        let mut addrs = options.listen_on(&matches).into_iter();
        // The first is the one others are told of.
        options.addr = addrs.next().map(|(addr, _)| addr).unwrap_or_default();
        options.also = addrs.collect();
        options.file = file;
        options.settings = settings;
        Ok(Some(options))
    }

    /// What clap makes of `words`, or `None` once help or the version is told.
    fn parsed(words: &[String]) -> io::Result<Option<(Self, ArgMatches)>> {
        let matches = match matches(words) {
            Ok(matches) => matches,
            Err(e) if matches!(e.kind(), ErrorKind::DisplayHelp | ErrorKind::DisplayVersion) => {
                e.print()?;
                return Ok(None);
            }
            Err(e) => {
                let message = e.to_string();
                let message = message.strip_prefix("error: ").unwrap_or(&message);
                return Err(io::Error::other(message.trim_end().to_string()));
            }
        };
        let options = Self::from_arg_matches(&matches).map_err(io::Error::other)?;
        Ok(Some((options, matches)))
    }

    /// ADDR, with the hosts and port that were given after it: each address to
    /// listen on, and whether it may be missing.
    fn listen_on(&self, matches: &ArgMatches) -> Vec<(String, bool)> {
        let addr = self.address.as_deref().unwrap_or(DEFAULT_ADDR);
        let (host, mut port) = match addr.rsplit_once(':') {
            Some((host, port)) => (host.to_string(), port.to_string()),
            None => (addr.to_string(), String::new()),
        };
        // Those of a file give way to an ADDR of the command line.
        let after =
            |name| self.address.is_none() || matches.index_of(name) > matches.index_of("address");
        let bind = self.bind.as_ref().filter(|_| after("bind"));
        let given = self.port.filter(|_| after("port"));

        if bind.is_none() && given.is_none() {
            return vec![(addr.to_string(), false)];
        }

        if let Some(given) = given {
            port = given.to_string();
        }

        let hosts = bind.map_or(host.as_str(), String::as_str);
        hosts
            .split_whitespace()
            .map(|host| match host.strip_prefix('-') {
                Some(host) => (address(host, &port), true),
                None => (address(host, &port), false),
            })
            .collect()
    }

    /// How many replicas a primary of a cluster keeps when one may move from it
    /// to another that has none, or `None` if none may.
    pub fn cluster_spare_beyond(&self) -> Option<usize> {
        let allowed = self.cluster_allow_replica_migration.is_none_or(bool::from);
        allowed.then_some(self.cluster_migration_barrier)
    }

    /// The hosts to listen on, as `bind` lists them.
    pub fn hosts(&self) -> String {
        if let Some(bind) = &self.bind {
            return bind.clone();
        }

        let host = self.addr.rsplit_once(':').map_or("", |(host, _)| host);
        host.trim_matches(['[', ']']).to_string()
    }

    /// The log there is, or would be if one were turned on.
    pub fn log_path(&self) -> &Path {
        let name = self.appendfilename.as_deref();
        let name = name.unwrap_or(Path::new(DEFAULT_AOF));
        self.aof.as_deref().unwrap_or(name)
    }

    /// Where changes are to be logged, if they are.
    pub fn aof(&self) -> Option<&Path> {
        match self.appendonly {
            Some(YesNo::No) => None,
            Some(YesNo::Yes) => Some(self.log_path()),
            None => self.aof.as_deref(),
        }
    }

    /// Whether a restart loses data that the file may be expected to keep:
    /// Valkey saves snapshots unless told `save ""`, and mq-kv has none.
    pub fn loses_data_of_file(&self) -> bool {
        let no_save = |(name, value): &(String, String)| {
            name.eq_ignore_ascii_case("save") && value.is_empty()
        };
        self.file.is_some()
            && self.aof().is_none()
            && self.backup_every == 0
            && !self.settings.iter().any(no_save)
    }

    /// Fails where a log of Valkey's lies that would be passed over, leaving the
    /// server empty. To be called from --dir.
    pub fn check_foreign_log(&self) -> io::Result<()> {
        let Some(log) = self.aof().filter(|_| self.aof.is_none()) else {
            return Ok(());
        };
        let dir = self.appenddirname.as_deref();
        let dir = dir.unwrap_or(Path::new("appendonlydir"));
        let mut manifest = dir.join(log).into_os_string();
        manifest.push(".manifest");

        if !Path::new(&manifest).exists() {
            return Ok(());
        }

        Err(io::Error::other(format!(
            "{} holds a log of Valkey, which mq-kv cannot read; follow that server with \
             --replicaof, or load its dump with --import-rdb",
            dir.display()
        )))
    }

    pub fn clustered(&self) -> bool {
        self.cluster_enabled.is_some_and(bool::from)
    }

    /// The primary to follow.
    pub fn primary(&self) -> io::Result<Option<Address>> {
        let Some([host, port]) = self.replicaof.as_deref() else {
            return Ok(None);
        };
        let port = port
            .parse()
            .map_err(|_| io::Error::other(format!("invalid number '{port}'")))?;
        Ok(Some(Address::new(host, port)))
    }

    /// How the server is to behave, but for TLS.
    pub fn config(&self) -> Config {
        let mut config = Config::default();
        let password = |given: &Option<String>| given.clone().filter(|p| !p.is_empty());
        config.password = password(&self.requirepass);
        config.primary.password = password(&self.primaryauth);
        config.primary.user = self.primaryuser.clone();
        config.acl_file = self.aclfile.clone();

        set(&mut config.max_memory, self.maxmemory, NonZeroUsize::new);
        set(&mut config.policy, self.maxmemory_policy, |policy| policy);
        set(&mut config.samples, self.maxmemory_samples, |n| n);
        set(&mut config.defrag, self.activedefrag, bool::from);
        set(&mut config.protected_mode, self.protected_mode, bool::from);
        #[cfg(feature = "io-threads")]
        set(&mut config.io_threads, self.io_threads, |n| n);
        set(&mut config.max_clients, self.maxclients, |n| n);
        set(&mut config.idle_timeout, self.timeout, |n| {
            time(n, Duration::from_secs)
        });
        set(&mut config.slower_than, self.slowlog_log_slower_than, |n| {
            u64::try_from(n).ok().map(Duration::from_micros)
        });
        set(&mut config.slowlog_max, self.slowlog_max_len, |n| n);
        set(&mut config.min_replicas, self.min_replicas_to_write, |n| n);
        set(
            &mut config.min_replicas_max_lag,
            self.min_replicas_max_lag,
            |n| time(n, Duration::from_secs),
        );
        set(&mut config.sync_replicas, self.sync_replicas, |n| n);
        set(&mut config.sync_timeout, self.sync_timeout, |n| {
            time(n, Duration::from_millis)
        });
        set(&mut config.backlog_size, self.repl_backlog_size, |n| n);
        set(&mut config.group_size, self.group_size, NonZeroUsize::new);

        if let Some(flags) = &self.notify_keyspace_events {
            // Checked as it was read.
            config.set_notify(flags);
        }

        config
    }

    /// Fails for options that do not go together, before anything is opened.
    pub fn check_combination(&self) -> io::Result<()> {
        let following = self.replicaof.is_some();
        let refused = if self.fix.is_some() {
            "--fix needs --check-aof"
        } else if self.backup_every > 0 && self.backup_dir.is_none() {
            "--backup-every needs --backup-dir"
        } else if self.clustered()
            && (following || self.group.is_some() || self.import_rdb.is_some())
        {
            "cluster mode does not go with --replicaof, --group or --import-rdb"
        } else if self.import_rdb.is_some() && (following || self.group.is_some()) {
            "--import-rdb does not go with --replicaof or --group"
        } else if self.group.is_some() && following {
            "a --group chooses its primary itself"
        } else {
            return Ok(());
        };

        Err(io::Error::other(refused))
    }
}
