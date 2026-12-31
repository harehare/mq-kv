//! `CONFIG`. Changes last until restart, and paths cannot be changed from the
//! network.

mod parameter;

use self::parameter::Parameter;
use crate::config_file::{self, Change};
use crate::db::DbIndex;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use super::{Store, bulk, error, subcommand, text};
use crate::db::{Bytes, Lookups};
use crate::eviction::{LFU_LOG_FACTOR, Policy};
use crate::glob::matches;
use crate::resp::Reply;
use crate::server::connection::query_limit;

type Apply = Box<dyn FnOnce(&mut Store)>;

/// What a setting takes, for `CONFIG INFO`.
#[derive(Clone, Copy)]
enum Kind {
    Bool,
    /// From the first to the second.
    Number(i128, i128),
    Policy,
    Fsync,
    /// Text with a form of its own.
    Special,
    /// Told of, but not to be changed by `CONFIG SET` or `CONFIG REWRITE`.
    Fixed,
}

/// Names that stand for one setting, the older of each pair first.
const ALIASES: [(&str, &str); 4] = [
    (
        "slowlog-log-slower-than",
        "commandlog-execution-slower-than",
    ),
    ("slowlog-max-len", "commandlog-slow-execution-max-len"),
    ("min-replicas-to-write", "min-slaves-to-write"),
    ("min-replicas-max-lag", "min-slaves-max-lag"),
];

/// Each pair names one setting in the file, the one `CONFIG REWRITE` writes
/// first.
const SAME_IN_FILE: [(&str, &str); 7] = [
    ALIASES[0],
    ALIASES[1],
    ALIASES[2],
    ALIASES[3],
    ("auto-aof-rewrite-min-size", "aof-rewrite-min-size"),
    ("auto-aof-rewrite-percentage", "aof-rewrite-percentage"),
    ("replicaof", "slaveof"),
];

/// A setting and its values, none for one that is not written.
type Setting = (&'static str, Vec<String>);

/// The configuration file the server was started with.
pub(in crate::server) struct ConfigFile {
    path: PathBuf,
    /// The settings as last written, or as they were at the start.
    written: Vec<Setting>,
}

/// Puts `text` in place of the file, keeping who may read it.
fn replace(path: &Path, text: &str) -> io::Result<()> {
    let mut temp = path.as_os_str().to_owned();
    temp.push(format!(".{}.tmp", std::process::id()));
    let temp = PathBuf::from(temp);
    let permissions = fs::metadata(path)?.permissions();
    let written = File::create(&temp).and_then(|mut file| {
        // Before anything is in it, as it may hold passwords.
        file.set_permissions(permissions)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()
    });
    let replaced = written.and_then(|()| fs::rename(&temp, path));

    if replaced.is_err() {
        let _ = fs::remove_file(&temp);
    }

    replaced
}

/// What `CONFIG INFO` says of the setting `name`.
fn describe(name: &str, kind: Kind, fixed: bool) -> Reply {
    let words = |words: &[&str]| Reply::Array(words.iter().map(|w| bulk(*w)).collect());
    let (type_name, takes) = match kind {
        Kind::Bool => ("bool", None),
        Kind::Special | Kind::Fixed => ("special", None),
        Kind::Number(from, to) => {
            let range = words(&[&from.to_string(), &to.to_string()]);
            ("numeric", Some(("range", range)))
        }
        Kind::Policy => ("enum", Some(("values", words(&Policy::names())))),
        Kind::Fsync => {
            let values = words(&["everysec", "always", "no"]);
            ("enum", Some(("values", values)))
        }
    };
    let older = ALIASES.iter().find(|(old, _)| *old == name);
    let newer = ALIASES.iter().find(|(_, new)| *new == name);
    let mut flags = Vec::new();

    if fixed || matches!(kind, Kind::Fixed) {
        flags.push("immutable");
    }

    if older.is_some() {
        flags.push("alias");
    }

    let mut out = vec![
        bulk("name"),
        bulk(name),
        bulk("type"),
        bulk(type_name),
        bulk("flags"),
        words(&flags),
    ];

    let other = older.map(|(_, new)| new).or(newer.map(|(old, _)| old));

    if let Some(other) = other {
        out.extend([bulk("alias"), bulk(*other)]);
    }

    if let Some((word, takes)) = takes {
        out.extend([bulk(word), takes]);
    }

    Reply::Map(out)
}

/// `123`, `10kb`, `100mb` or `2gb`.
pub fn parse_bytes(text: &str) -> Option<usize> {
    let lower = text.to_ascii_lowercase();
    let (number, unit) = [("kb", 1 << 10), ("mb", 1 << 20), ("gb", 1 << 30)]
        .iter()
        .find_map(|&(suffix, unit)| Some((lower.strip_suffix(suffix)?, unit)))
        .unwrap_or((&lower, 1));
    number.parse::<usize>().ok()?.checked_mul(unit)
}

/// Whether one of `patterns` is for the setting `name`.
fn asked(patterns: &[Bytes], name: &str) -> bool {
    patterns
        .iter()
        .any(|p| matches(&p.to_ascii_lowercase(), name.as_bytes()))
}

impl Store {
    /// Applies a setting as `CONFIG SET` does. False if there is no such
    /// setting, or it cannot take the value.
    pub fn configure(&mut self, name: &str, value: &str) -> bool {
        let change = self.change(&name.to_ascii_lowercase(), value);
        change.map(|change| change(self)).is_some()
    }

    /// Lets `CONFIG REWRITE` write to `path`. To be called once all the settings
    /// of the start are in place.
    pub fn use_config_file(&mut self, path: PathBuf) {
        let written = self.settings();
        self.config_file = Some(ConfigFile { path, written });
    }

    /// The file `CONFIG REWRITE` writes, or nothing.
    pub(super) fn config_file_path(&self) -> String {
        let file = self.config_file.as_ref();
        file.map_or(String::new(), |f| f.path.display().to_string())
    }

    /// What `CONFIG REWRITE` keeps track of.
    fn settings(&self) -> Vec<Setting> {
        let mut out: Vec<Setting> = self
            .parameters()
            .into_iter()
            // Those of the start only: what the file says of them stands.
            .filter(|(name, ..)| !Parameter::named(name).is_some_and(Parameter::is_of_the_start))
            .filter(|(_, kind, _)| !matches!(kind, Kind::Fixed))
            // The same settings under their other names.
            .filter(|(name, ..)| ALIASES.iter().all(|(_, other)| other != name))
            .map(|(name, _, value)| (name, vec![value]))
            .collect();
        let password = self.config.password.clone().unwrap_or_default();
        out.push(("requirepass", vec![password]));

        // A group chooses its primary itself.
        if self.group.is_none() {
            let primary = self.primary.iter();
            let primary = primary.flat_map(|p| [p.host.clone(), p.port.to_string()]);
            out.push(("replicaof", primary.collect()));
        }

        out
    }

    /// Writes what has changed since the start, or the last time, to the file.
    fn rewrite_config(&mut self) -> Reply {
        let now = self.settings();
        let Some(file) = &mut self.config_file else {
            return error("ERR The server is running without a config file");
        };
        let changes: Vec<Change> = now
            .iter()
            .filter(|setting| !file.written.contains(setting))
            .map(|(name, values)| {
                let other = SAME_IN_FILE.iter().find(|(first, _)| first == name);
                let names = [Some(*name), other.map(|(_, other)| *other)];
                let line = (!values.is_empty()).then(|| {
                    let words = values.iter().map(|v| config_file::quote(v));
                    format!("{name} {}", words.collect::<Vec<_>>().join(" "))
                });

                Change {
                    names: names.into_iter().flatten().collect(),
                    line,
                }
            })
            .collect();

        if !changes.is_empty() {
            let written = fs::read_to_string(&file.path)
                .and_then(|text| replace(&file.path, &config_file::rewrite(&text, &changes)));

            if let Err(e) = written {
                return error(format!("ERR Rewriting config file: {e}"));
            }

            file.written = now;
        }

        Reply::ok()
    }

    /// Every setting there is to tell of, with what it takes and what it is.
    fn parameters(&self) -> Vec<(&'static str, Kind, String)> {
        let known = Parameter::ALL.iter();
        let known = known.filter_map(|p| Some((p.name(), p.kind(), p.value(self)?)));
        let fixed = self.fixed_parameters().into_iter();
        known
            .chain(fixed.map(|(name, value)| (name, Kind::Fixed, value)))
            .collect()
    }

    /// What clients and tools ask after that is as it is: how this server
    /// behaves, under the names Valkey has for it.
    fn fixed_parameters(&self) -> Vec<(&'static str, String)> {
        let replica_of = self.primary.as_ref();
        let replica_of = replica_of.map_or(String::new(), |p| format!("{} {}", p.host, p.port));
        let acl_file = self.config.acl_file.as_ref();
        let told = [
            (
                "aclfile",
                acl_file.map_or(String::new(), |f| f.display().to_string()),
            ),
            ("aof-load-truncated", "yes".into()),
            (
                "client-query-buffer-limit",
                query_limit(self.config.max_bulk).to_string(),
            ),
            ("daemonize", "no".into()),
            ("io-threads", self.config.io_threads.to_string()),
            ("lfu-log-factor", LFU_LOG_FACTOR.to_string()),
            ("logfile", String::new()),
            ("replica-ignore-maxmemory", "yes".into()),
            ("replica-priority", "100".into()),
            ("slave-priority", "100".into()),
            ("replica-read-only", "yes".into()),
            ("slave-read-only", "yes".into()),
            ("replicaof", replica_of),
            ("supervised", "no".into()),
            ("syslog-enabled", "no".into()),
        ];
        let mut out = told.to_vec();
        out.extend(self.cluster_parameters());
        out
    }

    /// Checks one setting, returning what applies it.
    /// Checks one setting, returning what applies it.
    fn change(&self, name: &str, value: &str) -> Option<Apply> {
        Parameter::named(name)?.change(self, value)
    }

    /// Why `CONFIG SET name value` was refused.
    fn refused_setting(&self, name: &str) -> Reply {
        let why = match Parameter::named(name) {
            None => {
                return error(format!(
                    "ERR Unknown option or number of arguments for CONFIG SET - '{name}'"
                ));
            }
            Some(p) if p.is_immutable(self) => "can't set immutable config",
            Some(_) => "the value was not accepted",
        };
        error(format!(
            "ERR CONFIG SET failed (possibly related to argument '{name}') - {why}"
        ))
    }

    /// `CONFIG`
    pub(super) fn config_command(&mut self, args: &[Bytes]) -> Reply {
        let (sub, rest) = subcommand(args);

        match (sub.as_slice(), rest) {
            (b"GET", patterns) if !patterns.is_empty() => Reply::Array(
                self.parameters()
                    .into_iter()
                    .filter(|(name, ..)| asked(patterns, name))
                    .flat_map(|(name, _, value)| [bulk(name), bulk(value)])
                    .collect(),
            ),
            (b"INFO", patterns) if !patterns.is_empty() => {
                let mut found = self.parameters();
                found.retain(|(name, ..)| asked(patterns, name));
                found.sort_by_key(|&(name, ..)| name);
                let fixed =
                    |name: &str| Parameter::named(name).is_some_and(|p| p.is_immutable(self));
                let all = found.into_iter();
                Reply::Array(
                    all.map(|(name, kind, _)| describe(name, kind, fixed(name)))
                        .collect(),
                )
            }
            (b"SET", pairs) if !pairs.is_empty() && pairs.len() % 2 == 0 => {
                let mut changes = Vec::new();
                let mut log_on = None;

                // All or nothing.
                for pair in pairs.chunks(2) {
                    let name = text(&pair[0]).to_ascii_lowercase();

                    // Apart from the rest, as it can fail.
                    if name == "appendonly" {
                        log_on = match text(&pair[1]).to_ascii_lowercase().as_str() {
                            "yes" => Some(true),
                            "no" => Some(false),
                            _ => return error("ERR CONFIG SET failed for 'appendonly'"),
                        };

                        continue;
                    }

                    match self.change(&name, &text(&pair[1])) {
                        Some(change) => changes.push(change),
                        None => return self.refused_setting(&name),
                    }
                }

                let switched = match log_on {
                    Some(true) => self.enable_aof(),
                    Some(false) => self.disable_aof(),
                    None => Ok(()),
                };

                if let Err(why) = switched {
                    return error(format!("ERR CONFIG SET failed for 'appendonly': {why}"));
                }

                changes.into_iter().for_each(|change| change(self));
                Reply::ok()
            }
            (b"REWRITE", []) => self.rewrite_config(),
            (b"RESETSTAT", []) => {
                self.stats.reset();

                for index in DbIndex::all() {
                    self.dbs[index].expired = 0;
                    self.dbs[index].lookups = Lookups::default();
                }

                Reply::ok()
            }
            _ => error("ERR CONFIG takes GET, SET, INFO, REWRITE or RESETSTAT"),
        }
    }
}
