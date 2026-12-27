//! What client libraries send while connecting.

use super::table::{self, Category, ConnectionCmd, KeyPositions, Keys, Spec};
use super::{Error, Result, docs};
use crate::db::Bytes;
use crate::glob;
use crate::resp::Reply;
use crate::slot::Slot;

/// Runs one command of this group.
pub(super) fn execute(command: ConnectionCmd, args: &[Bytes]) -> Result {
    match command {
        ConnectionCmd::Ping => match args {
            [_] => Ok(Reply::Simple("PONG")),
            [_, message] => Ok(Reply::Bulk(message.clone())),
            _ => Err(Error::Arity),
        },
        ConnectionCmd::Echo => match args {
            [_, message] => Ok(Reply::Bulk(message.clone())),
            _ => Err(Error::Arity),
        },
        ConnectionCmd::Hello => hello(args),
        // The server handles SELECT itself. Without one there is only database 0.
        ConnectionCmd::Select => match args {
            [_, db] if db == b"0" => Ok(Reply::ok()),
            _ => Err(Error::Other("ERR DB index is out of range")),
        },
        ConnectionCmd::Command => introspect(args),
        ConnectionCmd::Cluster => match args {
            [_, sub, key] if sub.eq_ignore_ascii_case(b"KEYSLOT") => {
                Ok(Reply::Int(Slot::of(key).get().into()))
            }
            _ => Err(Error::Other("ERR only CLUSTER KEYSLOT key is supported")),
        },
        // Every replica may be read anyway. Clients made for clusters ask first.
        ConnectionCmd::Readonly | ConnectionCmd::Readwrite => Ok(Reply::ok()),
        ConnectionCmd::Asking => Err(Error::Other(
            "ERR This instance has cluster support disabled",
        )),
        ConnectionCmd::Auth | ConnectionCmd::Quit | ConnectionCmd::Reset => {
            Err(Error::Other("ERR command is not allowed here"))
        }
    }
}

fn text(s: &str) -> Reply {
    Reply::Bulk(s.as_bytes().to_vec())
}

/// What `COMMAND` says about one command, in Valkey's order. With `sub`, about
/// that subcommand.
fn info(whole: &Spec, sub: Option<&'static str>) -> Reply {
    let spec = sub.map_or(*whole, |sub| whole.with_subcommand(sub.as_bytes()));
    let subcommands = match sub {
        Some(_) => &[],
        None => spec.command.subcommands(),
    };
    let uses = docs::uses(&spec, sub);
    // Where there are subcommands, it is they that have the keys.
    let has_keys = subcommands.is_empty() && (sub.is_none() || !uses.is_empty());
    let keys = if has_keys { spec.keys } else { Keys::None };
    let KeyPositions {
        first,
        last,
        step,
        movable,
    } = keys.positions();
    let flag = match spec.category {
        Category::Read => Some("readonly"),
        Category::Write => Some("write"),
        Category::Admin => Some("admin"),
        Category::PubSub => Some("pubsub"),
        Category::Connection => None,
    };
    let flags = [
        flag,
        spec.grows.then_some("denyoom"),
        spec.blocks.map(|_| "blocking"),
        movable.then_some("movablekeys"),
        spec.fast.then_some("fast"),
    ];
    let categories = table::GROUPS.iter().filter(|group| group.holds(&spec));

    Reply::Array(vec![
        match sub {
            Some(sub) => text(&spec.full_name(sub)),
            None => text(&spec.name.to_lowercase()),
        },
        Reply::Int(sub.map_or(spec.arity(), |sub| docs::subcommand_arity(&spec, sub))),
        Reply::Set(flags.into_iter().flatten().map(Reply::Simple).collect()),
        Reply::Int(first),
        Reply::Int(last),
        Reply::Int(step),
        Reply::Set(
            categories
                .map(|group| Reply::Simple(group.category))
                .collect(),
        ),
        // There are no tips.
        Reply::Array(Vec::new()),
        Reply::Set(key_specs(keys, &uses)),
        Reply::Array(
            subcommands
                .iter()
                .map(|sub| info(whole, Some(sub)))
                .collect(),
        ),
    ])
}

/// What `COMMAND INFO` says about `name`, which may be `config|get`.
fn info_of(name: &[u8]) -> Reply {
    let mut parts = name.splitn(2, |&b| b == b'|');
    let spec = parts.next().and_then(table::lookup);

    match (spec, parts.next()) {
        (Some(spec), None) => info(spec, None),
        (Some(spec), Some(sub)) => spec
            .command
            .subcommands()
            .iter()
            .find(|known| sub.eq_ignore_ascii_case(known.as_bytes()))
            .map_or(Reply::NullArray, |sub| info(spec, Some(sub))),
        (None, _) => Reply::NullArray,
    }
}

/// Where some of the keys of a command begin.
enum Begin {
    /// At this argument.
    Index(i64),
    /// After this word, which is looked for from this argument on.
    Keyword(&'static str, i64),
    /// Only known by reading the options.
    Unknown,
}

/// Which arguments are keys, counted from where they begin.
enum Find {
    /// Up to this one, or if negative counted from the end; every so many; and
    /// only one part in so many of the rest, if not 0.
    Range(i64, i64, i64),
    /// As many as the first says, after it, every so many.
    Counted(i64),
    Unknown,
}

/// The keys of a command for clients that look for them themselves.
fn key_specs(keys: Keys, uses: &[&'static str]) -> Vec<Reply> {
    const ONE: Find = Find::Range(0, 1, 0);

    let (first, rest) = (Begin::Index(1), Begin::Index(2));
    let found = match keys {
        Keys::None => vec![],
        Keys::First => vec![(first, ONE)],
        Keys::Second => vec![(rest, ONE)],
        Keys::Two => vec![(first, ONE), (rest, ONE)],
        Keys::All => vec![(first, Find::Range(-1, 1, 0))],
        Keys::AllButLast => vec![(first, Find::Range(-2, 1, 0))],
        Keys::Pairs => vec![(first, Find::Range(-1, 2, 0))],
        Keys::CountedPairs => vec![(first, Find::Counted(2))],
        Keys::Counted(at) => {
            let at = i64::try_from(at).unwrap_or(i64::MAX);
            vec![(Begin::Index(at), Find::Counted(1))]
        }
        Keys::Migrated => vec![
            (Begin::Index(3), ONE),
            // From the end on, as a password may be that word, too.
            (Begin::Keyword("KEYS", -2), Find::Range(-1, 1, 0)),
        ],
        Keys::Stored => vec![(first, ONE), (rest, Find::Counted(1))],
        Keys::AllFromSecond => vec![(rest, ONE), (Begin::Index(3), Find::Range(-1, 1, 0))],
        Keys::Sorted => vec![(first, ONE), (Begin::Unknown, Find::Unknown)],
        Keys::Radius(options) => {
            let from = i64::try_from(options).unwrap_or(i64::MAX);
            vec![
                (first, ONE),
                (Begin::Keyword("STORE", from), ONE),
                (Begin::Keyword("STOREDIST", from), ONE),
            ]
        }
        Keys::Streams => vec![(Begin::Keyword("STREAMS", 1), Find::Range(-1, 1, 2))],
    };
    let part = |kind: &'static str, spec: Vec<(&str, Reply)>| {
        let spec = spec
            .into_iter()
            .flat_map(|(name, value)| [text(name), value]);
        Reply::Map(vec![
            text("type"),
            text(kind),
            text("spec"),
            Reply::Map(spec.collect()),
        ])
    };

    found
        .into_iter()
        .enumerate()
        .map(|(i, (begin, find))| {
            let used = uses.get(i).or(uses.last()).copied().unwrap_or_default();
            let begin = match begin {
                Begin::Index(at) => part("index", vec![("index", Reply::Int(at))]),
                Begin::Keyword(word, from) => part(
                    "keyword",
                    vec![("keyword", text(word)), ("startfrom", Reply::Int(from))],
                ),
                Begin::Unknown => part("unknown", vec![]),
            };
            let find = match find {
                Find::Range(last, step, limit) => part(
                    "range",
                    vec![
                        ("lastkey", Reply::Int(last)),
                        ("keystep", Reply::Int(step)),
                        ("limit", Reply::Int(limit)),
                    ],
                ),
                Find::Counted(step) => part(
                    "keynum",
                    vec![
                        ("keynumidx", Reply::Int(0)),
                        ("firstkey", Reply::Int(1)),
                        ("keystep", Reply::Int(step)),
                    ],
                ),
                Find::Unknown => part("unknown", vec![]),
            };
            Reply::Map(vec![
                text("flags"),
                Reply::Set(used.split_whitespace().map(Reply::Simple).collect()),
                text("begin_search"),
                begin,
                text("find_keys"),
                find,
            ])
        })
        .collect()
}

/// The names of every command, each followed by those of its subcommands.
fn names() -> impl Iterator<Item = String> {
    table::COMMANDS.iter().flat_map(|c| {
        let subs = c.command.subcommands().iter().map(|sub| c.full_name(sub));
        std::iter::once(c.name.to_lowercase()).chain(subs)
    })
}

fn every_command() -> Reply {
    Reply::Array(table::COMMANDS.iter().map(|c| info(c, None)).collect())
}

/// `COMMAND [COUNT | LIST | INFO | GETKEYS | GETKEYSANDFLAGS | DOCS]`
fn introspect(args: &[Bytes]) -> Result {
    let Some(sub) = args.get(1) else {
        return Ok(every_command());
    };

    match (sub.to_ascii_uppercase().as_slice(), &args[2..]) {
        (b"COUNT", []) => Ok(Reply::count(table::COMMANDS.len())),
        (b"INFO", []) => Ok(every_command()),
        (b"INFO", names) => Ok(Reply::Array(
            names.iter().map(|name| info_of(name)).collect(),
        )),
        (b"LIST", filter) => {
            let found: Vec<String> = match filter {
                [] => names().collect(),
                [by, kind, wanted] if by.eq_ignore_ascii_case(b"FILTERBY") => {
                    match kind.to_ascii_uppercase().as_slice() {
                        b"PATTERN" => {
                            let pattern = wanted.to_ascii_lowercase();
                            names()
                                .filter(|name| glob::matches(&pattern, name.as_bytes()))
                                .collect()
                        }
                        b"ACLCAT" => {
                            let group = std::str::from_utf8(wanted).ok();
                            let group = group.and_then(table::Group::named);
                            group.map_or_else(Vec::new, table::Group::commands)
                        }
                        // There are no modules.
                        b"MODULE" => Vec::new(),
                        _ => return Err(Error::Syntax),
                    }
                }
                _ => return Err(Error::Syntax),
            };
            Ok(Reply::Array(found.iter().map(|n| text(n)).collect()))
        }
        (b"DOCS", names) => Ok(docs::reply(names)),
        (b"GETKEYS", command @ [_, ..]) => {
            let keys = keys_in(command)?.into_iter();
            Ok(Reply::Array(
                keys.map(|(key, _)| Reply::Bulk(key.to_vec())).collect(),
            ))
        }
        (b"GETKEYSANDFLAGS", command @ [_, ..]) => {
            let keys = keys_in(command)?.into_iter().map(|(key, uses)| {
                let uses = uses.split_whitespace().map(Reply::Simple).collect();
                Reply::Array(vec![Reply::Bulk(key.to_vec()), Reply::Set(uses)])
            });
            Ok(Reply::Array(keys.collect()))
        }
        _ => Err(Error::Other(
            "ERR unknown COMMAND subcommand or wrong number of arguments",
        )),
    }
}

/// The keys in a command, which is not run, and how it would use them.
fn keys_in(command: &[Bytes]) -> std::result::Result<Vec<(&[u8], &'static str)>, Error> {
    let spec = table::lookup(&command[0]).ok_or(Error::Other("ERR Invalid command specified"))?;

    if !spec.accepts(command.len()) {
        return Err(Error::Other(
            "ERR Invalid number of arguments specified for command",
        ));
    }

    let keys = docs::keys_used(spec, command);

    if keys.is_empty() {
        return Err(Error::Other("ERR The command has no key arguments"));
    }

    Ok(keys)
}

/// The server switches the protocol and fills in `proto`.
fn hello(args: &[Bytes]) -> Result {
    if let Some(version) = args.get(1)
        && version != b"2"
        && version != b"3"
    {
        return Ok(Reply::Error("NOPROTO unsupported protocol version".into()));
    }
    let text = |s: &str| Reply::Bulk(s.as_bytes().to_vec());
    Ok(Reply::Map(vec![
        text("server"),
        text("mq-kv"),
        text("version"),
        text(env!("CARGO_PKG_VERSION")),
        text("proto"),
        Reply::Int(2),
        text("mode"),
        text("standalone"),
        text("role"),
        text("master"),
    ]))
}
