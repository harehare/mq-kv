//! What client libraries send while connecting.

use super::table::KeyPositions;
use super::table::{self, Category, ConnectionCmd, Spec};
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

/// What `COMMAND` says about one command, in Valkey's order.
fn info(spec: &Spec) -> Reply {
    let KeyPositions {
        first,
        last,
        step,
        movable,
    } = spec.key_positions();
    let (flag, category) = match spec.category {
        Category::Read => (Some("readonly"), "@read"),
        Category::Write => (Some("write"), "@write"),
        Category::Admin => (Some("admin"), "@admin"),
        Category::PubSub => (Some("pubsub"), "@pubsub"),
        Category::Connection => (None, "@connection"),
    };
    let flags = [
        flag,
        spec.grows.then_some("denyoom"),
        spec.blocks.map(|_| "blocking"),
        movable.then_some("movablekeys"),
    ];
    let mut categories = vec![Reply::Simple(category)];

    if spec.dangerous {
        categories.push(Reply::Simple("@dangerous"));
    }

    Reply::Array(vec![
        text(&spec.name.to_lowercase()),
        Reply::Int(spec.arity()),
        Reply::Array(flags.into_iter().flatten().map(Reply::Simple).collect()),
        Reply::Int(first),
        Reply::Int(last),
        Reply::Int(step),
        Reply::Array(categories),
        // Tips, key specifications and subcommands are not described.
        Reply::Array(Vec::new()),
        Reply::Array(Vec::new()),
        Reply::Array(Vec::new()),
    ])
}

/// `COMMAND [COUNT | LIST | INFO | GETKEYS | GETKEYSANDFLAGS | DOCS]`
fn introspect(args: &[Bytes]) -> Result {
    let Some(sub) = args.get(1) else {
        return Ok(Reply::Array(table::COMMANDS.iter().map(info).collect()));
    };

    match (sub.to_ascii_uppercase().as_slice(), &args[2..]) {
        (b"COUNT", []) => Ok(Reply::count(table::COMMANDS.len())),
        (b"INFO", []) => Ok(Reply::Array(table::COMMANDS.iter().map(info).collect())),
        (b"INFO", names) => Ok(Reply::Array(
            names
                .iter()
                .map(|name| table::lookup(name).map_or(Reply::NullArray, info))
                .collect(),
        )),
        (b"LIST", filter) => {
            let all = table::COMMANDS.iter();
            let found: Vec<String> = match filter {
                [] => all.map(|c| c.name.to_lowercase()).collect(),
                [by, kind, wanted] if by.eq_ignore_ascii_case(b"FILTERBY") => {
                    match kind.to_ascii_uppercase().as_slice() {
                        b"PATTERN" => {
                            let pattern = wanted.to_ascii_lowercase();
                            all.flat_map(|c| {
                                let subs = c.command.subcommands().iter();
                                let subs = subs.map(|sub| c.full_name(sub));
                                std::iter::once(c.name.to_lowercase()).chain(subs)
                            })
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
