//! `XGROUP`, which makes and changes groups, and `XACK`.

use super::super::parse_id;
use crate::command::table::GroupVerb;
use crate::command::{Context, Error, Result, parse_int, typed, typed_or_insert};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{Group, Stream, StreamId};

/// An ID, or `$` for the newest of the stream.
fn position(text: &[u8], stream: Option<&Stream>) -> std::result::Result<StreamId, Error> {
    match text {
        b"$" => Ok(stream.map_or(StreamId::MIN, |s| s.log.last_id())),
        text => parse_id(text),
    }
}

/// `[ENTRIESREAD n]`, where -1 says it is not known.
fn entries_read(options: &[Bytes]) -> std::result::Result<Option<u64>, Error> {
    match options {
        [] => Ok(None),
        [word, n] if word.eq_ignore_ascii_case(b"ENTRIESREAD") => match parse_int(n)? {
            -1 => Ok(None),
            n => u64::try_from(n)
                .map(Some)
                .map_err(|_| Error::Other("ERR value for ENTRIESREAD must be positive or -1")),
        },
        _ => Err(Error::Syntax),
    }
}

/// What one `XGROUP` asks for, read before anything is looked at.
enum Change<'a> {
    Create {
        start: &'a [u8],
        make_stream: bool,
        read: Option<u64>,
    },
    SetId {
        to: &'a [u8],
        read: Option<u64>,
    },
    Destroy,
    CreateConsumer(&'a [u8]),
    DeleteConsumer(&'a [u8]),
}

impl<'a> Change<'a> {
    /// Reads the subcommand and what follows the key and group.
    fn parse(subcommand: &[u8], rest: &'a [Bytes]) -> std::result::Result<Self, Error> {
        let verb = GroupVerb::parse(subcommand).ok_or(Error::Syntax)?;

        Ok(match (verb, rest) {
            (GroupVerb::Create, [start, options @ ..]) => {
                let make_stream = options
                    .first()
                    .is_some_and(|w| w.eq_ignore_ascii_case(b"MKSTREAM"));
                Self::Create {
                    start,
                    make_stream,
                    read: entries_read(&options[usize::from(make_stream)..])?,
                }
            }
            (GroupVerb::Create, []) => return Err(Error::Arity),
            (GroupVerb::SetId, [to, options @ ..]) => Self::SetId {
                to,
                read: entries_read(options)?,
            },
            (GroupVerb::Destroy, []) => Self::Destroy,
            (GroupVerb::CreateConsumer, [consumer]) => Self::CreateConsumer(consumer),
            (GroupVerb::DeleteConsumer, [consumer]) => Self::DeleteConsumer(consumer),
            _ => return Err(Error::Syntax),
        })
    }
}

const MISSING_KEY: Error = Error::Other(
    "ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want \
     to use the MKSTREAM option to create an empty stream automatically.",
);

/// `XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER key group ...`
pub(in crate::command::stream) fn manage(
    ctx: &mut Context,
    subcommand: &[u8],
    args: &[Bytes],
) -> Result {
    let [key, name, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let change = Change::parse(subcommand, rest)?;

    if let Change::Create {
        start,
        make_stream,
        read,
    } = change
    {
        return create(ctx, key, name, start, make_stream, read);
    }

    let now = ctx.now;
    let Some(stream) = typed!(ctx, key, Stream) else {
        return Err(MISSING_KEY);
    };

    if let Change::Destroy = change {
        let destroyed = stream.groups.remove(name).is_some();

        if destroyed {
            ctx.log.xgroup_destroy(key, name);
        }

        return Ok(Reply::Int(destroyed.into()));
    }

    let newest = stream.log.last_id();
    let Some(group) = stream.groups.get_mut(name) else {
        return Err(Error::Named(format!(
            "NOGROUP No such consumer group '{}' for key name '{}'",
            String::from_utf8_lossy(name),
            String::from_utf8_lossy(key)
        )));
    };

    match change {
        Change::SetId { to, read } => {
            let id = match to {
                b"$" => newest,
                id => parse_id(id)?,
            };
            group.last_delivered = id;
            group.entries_read = read;
            ctx.log.xgroup_set_id(key, name, id, read);
            Ok(Reply::ok())
        }
        Change::CreateConsumer(consumer) => {
            let new = group.touch(consumer, now);

            if new {
                ctx.log.xgroup_create_consumer(key, name, consumer);
            }

            Ok(Reply::Int(new.into()))
        }
        Change::DeleteConsumer(consumer) => {
            let existed = group.consumers().contains_key(consumer);
            let pending = group.remove_consumer(consumer);

            if existed {
                ctx.log.xgroup_delete_consumer(key, name, consumer);
            }

            Ok(Reply::count(pending))
        }
        // Both returned above.
        Change::Create { .. } | Change::Destroy => Err(Error::Syntax),
    }
}

/// `XGROUP CREATE key group id|$ [MKSTREAM] [ENTRIESREAD n]`
fn create(
    ctx: &mut Context,
    key: &[u8],
    name: &[u8],
    start: &[u8],
    make_stream: bool,
    read: Option<u64>,
) -> Result {
    let existing = typed!(ctx, key, Stream);

    if existing.is_none() && !make_stream {
        return Err(MISSING_KEY);
    }

    let id = position(start, existing.as_deref().map(|s| &**s))?;

    if existing.is_some_and(|s| s.groups.contains_key(name)) {
        return Err(Error::Other("BUSYGROUP Consumer Group name already exists"));
    }

    typed_or_insert!(ctx, key, Stream)
        .groups
        .insert(name.to_vec(), Group::new(id, read));
    ctx.log.xgroup_create(key, name, id, read);
    Ok(Reply::ok())
}

/// `XACK key group id...`
pub(in crate::command::stream) fn acknowledge(
    ctx: &mut Context,
    args: &[Bytes],
    key: &[u8],
    name: &[u8],
    ids: &[Bytes],
) -> Result {
    // Without the group, the IDs are not looked at.
    if typed!(ctx, key, Stream).is_none_or(|s| !s.groups.contains_key(name)) {
        return Ok(Reply::Int(0));
    }

    let ids = ids
        .iter()
        .map(|id| parse_id(id))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let Some(group) = typed!(ctx, key, Stream).and_then(|s| s.groups.get_mut(name)) else {
        return Ok(Reply::Int(0));
    };
    let count = ids.into_iter().filter(|&id| group.acknowledge(id)).count();

    if count > 0 {
        ctx.record(args);
    }

    Ok(Reply::count(count))
}
