use super::table::HashCmd;
use super::{Context, Error, Result, bulks, parse_int, scan_reply, typed, typed_or_insert};
use crate::db::Bytes;
use crate::resp::Reply;

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: HashCmd, args: &[Bytes]) -> Result {
    use HashCmd as C;

    match (command, args) {
        (C::Hset, [_, key, pairs @ ..]) if !pairs.is_empty() && pairs.len() % 2 == 0 => {
            let hash = typed_or_insert!(ctx, key, Hash);
            let added = pairs
                .chunks(2)
                .filter(|p| hash.insert(p[0].clone(), p[1].clone()).is_none())
                .count();
            ctx.record(args);
            Ok(Reply::Int(added as i64))
        }
        (C::Hget, [_, key, field]) => Ok(typed!(ctx, key, Hash)
            .and_then(|h| h.get(field))
            .map_or(Reply::Null, |v| Reply::Bulk(v.clone()))),
        (C::Hexists, [_, key, field]) => Ok(Reply::Int(
            typed!(ctx, key, Hash)
                .is_some_and(|h| h.contains_key(field))
                .into(),
        )),
        (C::Hdel, [_, key, fields @ ..]) if !fields.is_empty() => {
            let removed = match typed!(ctx, key, Hash) {
                Some(h) => fields.iter().filter(|f| h.remove(*f).is_some()).count(),
                None => 0,
            };

            if removed > 0 {
                ctx.remove_if_empty(key);
                ctx.record(args);
            }

            Ok(Reply::Int(removed as i64))
        }
        (C::Hlen, [_, key]) => Ok(Reply::Int(
            typed!(ctx, key, Hash).map_or(0, |h| h.len() as i64),
        )),
        (C::Hgetall, [_, key]) => Ok(typed!(ctx, key, Hash)
            .map_or(Reply::Array(Vec::new()), |h| {
                bulks(h.iter().flat_map(|(k, v)| [k, v]))
            })),
        (C::Hkeys, [_, key]) => {
            Ok(typed!(ctx, key, Hash).map_or(Reply::Array(Vec::new()), |h| bulks(h.keys())))
        }
        (C::Hvals, [_, key]) => {
            Ok(typed!(ctx, key, Hash).map_or(Reply::Array(Vec::new()), |h| bulks(h.values())))
        }
        (C::Hincrby, [_, key, field, by]) => {
            let by = parse_int(by)?;

            let current = match typed!(ctx, key, Hash).and_then(|h| h.get(field)) {
                Some(v) => parse_int(v)?,
                None => 0,
            };

            let next = current
                .checked_add(by)
                .ok_or(Error::Other("ERR increment or decrement would overflow"))?;
            typed_or_insert!(ctx, key, Hash).insert(field.clone(), next.to_string().into_bytes());
            ctx.record(args);
            Ok(Reply::Int(next))
        }
        (C::Hsetnx, [_, key, field, value]) => {
            let hash = typed_or_insert!(ctx, key, Hash);
            let absent = !hash.contains_key(field);

            if absent {
                hash.insert(field.clone(), value.clone());
                ctx.record(args);
            }

            Ok(Reply::Int(absent.into()))
        }
        (C::Hmget, [_, key, fields @ ..]) => {
            let hash = typed!(ctx, key, Hash);
            Ok(Reply::Array(
                fields
                    .iter()
                    .map(|f| {
                        hash.as_ref()
                            .and_then(|h| h.get(f))
                            .map_or(Reply::Null, |v| Reply::Bulk(v.clone()))
                    })
                    .collect(),
            ))
        }
        (C::Hstrlen, [_, key, field]) => Ok(Reply::Int(
            typed!(ctx, key, Hash)
                .and_then(|h| h.get(field))
                .map_or(0, |v| v.len() as i64),
        )),
        (C::Hscan, [_, key, cursor, options @ ..]) => {
            let hash = typed!(ctx, key, Hash);
            let items = hash.iter().flat_map(|h| h.iter());
            scan_reply(cursor, options, items.map(|(f, v)| (f, Some(v.clone()))))
        }
        _ => Err(Error::Arity),
    }
}
