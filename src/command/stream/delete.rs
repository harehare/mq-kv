//! `XDELEX` and `XACKDEL`: deleting entries with a say in what the groups that
//! have not acknowledged them are left with.

use super::{Context, Error, Result, parse_id, parse_int, typed};
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{Stream, StreamId};

/// What becomes of the pending entries that name a deleted one.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// They stay.
    Keep,
    /// They go too.
    Drop,
    /// An entry that any group still has to acknowledge is not deleted.
    Acknowledged,
}

/// What is told of each ID.
#[derive(Clone, Copy, PartialEq)]
enum Outcome {
    Missing = -1,
    Deleted = 1,
    StillWanted = 2,
}

/// `[KEEPREF|DELREF|ACKED] IDS n id...`
fn parse(options: &[Bytes]) -> std::result::Result<(Mode, Vec<StreamId>), Error> {
    let mode = options
        .first()
        .and_then(|word| match word.to_ascii_uppercase().as_slice() {
            b"KEEPREF" => Some(Mode::Keep),
            b"DELREF" => Some(Mode::Drop),
            b"ACKED" => Some(Mode::Acknowledged),
            _ => None,
        });
    let rest = &options[usize::from(mode.is_some())..];
    let [word, count, ids @ ..] = rest else {
        return Err(Error::Syntax);
    };

    if !word.eq_ignore_ascii_case(b"IDS") {
        return Err(Error::Syntax);
    }

    let count = parse_int(count)
        .ok()
        .filter(|&n| n > 0)
        .ok_or(Error::Other("ERR Number of IDs must be a positive integer"))?;

    if count.unsigned_abs() != ids.len() as u64 {
        return Err(Error::Syntax);
    }

    let ids = ids
        .iter()
        .map(|id| parse_id(id))
        .collect::<std::result::Result<_, _>>()?;
    Ok((mode.unwrap_or(Mode::Keep), ids))
}

/// What was done, to be logged as the plain commands it amounts to.
#[derive(Default)]
struct Done {
    acknowledged: Vec<(Bytes, Vec<StreamId>)>,
    deleted: Vec<StreamId>,
}

/// Deletes `ids`, first acknowledging them for `target`, if there is one, and
/// then only those it had pending.
fn delete(
    stream: &mut Stream,
    target: Option<&[u8]>,
    mode: Mode,
    ids: &[StreamId],
) -> (Vec<Outcome>, Done) {
    let mut outcomes = vec![Outcome::Deleted; ids.len()];
    let mut had = vec![false; ids.len()];
    let mut done = Done::default();

    if let Some(name) = target
        && let Some(group) = stream.groups.get_mut(name)
    {
        let mut acknowledged = Vec::new();

        for (i, &id) in ids.iter().enumerate() {
            had[i] = group.acknowledge(id);

            if had[i] {
                acknowledged.push(id);
            } else {
                outcomes[i] = Outcome::Missing;
            }
        }

        done.acknowledged.push((name.to_vec(), acknowledged));
    }

    if mode != Mode::Keep {
        // Before anything goes, as deleting changes what exists.
        let exists: Vec<bool> = ids.iter().map(|&id| stream.log.get(id).is_some()).collect();
        let others = stream
            .groups
            .iter_mut()
            .filter(|(name, _)| Some(name.as_slice()) != target);

        for (name, group) in others {
            let mut acknowledged = Vec::new();

            for (i, &id) in ids.iter().enumerate() {
                if outcomes[i] != Outcome::Deleted {
                    continue;
                }

                if mode == Mode::Drop {
                    if group.acknowledge(id) {
                        acknowledged.push(id);
                    }
                } else if group.pending().contains_key(&id)
                    || (exists[i] && id > group.last_delivered)
                {
                    outcomes[i] = Outcome::StillWanted;
                }
            }

            if !acknowledged.is_empty() {
                done.acknowledged.push((name.clone(), acknowledged));
            }
        }
    }

    for (i, &id) in ids.iter().enumerate() {
        if outcomes[i] != Outcome::Deleted {
            continue;
        }

        if stream.log.delete(id) {
            done.deleted.push(id);
        } else if !had[i] {
            outcomes[i] = Outcome::Missing;
        }
    }

    (outcomes, done)
}

/// `XDELEX key options` and, with a group, `XACKDEL key group options`.
pub(super) fn execute(
    ctx: &mut Context,
    key: &[u8],
    target: Option<&[u8]>,
    options: &[Bytes],
) -> Result {
    let stream = typed!(ctx, key, Stream);
    let (mode, ids) = parse(options)?;
    let missing = |ids: &[StreamId]| vec![Outcome::Missing; ids.len()];
    let (outcomes, done) = match stream {
        Some(stream) if target.is_none_or(|name| stream.groups.contains_key(name)) => {
            delete(stream, target, mode, &ids)
        }
        _ => (missing(&ids), Done::default()),
    };

    for (group, ids) in &done.acknowledged {
        ctx.log.xack(key, group, ids);
    }

    ctx.log.xdel(key, &done.deleted);
    Ok(Reply::Array(
        outcomes.into_iter().map(|o| Reply::Int(o as i64)).collect(),
    ))
}
