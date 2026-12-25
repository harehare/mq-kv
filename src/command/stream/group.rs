//! Consumer groups. What a read or a claim changes is logged as the claims and
//! group positions it amounts to, as replaying the read itself could give out
//! other entries.

mod claim;
mod deliver;
mod inspect;
mod manage;

pub(super) use claim::{auto_claim, claim};
pub(super) use deliver::read;
pub(super) use inspect::{info, pending};
pub(super) use manage::{acknowledge, manage};

use crate::command::{Context, Error, typed};
use crate::stream::Stream;

fn no_group(key: &[u8], group: &[u8]) -> Error {
    Error::Named(format!(
        "NOGROUP No such key '{}' or consumer group '{}'",
        String::from_utf8_lossy(key),
        String::from_utf8_lossy(group)
    ))
}

/// The stream at `key`, which must have the group `name`.
fn with_group<'a>(
    ctx: &'a mut Context,
    key: &[u8],
    name: &[u8],
) -> std::result::Result<&'a mut Stream, Error> {
    match typed!(ctx, key, Stream) {
        Some(stream) if stream.groups.contains_key(name) => Ok(stream),
        _ => Err(no_group(key, name)),
    }
}
