//! `XADD ... IDMP`, which does not add again what a producer sends twice, and
//! `XCFGSET`, which says for how long it remembers.

use super::super::{Context, Error, Result, parse_int, typed};
use super::parse_id;
use crate::db::Bytes;
use crate::resp::Reply;
use crate::stream::{Dedup, DedupConfig, StreamId};
use aws_lc_rs::digest;
use std::borrow::Cow;

/// The option of `XCFGSET` that logs and rewrites restore an ID with. It
/// carries the time, as they are run again later.
const RECORD: &[u8] = b"IDMP-RECORD";

/// How `XADD` was told to know a message it has seen.
#[derive(Clone, Copy)]
pub(super) enum Idempotent<'a> {
    /// `IDMP producer-id idempotent-id`
    Given { producer: &'a [u8], iid: &'a [u8] },
    /// `IDMPAUTO producer-id`: the ID is made from the fields.
    FromFields { producer: &'a [u8] },
}

impl<'a> Idempotent<'a> {
    /// Reads the option `word` starts, if it is one of these, and what follows.
    pub(super) fn parse(
        word: &[u8],
        args: &'a [Bytes],
    ) -> std::result::Result<Option<(Self, &'a [Bytes])>, Error> {
        let (found, rest) = if word.eq_ignore_ascii_case(b"IDMP") {
            let [producer, iid, rest @ ..] = args else {
                return Err(Error::Syntax);
            };
            (Self::Given { producer, iid }, rest)
        } else if word.eq_ignore_ascii_case(b"IDMPAUTO") {
            let [producer, rest @ ..] = args else {
                return Err(Error::Syntax);
            };
            (Self::FromFields { producer }, rest)
        } else {
            return Ok(None);
        };

        Ok(Some((found, rest)))
    }

    /// The producer, and the ID of a message with `fields`.
    pub(super) fn id(self, fields: &[Bytes]) -> (&'a [u8], Cow<'a, [u8]>) {
        match self {
            Self::Given { producer, iid } => (producer, Cow::Borrowed(iid)),
            Self::FromFields { producer } => (producer, Cow::Owned(hash(fields))),
        }
    }
}

/// 128 bits of the SHA-256 of the fields and values in their order, each after
/// its length, so that no two lists of them read alike.
fn hash(fields: &[Bytes]) -> Vec<u8> {
    let mut context = digest::Context::new(&digest::SHA256);

    for part in fields {
        context.update(&(part.len() as u64).to_le_bytes());
        context.update(part);
    }

    context.finish().as_ref()[..16].to_vec()
}

/// The command that remembers one ID again.
pub(crate) fn record_command(
    key: &[u8],
    producer: &[u8],
    iid: &[u8],
    id: StreamId,
    at: u64,
) -> Vec<Bytes> {
    vec![
        b"XCFGSET".to_vec(),
        key.to_vec(),
        RECORD.to_vec(),
        producer.to_vec(),
        iid.to_vec(),
        id.to_string().into_bytes(),
        at.to_string().into_bytes(),
    ]
}

/// The command that sets `config`.
pub(crate) fn config_command(key: &[u8], config: DedupConfig) -> Vec<Bytes> {
    vec![
        b"XCFGSET".to_vec(),
        key.to_vec(),
        b"IDMP-DURATION".to_vec(),
        config.duration_s.to_string().into_bytes(),
        b"IDMP-MAXSIZE".to_vec(),
        config.max_size.to_string().into_bytes(),
    ]
}

/// A number from 1 to `max`.
fn within(value: &[u8], max: u32, error: Error) -> std::result::Result<u32, Error> {
    let n = parse_int(value).ok().and_then(|n| u32::try_from(n).ok());
    n.filter(|n| (1..=max).contains(n)).ok_or(error)
}

/// `XCFGSET key [IDMP-DURATION seconds] [IDMP-MAXSIZE ids]`, which forgets the
/// IDs seen. What is not named keeps its value.
pub(super) fn configure(
    ctx: &mut Context,
    args: &[Bytes],
    key: &[u8],
    options: &[Bytes],
) -> Result {
    if let [word, producer, iid, id, at] = options
        && word.eq_ignore_ascii_case(RECORD)
    {
        let (id, at) = (parse_id(id)?, parse_int(at)?);
        let at = u64::try_from(at).map_err(|_| Error::Syntax)?;
        let Some(stream) = typed!(ctx, key, Stream) else {
            return Err(Error::Other("ERR no such key"));
        };
        let dedup = stream.dedup.get_or_insert_default();
        dedup.remember(producer, iid, id, at);
        ctx.record(args);
        return Ok(Reply::ok());
    }

    let (mut duration_s, mut max_size) = (None, None);

    for option in options.chunks(2) {
        let [name, value] = option else {
            return Err(Error::Syntax);
        };

        if name.eq_ignore_ascii_case(b"IDMP-DURATION") {
            let error = Error::Other("ERR invalid duration");
            duration_s = Some(within(value, DedupConfig::MAX_DURATION_S, error)?);
        } else if name.eq_ignore_ascii_case(b"IDMP-MAXSIZE") {
            let error = Error::Other("ERR invalid maxsize");
            max_size = Some(within(value, DedupConfig::MAX_SIZE, error)?);
        } else {
            return Err(Error::Syntax);
        }
    }

    if duration_s.is_none() && max_size.is_none() {
        return Err(Error::Syntax);
    }

    let Some(stream) = typed!(ctx, key, Stream) else {
        return Err(Error::Other("ERR no such key"));
    };
    let held = stream
        .dedup
        .as_ref()
        .map_or_else(Default::default, |d| d.config());
    let config = DedupConfig {
        duration_s: duration_s.unwrap_or(held.duration_s),
        max_size: max_size.unwrap_or(held.max_size),
    };
    stream.dedup = Some(Box::new(Dedup::new(config)));
    ctx.record(args);
    Ok(Reply::ok())
}
