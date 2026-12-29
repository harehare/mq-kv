//! Path hash commands.

use super::table::PathHashCmd;
use super::{
    Context, Error, ReplySize, Result, ScanArgs, bulks, parse_int, typed, typed_or_insert,
};
use crate::db::{Bytes, Hash};
use crate::entry::Trailing;
use crate::resp::Reply;

/// The paths one `PHPATHSCAN` or `PHPREFIXES` gives when not told.
const SCAN_COUNT: usize = 10;

/// A count of at least `least`.
fn at_least(arg: &[u8], least: i64) -> std::result::Result<usize, Error> {
    let number = parse_int(arg)?;

    if number < least {
        return Err(Error::Other(if least == 0 {
            "ERR value is out of range, value must between 0 and 9223372036854775807"
        } else {
            "ERR value is out of range, value must between 1 and 9223372036854775807"
        }));
    }

    Ok(usize::try_from(number).unwrap_or(usize::MAX))
}

/// `FIELDS n` and what follows it, `width` arguments for each of the `n`. What is
/// left after those comes back too.
fn fields(args: &[Bytes], width: usize) -> std::result::Result<(&[Bytes], &[Bytes]), Error> {
    let [keyword, count, rest @ ..] = args else {
        return Err(Error::Syntax);
    };

    if !keyword.eq_ignore_ascii_case(b"FIELDS") {
        return Err(Error::Syntax);
    }

    at_least(count, 1)?
        .checked_mul(width)
        .and_then(|length| rest.split_at_checked(length))
        .ok_or(Error::Syntax)
}

fn pairs(args: &[Bytes]) -> impl Iterator<Item = (&[u8], &[u8])> {
    let (pairs, _) = args.as_chunks::<2>();
    pairs.iter().map(|[a, b]| (a.as_slice(), b.as_slice()))
}

/// The values of `names`, a null for each that is not there.
fn values(hash: Option<&Hash>, names: &[Bytes]) -> impl Iterator<Item = Reply> {
    names.iter().map(move |name| {
        hash.and_then(|h| h.get(name))
            .map_or(Reply::Null, |v| Reply::Bulk(v.to_vec()))
    })
}

fn all(hash: &Hash) -> Reply {
    let bulk = |v: &[u8]| Reply::Bulk(v.to_vec());
    Reply::Map(hash.iter().flat_map(|(f, v)| [bulk(f), bulk(v)]).collect())
}

/// `PHSET key path [FNX|FXX] FIELDS n field value...`
fn set(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key, path, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    // Whether the fields all have to be there already, or none of them.
    let (required, rest) = match rest {
        [word, rest @ ..] if word.eq_ignore_ascii_case(b"FNX") => (Some(false), rest),
        [word, rest @ ..] if word.eq_ignore_ascii_case(b"FXX") => (Some(true), rest),
        _ => (None, rest),
    };
    let (given, left) = fields(rest, 2)?;

    if !left.is_empty() {
        return Err(Error::Syntax);
    }

    let hash = typed!(ctx, key, PathHash).and_then(|p| p.get(path));

    if let Some(required) = required
        && pairs(given).any(|(f, _)| hash.is_some_and(|h| h.contains_key(f)) != required)
    {
        return Ok(Reply::Null);
    }

    typed_or_insert!(ctx, key, PathHash).insert(path, pairs(given));
    ctx.record(args);
    Ok(Reply::ok())
}

/// `PHMSET key path FIELDS n field value... [path FIELDS ...]`
fn set_many(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let mut rest = rest;
    let mut paths = Vec::new();

    while let [path, after @ ..] = rest {
        let (given, left) = fields(after, 2)?;
        paths.push((path, given));
        rest = left;
    }

    // Nothing is stored unless all of it is understood.
    let hash = typed_or_insert!(ctx, key, PathHash);

    for (path, given) in paths {
        hash.insert(path, pairs(given));
    }

    ctx.record(args);
    Ok(Reply::ok())
}

/// `PHMGET key path FIELDS n field... [path FIELDS ...]`
fn get_many(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let paths = typed!(ctx, key, PathHash);
    let mut rest = rest;
    let mut size = ReplySize::default();
    let mut out = Vec::new();

    while let [path, after @ ..] = rest {
        let (names, left) = fields(after, 1)?;
        let hash = paths.as_ref().and_then(|p| p.get(path));
        out.extend(size.gather(values(hash, names))?);
        rest = left;
    }

    Ok(Reply::Array(out))
}

/// `PHPATHSCAN`'s cursor: `0` to start, or `1:` and the last path given, in hex.
fn after(cursor: &[u8]) -> std::result::Result<Option<Bytes>, Error> {
    const INVALID: Error = Error::Other("ERR invalid cursor");

    if cursor == b"0" {
        return Ok(None);
    }

    let hex = cursor.strip_prefix(b"1:").ok_or(INVALID)?;
    let digit = |b: u8| (b as char).to_digit(16).ok_or(INVALID);

    if hex.len() % 2 != 0 {
        return Err(INVALID);
    }

    let (digits, _) = hex.as_chunks::<2>();
    digits
        .iter()
        .map(|pair| Ok((digit(pair[0])? * 16 + digit(pair[1])?) as u8))
        .collect::<std::result::Result<_, _>>()
        .map(Some)
}

/// `PHPATHSCAN key cursor [PREFIX prefix] [COUNT count]`
fn scan_paths(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key, cursor, options @ ..] = args else {
        return Err(Error::Arity);
    };
    let last = after(cursor)?;
    let (mut prefix, mut count) = (None, None);
    let mut options = options.chunks(2);

    for option in &mut options {
        match option {
            [name, given] if name.eq_ignore_ascii_case(b"PREFIX") && prefix.is_none() => {
                prefix = Some(given.as_slice());
            }
            [name, given] if name.eq_ignore_ascii_case(b"COUNT") && count.is_none() => {
                count = Some(at_least(given, 1)?);
            }
            _ => return Err(Error::Syntax),
        }
    }

    let count = count.unwrap_or(SCAN_COUNT);

    if let (Some(prefix), Some(last)) = (prefix, &last)
        && !last.starts_with(prefix)
    {
        return Err(Error::Other(
            "ERR cursor does not belong to the requested prefix",
        ));
    }

    let mut size = ReplySize::default();
    let mut found = Vec::new();
    let mut next = b"0".to_vec();

    if let Some(paths) = typed!(ctx, key, PathHash) {
        let mut rest = paths.starting_with(prefix.unwrap_or_default(), last.as_deref());

        for (path, _) in rest.by_ref().take(count) {
            size.add(path.len())?;
            found.push(path);
        }

        if rest.next().is_some()
            && let Some(last) = found.last()
        {
            next = b"1:".to_vec();

            for byte in *last {
                next.extend_from_slice(format!("{byte:02x}").as_bytes());
            }
        }
    }

    Ok(Reply::Array(vec![Reply::Bulk(next), bulks(found)]))
}

/// What `PHPREFIXES` gives with each path.
enum With<'a> {
    Nothing,
    Everything,
    Fields(&'a [Bytes]),
}

/// `PHPREFIXES key query [LENGTHS] [WITHVALUES | FIELDS n field...] [COUNT n]
/// [MAXPATHLEN bytes] [EXCLUDESELF]`
fn prefixes(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key, query, options @ ..] = args else {
        return Err(Error::Arity);
    };
    let (mut lengths, mut exclude, mut with) = (false, false, With::Nothing);
    let (mut count, mut longest) = (None, None);
    let mut options = options;

    while let [name, rest @ ..] = options {
        let is = |word: &str| name.eq_ignore_ascii_case(word.as_bytes());
        let plain = matches!(with, With::Nothing);
        options = rest;

        if is("LENGTHS") && !lengths {
            lengths = true;
        } else if is("EXCLUDESELF") && !exclude {
            exclude = true;
        } else if is("WITHVALUES") && plain {
            with = With::Everything;
        } else if is("FIELDS") && plain {
            // The keyword is read again, with the count.
            let (names, left) = fields(&args[args.len() - rest.len() - 1..], 1)?;
            with = With::Fields(names);
            options = left;
        } else if is("COUNT") && count.is_none() {
            let [given, left @ ..] = rest else {
                return Err(Error::Syntax);
            };
            count = Some(at_least(given, 1)?);
            options = left;
        } else if is("MAXPATHLEN") && longest.is_none() {
            let [given, left @ ..] = rest else {
                return Err(Error::Syntax);
            };
            longest = Some(at_least(given, 0)?);
            options = left;
        } else {
            return Err(Error::Syntax);
        }
    }

    let Some(paths) = typed!(ctx, key, PathHash) else {
        return Ok(Reply::Array(Vec::new()));
    };
    let found = paths
        .prefixes_of(query, longest.unwrap_or(usize::MAX))
        .filter(|(path, _)| !exclude || *path != query.as_slice())
        .take(count.unwrap_or(usize::MAX))
        .map(|(path, hash)| {
            let path = if lengths {
                Reply::Int(path.len() as i64)
            } else {
                Reply::Bulk(path.to_vec())
            };

            match with {
                With::Nothing => path,
                With::Everything => Reply::Array(vec![path, all(hash)]),
                With::Fields(names) => Reply::Array(vec![
                    path,
                    Reply::Array(values(Some(hash), names).collect()),
                ]),
            }
        });

    Ok(Reply::Array(ReplySize::default().gather(found)?))
}

pub(super) fn execute(ctx: &mut Context, command: PathHashCmd, args: &[Bytes]) -> Result {
    use PathHashCmd as C;
    match (command, args) {
        (C::Phset, _) => set(ctx, args),
        (C::Phmset, _) => set_many(ctx, args),
        (C::Phget, [_, key, path, names @ ..]) => {
            let hash = typed!(ctx, key, PathHash).and_then(|p| p.get(path));
            let found = values(hash, names);
            Ok(Reply::Array(ReplySize::default().gather(found)?))
        }
        (C::Phmget, _) => get_many(ctx, args),
        (C::Phgetall, [_, key, path]) => Ok(typed!(ctx, key, PathHash)
            .and_then(|p| p.get(path))
            .map_or(Reply::Map(Vec::new()), all)),
        (C::Phdel, [_, key, path, names @ ..]) => {
            let removed = match typed!(ctx, key, PathHash) {
                None => 0,
                Some(paths) if names.is_empty() => usize::from(paths.remove(path)),
                Some(paths) => paths.remove_fields(path, names),
            };

            if removed > 0 {
                ctx.record(args);
                ctx.remove_if_empty(key);
            }

            Ok(Reply::Int(removed as i64))
        }
        (C::Phpathdel, [_, key, path, options @ ..]) => {
            let under = match options {
                [] => false,
                [word] if word.eq_ignore_ascii_case(b"WITHSUBPATHS") => true,
                _ => return Err(Error::Syntax),
            };
            let removed = match typed!(ctx, key, PathHash) {
                None => 0,
                Some(paths) if under => paths.remove_under(path),
                Some(paths) => usize::from(paths.remove(path)),
            };

            if removed > 0 {
                ctx.record(args);
                ctx.remove_if_empty(key);
            }

            Ok(Reply::Int(removed as i64))
        }
        (C::Phpathexists, [_, key, path]) => Ok(Reply::Int(i64::from(
            typed!(ctx, key, PathHash).is_some_and(|p| p.get(path).is_some()),
        ))),
        (C::Phpathcount, [_, key, options @ ..]) => {
            let prefix = match options {
                [] => None,
                [word, prefix] if word.eq_ignore_ascii_case(b"PREFIX") => Some(prefix),
                _ => return Err(Error::Syntax),
            };
            let count = typed!(ctx, key, PathHash).map_or(0, |paths| match prefix {
                None => paths.len(),
                Some(prefix) => paths.starting_with(prefix, None).count(),
            });
            Ok(Reply::Int(count as i64))
        }
        (C::Phpathscan, _) => scan_paths(ctx, args),
        (C::Phprefixes, _) => prefixes(ctx, args),
        (C::Phscan, [_, key, path, cursor, options @ ..]) => {
            let hash = typed!(ctx, key, PathHash).and_then(|p| p.get(path));

            for option in options.chunks(2) {
                if let [name, count] = option
                    && name.eq_ignore_ascii_case(b"COUNT")
                {
                    at_least(count, 1)?;
                }
            }

            Ok(
                ScanArgs::parse(cursor, options)?.run::<Trailing>(|cursor, count, visit| {
                    hash.map_or(0, |h| h.scan(cursor, count, visit))
                }),
            )
        }
        _ => Err(Error::Arity),
    }
}
