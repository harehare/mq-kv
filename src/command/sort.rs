//! `SORT` and `SORT_RO`: the elements of a list, set or sorted set in order, by
//! themselves or by what other keys say of each, and optionally other keys'
//! values in place of them.

use std::cmp::Ordering;

use super::table::SortCmd;
use super::{Context, Error, ReplySize, Result, parse_float, parse_int};
use crate::db::{Bytes, Value};
use crate::list::{List, Side};
use crate::resp::Reply;

/// Elements in one logged `RPUSH`, so that no command grows without bound.
const BATCH: usize = 1024;

/// A key, or a field of a hash, with `*` standing for an element.
#[derive(Clone, Copy)]
enum Pattern<'a> {
    /// `#`: the element itself.
    Element,
    Key {
        before: &'a [u8],
        after: &'a [u8],
        /// From `->field`.
        field: Option<&'a [u8]>,
    },
    /// Without a `*` it names nothing.
    Nothing,
}

impl<'a> Pattern<'a> {
    fn parse(text: &'a [u8]) -> Self {
        if text == b"#" {
            return Self::Element;
        }

        let Some(star) = text.iter().position(|&b| b == b'*') else {
            return Self::Nothing;
        };
        let (before, rest) = (&text[..star], &text[star + 1..]);
        let arrow = rest.windows(2).position(|w| w == b"->");
        // An arrow with no field after it is part of the name.
        let (after, field) = match arrow {
            Some(at) if at + 2 < rest.len() => (&rest[..at], Some(&rest[at + 2..])),
            _ => (rest, None),
        };
        Self::Key {
            before,
            after,
            field,
        }
    }

    /// What it stands for with `element`, if that is there.
    fn lookup(self, ctx: &mut Context, element: &[u8]) -> Option<Bytes> {
        match self {
            Self::Element => Some(element.to_vec()),
            Self::Nothing => None,
            Self::Key {
                before,
                after,
                field,
            } => {
                let key = [before, element, after].concat();

                match (ctx.value(&key)?, field) {
                    (Value::Str(text), None) => Some(text.to_vec()),
                    (Value::Hash(hash), Some(field)) => hash.get(field).map(<[u8]>::to_vec),
                    _ => None,
                }
            }
        }
    }
}

/// What follows the key.
pub(crate) struct Options<'a> {
    /// The `BY` pattern, as written.
    by: Option<&'a [u8]>,
    /// The `GET` patterns, as written.
    gets: Vec<&'a [u8]>,
    descending: bool,
    alpha: bool,
    /// Offset and count, where a negative count is all of them.
    limit: (i64, i64),
    /// Where `STORE` puts the result.
    pub(crate) store: Option<&'a Bytes>,
}

impl<'a> Options<'a> {
    pub(crate) fn parse(args: &'a [Bytes]) -> std::result::Result<Self, Error> {
        let mut options = Self {
            by: None,
            gets: Vec::new(),
            descending: false,
            alpha: false,
            limit: (0, -1),
            store: None,
        };
        let mut args = args.iter();

        while let Some(word) = args.next() {
            let mut value = || args.next().ok_or(Error::Syntax);

            match word.to_ascii_uppercase().as_slice() {
                b"ASC" => options.descending = false,
                b"DESC" => options.descending = true,
                b"ALPHA" => options.alpha = true,
                b"LIMIT" => options.limit = (parse_int(value()?)?, parse_int(value()?)?),
                b"STORE" => options.store = Some(value()?),
                b"BY" => options.by = Some(value()?),
                b"GET" => options.gets.push(value()?),
                _ => return Err(Error::Syntax),
            }
        }

        Ok(options)
    }

    /// Whether it may read keys other than the ones named, which only a user
    /// with access to every key may ask for.
    pub(crate) fn reads_other_keys(&self) -> bool {
        !self.gets.is_empty() || self.by.is_some_and(|by| by.contains(&b'*'))
    }
}

/// An element with what it is ordered by.
struct Item {
    element: Bytes,
    number: f64,
    /// For `ALPHA` with `BY`: the value found, which comes first when missing.
    text: Option<Bytes>,
}

/// The elements in the order they are kept, and whether that means anything.
fn elements(ctx: &mut Context, key: &[u8]) -> std::result::Result<(Vec<Bytes>, bool), Error> {
    Ok(match ctx.value(key) {
        None => (Vec::new(), true),
        Some(Value::List(list)) => (list.iter().map(<[u8]>::to_vec).collect(), true),
        Some(Value::ZSet(set)) => (set.iter().map(|(m, _)| m.to_vec()).collect(), true),
        Some(Value::Set(set)) => (set.iter().map(|m| m.to_vec()).collect(), false),
        Some(_) => return Err(Error::WrongType),
    })
}

/// The elements the options ask for, in their order.
fn select(
    ctx: &mut Context,
    key: &[u8],
    options: &Options,
) -> std::result::Result<Vec<Bytes>, Error> {
    let (mut elements, ordered) = elements(ctx, key)?;
    let by = options.by.map(Pattern::parse);
    // A pattern without `*` is the way to ask for no sorting. A set has no
    // order of its own, so what is stored of one is sorted all the same, to be
    // the same every time.
    let constant = options.by.is_some_and(|by| !by.contains(&b'*'));
    let forced = constant && !ordered && options.store.is_some();
    let sorted = !constant || forced;
    let alpha = options.alpha || forced;
    let by = by.filter(|_| !constant);

    let len = elements.len() as i64;
    let (offset, count) = options.limit;
    let start = offset.clamp(0, len);
    let end = if count < 0 {
        len
    } else {
        start.saturating_add(count).min(len)
    };
    // Both are within the number of elements.
    let (start, end) = (start as usize, end as usize);

    if !sorted {
        if options.descending && ordered {
            elements.reverse();
        }

        return Ok(elements.drain(start..end).collect());
    }

    let mut items = Vec::with_capacity(elements.len());

    for element in elements {
        let found = by.map(|by| by.lookup(ctx, &element));
        let (mut number, mut text) = (0.0, None);

        if alpha {
            text = found.flatten();
        } else {
            let source = match &found {
                None => Some(element.as_slice()),
                Some(found) => found.as_deref(),
            };

            // What is missing or empty counts as 0.
            if let Some(source) = source.filter(|s| !s.is_empty()) {
                number = parse_float(source).map_err(|_| {
                    Error::Other("ERR One or more scores can't be converted into double")
                })?;
            }
        }

        items.push(Item {
            element,
            number,
            text,
        });
    }

    let by_pattern = by.is_some();
    let compare = |a: &Item, b: &Item| {
        let order = if !alpha {
            let numbers = a.number.partial_cmp(&b.number).unwrap_or(Ordering::Equal);
            numbers.then_with(|| a.element.cmp(&b.element))
        } else if by_pattern {
            a.text.cmp(&b.text)
        } else {
            a.element.cmp(&b.element)
        };

        if options.descending {
            order.reverse()
        } else {
            order
        }
    };
    items.sort_by(compare);
    Ok(items.drain(start..end).map(|item| item.element).collect())
}

/// Replaces `to` with a list of `values`, or removes it if there are none, and
/// logs that rather than the sort, whose lookups could come out differently.
fn store(ctx: &mut Context, to: &[u8], values: Vec<Bytes>) {
    let existed = ctx.db.remove(to).is_some();

    if existed {
        ctx.log.del(to);
    }

    if values.is_empty() {
        return;
    }

    let mut list = List::default();
    values.iter().for_each(|v| list.push(Side::Right, v));
    ctx.db.set(to, Value::List(list), ctx.now);

    for part in values.chunks(BATCH) {
        ctx.log.rpush(to, part);
    }
}

/// `SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC|DESC]
/// [ALPHA] [STORE destination]`, and `SORT_RO` without `STORE`.
pub(super) fn execute(ctx: &mut Context, command: SortCmd, args: &[Bytes]) -> Result {
    let [_, key, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let options = Options::parse(rest)?;

    if command == SortCmd::SortRo && options.store.is_some() {
        return Err(Error::Syntax);
    }

    let elements = select(ctx, key, &options)?;
    let gets: Vec<Pattern> = options.gets.iter().map(|g| Pattern::parse(g)).collect();
    let found: Vec<Option<Bytes>> = if gets.is_empty() {
        elements.into_iter().map(Some).collect()
    } else {
        let mut found = Vec::new();
        let mut size = ReplySize::default();

        for element in &elements {
            for get in &gets {
                let value = get.lookup(ctx, element);
                size.add(value.as_ref().map_or(0, Vec::len))?;
                found.push(value);
            }
        }

        found
    };

    let Some(to) = options.store else {
        let replies = found
            .into_iter()
            .map(|v| v.map_or(Reply::Null, Reply::Bulk));
        return Ok(Reply::Array(replies.collect()));
    };

    let values: Vec<Bytes> = found.into_iter().map(Option::unwrap_or_default).collect();
    let len = values.len();
    store(ctx, to, values);
    Ok(Reply::count(len))
}
