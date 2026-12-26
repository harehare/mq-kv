//! `INCREX`: adds to a number within bounds, and sets when it expires, at once.
//! What a rate limiter needs.

use super::string::time_option;
use super::{
    Context, Error, Result, TimeBase, TimeUnit, float_sum, is_loggable, parse_float, parse_int,
    typed,
};
use crate::db::{Bytes, Value};
use crate::resp::Reply;

/// Whether the key has to be there already.
#[derive(Clone, Copy, PartialEq)]
enum Condition {
    IfMissing,
    IfPresent,
}

#[derive(Clone, Copy)]
enum Expiry {
    /// `EX`, `PX`, `EXAT` or `PXAT`, with its number as written.
    At(TimeUnit, TimeBase, i64),
    Persist,
}

struct Options<'a> {
    condition: Option<Condition>,
    expiry: Option<Expiry>,
    /// Expire only a key that does not already.
    only_first: bool,
    float: bool,
    by: Option<&'a [u8]>,
    lower: Option<&'a [u8]>,
    upper: Option<&'a [u8]>,
    saturate: bool,
}

/// Takes a value that may be given once.
fn once<T>(slot: &mut Option<T>, value: T) -> std::result::Result<(), Error> {
    match slot.replace(value) {
        None => Ok(()),
        Some(_) => Err(Error::Syntax),
    }
}

impl<'a> Options<'a> {
    fn parse(args: &'a [Bytes]) -> std::result::Result<Self, Error> {
        let mut options = Self {
            condition: None,
            expiry: None,
            only_first: false,
            float: false,
            by: None,
            lower: None,
            upper: None,
            saturate: false,
        };
        let mut args = args.iter();

        while let Some(word) = args.next() {
            let mut value = || args.next().ok_or(Error::Syntax).map(Vec::as_slice);

            match word.to_ascii_uppercase().as_slice() {
                b"NX" => once(&mut options.condition, Condition::IfMissing)?,
                b"XX" => once(&mut options.condition, Condition::IfPresent)?,
                b"PERSIST" if !options.only_first => once(&mut options.expiry, Expiry::Persist)?,
                b"ENX" if !options.only_first => {
                    if matches!(options.expiry, Some(Expiry::Persist)) {
                        return Err(Error::Syntax);
                    }

                    options.only_first = true;
                }
                kind @ (b"BYINT" | b"BYFLOAT") => {
                    options.float = kind == b"BYFLOAT";
                    once(&mut options.by, value()?)?;
                }
                b"LBOUND" => once(&mut options.lower, value()?)?,
                b"UBOUND" => once(&mut options.upper, value()?)?,
                b"SATURATE" if !options.saturate => options.saturate = true,
                _ => {
                    let (unit, base) = time_option(word).ok_or(Error::Syntax)?;
                    let time = parse_int(value()?)?;
                    once(&mut options.expiry, Expiry::At(unit, base, time))?;
                }
            }
        }

        Ok(options)
    }
}

/// The two kinds of number it counts in.
trait Number: Copy + PartialOrd {
    const ZERO: Self;
    const ONE: Self;
    const LOWEST: Self;
    const HIGHEST: Self;
    /// What a value that is not one of these is told.
    const INVALID: &'static str;

    fn parse(text: &[u8], invalid: &'static str) -> std::result::Result<Self, Error>;

    /// `None` if the sum is beyond what can be held.
    fn add(self, by: Self) -> Option<Self>;

    /// What was applied to get from `old` to `self`.
    fn since(self, old: Self) -> Option<Self>;

    fn text(self) -> std::result::Result<Bytes, Error>;

    fn reply(self) -> std::result::Result<Reply, Error>;
}

impl Number for i64 {
    const ZERO: Self = 0;
    const ONE: Self = 1;
    const LOWEST: Self = i64::MIN;
    const HIGHEST: Self = i64::MAX;
    const INVALID: &'static str = "ERR value is not an integer or out of range";

    fn parse(text: &[u8], invalid: &'static str) -> std::result::Result<Self, Error> {
        parse_int(text).map_err(|_| Error::Other(invalid))
    }

    fn add(self, by: Self) -> Option<Self> {
        self.checked_add(by)
    }

    fn since(self, old: Self) -> Option<Self> {
        self.checked_sub(old)
    }

    fn text(self) -> std::result::Result<Bytes, Error> {
        Ok(self.to_string().into_bytes())
    }

    fn reply(self) -> std::result::Result<Reply, Error> {
        Ok(Reply::Int(self))
    }
}

impl Number for f64 {
    const ZERO: Self = 0.0;
    const ONE: Self = 1.0;
    const LOWEST: Self = f64::MIN;
    const HIGHEST: Self = f64::MAX;
    const INVALID: &'static str = "ERR value is not a valid float";

    fn parse(text: &[u8], invalid: &'static str) -> std::result::Result<Self, Error> {
        parse_float(text).map_err(|_| Error::Other(invalid))
    }

    fn add(self, by: Self) -> Option<Self> {
        Some(self + by).filter(|sum| sum.is_finite())
    }

    fn since(self, old: Self) -> Option<Self> {
        self.add(-old)
    }

    fn text(self) -> std::result::Result<Bytes, Error> {
        float_sum(self, 0.0)
    }

    fn reply(self) -> std::result::Result<Reply, Error> {
        self.text().map(Reply::Bulk)
    }
}

/// The new value and what was added, or neither if it would leave the bounds.
fn within<N: Number>(old: N, options: &Options) -> std::result::Result<Option<(N, N)>, Error> {
    let by = match options.by {
        Some(text) if options.float => N::parse(text, "ERR Increment is not a valid float")?,
        Some(text) => N::parse(text, "ERR Increment is not an integer or out of range")?,
        None => N::ONE,
    };
    let bound = |text: Option<&[u8]>, otherwise, invalid| {
        text.map_or(Ok(otherwise), |text| N::parse(text, invalid))
    };
    let lower = bound(options.lower, N::LOWEST, "ERR LBOUND is not a valid number")?;
    let upper = bound(
        options.upper,
        N::HIGHEST,
        "ERR UBOUND is not a valid number",
    )?;

    if lower > upper {
        return Err(Error::Other("ERR LBOUND can't be greater than UBOUND"));
    }

    // Which bound the sum is beyond, if either.
    let (value, beyond) = match old.add(by) {
        None if by > N::ZERO => (old, Some(upper)),
        None => (old, Some(lower)),
        Some(sum) if options.upper.is_some() && sum > upper => (sum, Some(upper)),
        Some(sum) if options.lower.is_some() && sum < lower => (sum, Some(lower)),
        Some(sum) => (sum, None),
    };

    let value = match beyond {
        None => value,
        Some(bound) if options.saturate => bound,
        Some(_) => return Ok(None),
    };
    let applied = value
        .since(old)
        .ok_or(Error::Other("ERR applied increment would overflow"))?;
    Ok(Some((value, applied)))
}

fn run<N: Number>(ctx: &mut Context, key: &Bytes, options: &Options) -> Result {
    let held = typed!(ctx, key, Str).map(|v| v.to_vec());
    let exists = held.is_some();
    let old = match &held {
        Some(text) => N::parse(text, N::INVALID)?,
        None => N::ZERO,
    };
    let unchanged = |value: N| Ok(Reply::Array(vec![value.reply()?, N::ZERO.reply()?]));

    match options.condition {
        Some(Condition::IfMissing) if exists => return unchanged(old),
        Some(Condition::IfPresent) if !exists => return unchanged(old),
        _ => {}
    }

    if options.only_first && !matches!(options.expiry, Some(Expiry::At(..))) {
        return Err(Error::Other("ERR ENX flag requires an expiration"));
    }

    let at = match options.expiry {
        Some(Expiry::At(unit, base, time)) => Some(
            u64::try_from(time)
                .ok()
                .filter(|&t| t > 0)
                .and_then(|t| t.checked_mul(unit.millis()))
                .and_then(|t| t.checked_add(base.millis(ctx.now)))
                .filter(|&t| is_loggable(t))
                .ok_or(Error::Other("ERR invalid expire time in 'increx' command"))?,
        ),
        _ => None,
    };
    let Some((value, applied)) = within(old, options)? else {
        return unchanged(old);
    };
    let reply = Reply::Array(vec![value.reply()?, applied.reply()?]);
    let had = ctx.db.expires.peek(key.as_slice()).copied();
    // `ENX` leaves a time that is already set.
    let at = at.filter(|_| !(options.only_first && had.is_some()));

    if at.is_some_and(|at| at <= ctx.now) {
        if exists {
            ctx.db.remove(key);
            ctx.log.del(key);
        }

        return Ok(reply);
    }

    let text = value.text()?;

    match typed!(ctx, key, Str) {
        Some(v) => *v = text.as_slice().into(),
        None => ctx.db.set(key, Value::Str(text.as_slice().into()), ctx.now),
    }

    // Logged as what it came to, so that replaying does not depend on the
    // bounds or on when.
    ctx.log.set(key, &text, had);

    if let Some(at) = at {
        ctx.db.expires.insert(key, at);
        ctx.log.expire_at(key, at);
    } else if matches!(options.expiry, Some(Expiry::Persist))
        && ctx.db.expires.remove(key.as_slice()).is_some()
    {
        ctx.log.persist(key);
    }

    Ok(reply)
}

/// `INCREX key [NX|XX] [EX s|PX ms|EXAT s|PXAT ms|PERSIST] [ENX]
/// [BYINT n|BYFLOAT f] [LBOUND n] [UBOUND n] [SATURATE]`
pub(super) fn execute(ctx: &mut Context, key: &Bytes, rest: &[Bytes]) -> Result {
    let options = Options::parse(rest)?;

    if options.float {
        run::<f64>(ctx, key, &options)
    } else {
        run::<i64>(ctx, key, &options)
    }
}
