//! The geo commands. A place is a member of a sorted set whose score is its
//! geohash, so that searching an area is reading a few ranges of scores.

use std::ops::Bound;

use super::table::{GeoCmd, ZSetCmd};
use super::{Context, Error, Result, parse_float, parse_int, typed, zset};
use crate::collections::SortedSet;
use crate::db::{Bytes, Value};
use crate::geohash::{Cell, LATITUDE_LIMIT, Point, STEPS, Shape, distance, text};
use crate::resp::Reply;

fn metres_per(unit: &[u8]) -> std::result::Result<f64, Error> {
    match unit.to_ascii_lowercase().as_slice() {
        b"m" => Ok(1.0),
        b"km" => Ok(1000.0),
        b"ft" => Ok(0.3048),
        b"mi" => Ok(1609.34),
        _ => Err(Error::Other(
            "ERR unsupported unit provided. please use M, KM, FT, MI",
        )),
    }
}

fn point(longitude: &[u8], latitude: &[u8]) -> std::result::Result<Point, Error> {
    let point = Point {
        longitude: parse_float(longitude)?,
        latitude: parse_float(latitude)?,
    };

    if point.longitude.abs() > 180.0 || point.latitude.abs() > LATITUDE_LIMIT {
        return Err(Error::Named(format!(
            "ERR invalid longitude,latitude pair {:.6},{:.6}",
            point.longitude, point.latitude
        )));
    }

    Ok(point)
}

fn length(text: &[u8], invalid: &'static str) -> std::result::Result<f64, Error> {
    let length = parse_float(text).map_err(|_| Error::Other(invalid))?;

    if length < 0.0 {
        return Err(Error::Other("ERR radius cannot be negative"));
    }

    Ok(length)
}

/// A distance as it is told: to four places.
fn distance_reply(distance: f64) -> Reply {
    Reply::Bulk(format!("{distance:.4}").into_bytes())
}

/// Every digit a coordinate has, without the zeroes at the end.
fn coordinate_reply(degrees: f64) -> Reply {
    let text = format!("{degrees:.17}");
    let text = text.trim_end_matches('0').trim_end_matches('.');
    Reply::Bulk(text.as_bytes().to_vec())
}

fn coordinates_reply(at: Point) -> Reply {
    Reply::Array(vec![
        coordinate_reply(at.longitude),
        coordinate_reply(at.latitude),
    ])
}

/// `GEOADD key [NX|XX] [CH] longitude latitude member...`, which is a `ZADD`
/// and is logged as one.
fn add(ctx: &mut Context, args: &[Bytes]) -> Result {
    let [_, key, rest @ ..] = args else {
        return Err(Error::Arity);
    };
    let flags = rest
        .iter()
        .take_while(|word| {
            [&b"NX"[..], b"XX", b"CH"]
                .iter()
                .any(|flag| word.eq_ignore_ascii_case(flag))
        })
        .count();
    let (flags, places) = rest.split_at(flags);
    let has = |flag: &[u8]| flags.iter().any(|word| word.eq_ignore_ascii_case(flag));

    if places.len() % 3 != 0 || (has(b"NX") && has(b"XX")) {
        return Err(Error::Syntax);
    }

    let mut zadd = vec![b"ZADD".to_vec(), key.clone()];
    zadd.extend_from_slice(flags);

    for place in places.chunks(3) {
        let cell = Cell::of(point(&place[0], &place[1])?, STEPS);
        zadd.push((cell.scores().0 as u64).to_string().into_bytes());
        zadd.push(place[2].clone());
    }

    zset::execute(ctx, ZSetCmd::Zadd, &zadd)
}

/// Where `member` is.
fn position(set: Option<&SortedSet>, member: &[u8]) -> Option<Point> {
    Some(Cell::from_score(set?.score(member)?).centre())
}

#[derive(Clone, Copy)]
enum Order {
    Ascending,
    Descending,
}

/// Where the result goes, if not to the client.
struct Store<'a> {
    to: &'a Bytes,
    /// Scores are distances, not places.
    distances: bool,
}

/// What a search is asked to do, apart from where.
#[derive(Default)]
struct Options<'a> {
    with_distance: bool,
    with_hash: bool,
    with_coordinates: bool,
    order: Option<Order>,
    count: Option<usize>,
    /// Stop as soon as enough are found, near or not.
    any: bool,
    store: Option<Store<'a>>,
    /// Metres in the unit that was asked for.
    unit: f64,
}

/// Which command's arguments are being read.
#[derive(Clone, Copy, PartialEq)]
enum Form {
    /// `GEORADIUS key longitude latitude radius unit`
    At,
    /// `GEORADIUSBYMEMBER key member radius unit`
    AtMember,
    /// `GEOSEARCH key`
    Search,
    /// `GEOSEARCHSTORE destination key`
    SearchStore,
}

/// Reads the arguments of a search of `set`. The shape is `None` when there is
/// no set to take a member's place from.
fn parse<'a>(
    args: &'a [Bytes],
    form: Form,
    may_store: bool,
    set: Option<&SortedSet>,
) -> std::result::Result<(Options<'a>, Option<Shape>), Error> {
    let mut options = Options {
        unit: 1.0,
        ..Options::default()
    };
    let searching = matches!(form, Form::Search | Form::SearchStore);
    let origin = Point {
        longitude: 0.0,
        latitude: 0.0,
    };
    let member_place = |member: &Bytes| {
        position(set, member).ok_or_else(|| {
            let member = String::from_utf8_lossy(member);
            Error::Named(format!("ERR member {member} does not exist"))
        })
    };
    let mut shape = None;
    let (mut from_member, mut from_point) = (None, None);
    let (mut radius, mut size, mut corners) = (None, None, None);
    let base = match form {
        Form::At => {
            let [_, _, longitude, latitude, reach, unit, ..] = args else {
                return Err(Error::Arity);
            };
            from_point = Some(point(longitude, latitude)?);
            options.unit = {
                let reach = length(reach, "ERR need numeric radius")?;
                let unit = metres_per(unit)?;
                radius = Some(reach * unit);
                unit
            };
            6
        }
        Form::AtMember => {
            let [_, _, member, reach, unit, ..] = args else {
                return Err(Error::Arity);
            };

            if set.is_some() {
                from_point = Some(member_place(member)?);
                let reach = length(reach, "ERR need numeric radius")?;
                options.unit = metres_per(unit)?;
                radius = Some(reach * options.unit);
            }

            5
        }
        Form::Search => 2,
        Form::SearchStore => {
            options.store = args.get(1).map(|to| Store {
                to,
                distances: false,
            });
            3
        }
    };
    let mut rest = args.get(base..).unwrap_or_default();

    while let [word, after @ ..] = rest {
        rest = after;

        match (word.to_ascii_uppercase().as_slice(), after) {
            (b"WITHDIST", _) => options.with_distance = true,
            (b"WITHHASH", _) => options.with_hash = true,
            (b"WITHCOORD", _) => options.with_coordinates = true,
            (b"ANY", _) => options.any = true,
            (b"ASC", _) => options.order = Some(Order::Ascending),
            (b"DESC", _) => options.order = Some(Order::Descending),
            (b"COUNT", [count, after @ ..]) => {
                let count = usize::try_from(parse_int(count)?)
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or(Error::Other("ERR COUNT must be > 0"))?;
                options.count = Some(count);
                rest = after;
            }
            (word @ (b"STORE" | b"STOREDIST"), [to, after @ ..]) if may_store && !searching => {
                options.store = Some(Store {
                    to,
                    distances: word == b"STOREDIST",
                });
                rest = after;
            }
            (b"STOREDIST", _) if form == Form::SearchStore => {
                if let Some(store) = &mut options.store {
                    store.distances = true;
                }
            }
            (b"FROMMEMBER", [member, after @ ..])
                if searching && from_point.is_none() && corners.is_none() =>
            {
                // With no set, the reply is already decided.
                from_member = Some(match set {
                    Some(_) => member_place(member)?,
                    None => origin,
                });
                rest = after;
            }
            (b"FROMLONLAT", [longitude, latitude, after @ ..])
                if searching && from_member.is_none() && corners.is_none() =>
            {
                from_point = Some(point(longitude, latitude)?);
                rest = after;
            }
            (b"BYRADIUS", [reach, unit, after @ ..])
                if searching && size.is_none() && corners.is_none() =>
            {
                let reach = length(reach, "ERR need numeric radius")?;
                options.unit = metres_per(unit)?;
                radius = Some(reach * options.unit);
                rest = after;
            }
            (b"BYBOX", [width, height, unit, after @ ..])
                if searching && radius.is_none() && corners.is_none() =>
            {
                let width =
                    parse_float(width).map_err(|_| Error::Other("ERR need numeric width"))?;
                let height =
                    parse_float(height).map_err(|_| Error::Other("ERR need numeric height"))?;

                if width < 0.0 || height < 0.0 {
                    return Err(Error::Other("ERR height or width cannot be negative"));
                }

                options.unit = metres_per(unit)?;
                size = Some((width * options.unit, height * options.unit));
                rest = after;
            }
            (b"BYPOLYGON", [count, after @ ..])
                if !after.is_empty()
                    && searching
                    && radius.is_none()
                    && size.is_none()
                    && from_member.is_none()
                    && from_point.is_none() =>
            {
                let count = parse_int(count)
                    .ok()
                    .and_then(|n| i32::try_from(n).ok())
                    .ok_or(Error::Other("ERR invalid number of vertices"))?;
                let count = usize::try_from(count)
                    .ok()
                    .filter(|&n| n >= 3 && n <= after.len() / 2)
                    .ok_or(Error::Other(
                        "ERR GEOSEARCH BYPOLYGON must have at least 3 vertices",
                    ))?;
                let (given, after) = after.split_at(count * 2);
                corners = Some(
                    given
                        .chunks(2)
                        .map(|pair| point(&pair[0], &pair[1]))
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                );
                options.unit = 1.0;
                rest = after;
            }
            _ => return Err(Error::Syntax),
        }
    }

    let name = || String::from_utf8_lossy(&args[0]).into_owned();

    if options.store.is_some()
        && (options.with_distance || options.with_hash || options.with_coordinates)
    {
        let what = if form == Form::SearchStore {
            "GEOSEARCHSTORE"
        } else {
            "STORE option in GEORADIUS"
        };
        return Err(Error::Named(format!(
            "ERR {what} is not compatible with WITHDIST, WITHHASH and WITHCOORD options"
        )));
    }

    let centre = from_member.or(from_point);

    if searching && centre.is_none() && corners.is_none() {
        return Err(Error::Named(format!(
            "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {}",
            name()
        )));
    }

    if searching && radius.is_none() && size.is_none() && corners.is_none() {
        return Err(Error::Named(format!(
            "ERR exactly one of BYRADIUS, BYBOX and BYPOLYGON can be specified for {}",
            name()
        )));
    }

    if options.any && options.count.is_none() {
        return Err(Error::Other("ERR the ANY argument requires COUNT argument"));
    }

    if let Some(corners) = corners {
        shape = Some(Shape::Polygon(corners));
    } else if let Some(centre) = centre {
        shape = match (radius, size) {
            (Some(radius), _) => Some(Shape::Circle { centre, radius }),
            (None, Some((width, height))) => Some(Shape::Box {
                centre,
                width,
                height,
            }),
            (None, None) => None,
        };
    }

    Ok((options, shape))
}

/// A place found.
struct Found {
    member: Bytes,
    score: f64,
    at: Point,
    /// In metres.
    distance: f64,
}

fn search(set: &SortedSet, shape: &Shape, options: &Options) -> Vec<Found> {
    let centre = shape.centre();
    let enough = options.count.filter(|_| options.any);
    let mut found = Vec::new();

    for cell in shape.cover() {
        if enough.is_some_and(|n| found.len() >= n) {
            break;
        }

        let (from, to) = cell.scores();
        let inside = set
            .by_score(Bound::Included(from), Bound::Excluded(to))
            .filter_map(|(member, score)| {
                let at = Cell::from_score(score).centre();
                let distance = shape.distance_within(centre, at)?;
                Some(Found {
                    member: member.to_vec(),
                    score,
                    at,
                    distance,
                })
            });
        let room = enough.map_or(usize::MAX, |n| n - found.len());
        found.extend(inside.take(room));
    }

    // The nearest so many need sorting to be told apart.
    let order = options
        .order
        .or_else(|| (options.count.is_some() && !options.any).then_some(Order::Ascending));

    if let Some(order) = order {
        found.sort_by(|a, b| match order {
            Order::Ascending => a.distance.total_cmp(&b.distance),
            Order::Descending => b.distance.total_cmp(&a.distance),
        });
    }

    found.truncate(options.count.unwrap_or(usize::MAX));
    found
}

/// Replaces `to` with what was found.
fn store(ctx: &mut Context, args: &[Bytes], into: &Store, unit: f64, found: Vec<Found>) -> Reply {
    let existed = ctx.db.remove(into.to).is_some();
    let count = found.len();

    if count == 0 {
        if existed {
            ctx.log.del(into.to);
        }
    } else {
        let mut set = SortedSet::default();

        for place in found {
            let score = if into.distances {
                place.distance / unit
            } else {
                place.score
            };
            set.insert(&place.member, score);
        }

        ctx.db.set(into.to, Value::ZSet(set), ctx.now);
        ctx.record(args);
    }

    Reply::count(count)
}

/// The searches.
fn query(ctx: &mut Context, args: &[Bytes], form: Form, may_store: bool) -> Result {
    let source = if form == Form::SearchStore { 2 } else { 1 };
    let key = args.get(source).ok_or(Error::Arity)?;
    let set = typed!(ctx, key, ZSet);
    let (options, shape) = parse(args, form, may_store, set.as_deref())?;
    let found = match (set.as_deref(), &shape) {
        (Some(set), Some(shape)) => search(set, shape, &options),
        _ => Vec::new(),
    };

    if let Some(into) = &options.store {
        return Ok(store(ctx, args, into, options.unit, found));
    }

    let plain = !(options.with_distance || options.with_hash || options.with_coordinates);
    let items = found.into_iter().map(|place| {
        let member = Reply::Bulk(place.member);

        if plain {
            return member;
        }

        let mut item = vec![member];

        if options.with_distance {
            item.push(distance_reply(place.distance / options.unit));
        }

        if options.with_hash {
            item.push(Reply::Int(place.score as i64));
        }

        if options.with_coordinates {
            item.push(coordinates_reply(place.at));
        }

        Reply::Array(item)
    });
    Ok(Reply::Array(items.collect()))
}

/// `GEODIST key member1 member2 [unit]`
fn between(ctx: &mut Context, key: &[u8], first: &[u8], second: &[u8], unit: &[Bytes]) -> Result {
    let unit = match unit {
        [] => 1.0,
        [unit] => metres_per(unit)?,
        _ => return Err(Error::Syntax),
    };
    let set = typed!(ctx, key, ZSet);
    let set = set.as_deref();
    let ends = position(set, first).zip(position(set, second));
    Ok(ends.map_or(Reply::Null, |(a, b)| distance_reply(distance(a, b) / unit)))
}

/// Runs one command of this group.
pub(super) fn execute(ctx: &mut Context, command: GeoCmd, args: &[Bytes]) -> Result {
    use GeoCmd as C;

    match (command, args) {
        (C::Geoadd, _) => add(ctx, args),
        (C::Geopos, [_, key, members @ ..]) => {
            let set = typed!(ctx, key, ZSet);
            let each = members.iter().map(|member| {
                position(set.as_deref(), member).map_or(Reply::NullArray, coordinates_reply)
            });
            Ok(Reply::Array(each.collect()))
        }
        (C::Geohash, [_, key, members @ ..]) => {
            let set = typed!(ctx, key, ZSet);
            let each = members.iter().map(|member| {
                position(set.as_deref(), member)
                    .map_or(Reply::Null, |at| Reply::Bulk(text(at).into_bytes()))
            });
            Ok(Reply::Array(each.collect()))
        }
        (C::Geodist, [_, key, first, second, unit @ ..]) => between(ctx, key, first, second, unit),
        (C::Georadius, _) => query(ctx, args, Form::At, true),
        (C::GeoradiusRo, _) => query(ctx, args, Form::At, false),
        (C::Georadiusbymember, _) => query(ctx, args, Form::AtMember, true),
        (C::GeoradiusbymemberRo, _) => query(ctx, args, Form::AtMember, false),
        (C::Geosearch, _) => query(ctx, args, Form::Search, false),
        (C::Geosearchstore, _) => query(ctx, args, Form::SearchStore, false),
        _ => Err(Error::Arity),
    }
}
