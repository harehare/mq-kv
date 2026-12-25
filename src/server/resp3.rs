//! RESP3 says more about a reply than RESP2 does. Commands answer the same for
//! both, and this adds the types on the way out.

use crate::command::table::GeoCmd as G;
use crate::command::table::{Command, HashCmd, ServerCmd, SetCmd, StreamCmd, StringCmd, ZSetCmd};
use crate::db::Bytes;
use crate::resp::Reply;

fn double(reply: Reply) -> Reply {
    match reply {
        Reply::Bulk(text) => Reply::Double(text),
        other => other,
    }
}

/// A longitude and latitude, as numbers.
fn coordinates(reply: Reply) -> Reply {
    match reply {
        Reply::Array(both) => Reply::Array(both.into_iter().map(double).collect()),
        other => other,
    }
}

/// Turns `member, score, ...` into `[member, score], ...`.
fn pairs(items: Vec<Reply>, second: fn(Reply) -> Reply) -> Vec<Reply> {
    let mut items = items.into_iter();
    let mut out = Vec::with_capacity(items.len() / 2);

    while let (Some(first), Some(other)) = (items.next(), items.next()) {
        out.push(Reply::Array(vec![first, second(other)]));
    }

    out
}

fn has(args: &[Bytes], word: &str) -> bool {
    args.iter().any(|a| a.eq_ignore_ascii_case(word.as_bytes()))
}

/// The RESP3 form of what `command` replied to `args`. Errors and missing
/// values stay as they are.
pub(super) fn shape(command: Command, args: &[Bytes], reply: Reply) -> Reply {
    use HashCmd as H;
    use SetCmd as S;
    use StreamCmd as St;
    use ZSetCmd as Z;

    let subcommand = |word: &str| {
        args.get(1)
            .is_some_and(|a| a.eq_ignore_ascii_case(word.as_bytes()))
    };

    match (command, reply) {
        (Command::Hash(H::Hgetall), Reply::Array(items)) => Reply::Map(items),
        (Command::Geo(G::Geopos), Reply::Array(places)) => {
            Reply::Array(places.into_iter().map(coordinates).collect())
        }
        (Command::Geo(_), Reply::Array(items)) if has(args, "WITHCOORD") => {
            let found = items.into_iter().map(|item| match item {
                Reply::Array(mut fields) => {
                    let last = fields.pop().map(coordinates);
                    fields.extend(last);
                    Reply::Array(fields)
                }
                other => other,
            });
            Reply::Array(found.collect())
        }
        (Command::String(StringCmd::Increx), Reply::Array(items)) if has(args, "BYFLOAT") => {
            Reply::Array(items.into_iter().map(double).collect())
        }
        // By stream.
        (Command::Stream(St::Xread | St::Xreadgroup), Reply::Array(streams)) => Reply::Map(
            streams
                .into_iter()
                .flat_map(|stream| match stream {
                    Reply::Array(pair) => pair,
                    other => vec![other],
                })
                .collect(),
        ),
        (Command::Hash(H::Hrandfield), Reply::Array(items)) if has(args, "WITHVALUES") => {
            Reply::Array(pairs(items, |v| v))
        }
        (Command::Set(S::Smembers | S::Sinter | S::Sunion | S::Sdiff), Reply::Array(items)) => {
            Reply::Set(items)
        }
        (Command::Set(S::Spop), Reply::Array(items)) => Reply::Set(items),
        (Command::ZSet(Z::Zscore | Z::Zincrby | Z::Zadd), reply) => double(reply),
        // `[key, [[member, score]...]]`
        (Command::ZSet(Z::Zmpop | Z::Bzmpop), Reply::Array(mut items)) => {
            if let Some(Reply::Array(pairs)) = items.pop() {
                let pairs = pairs.into_iter().map(|pair| match pair {
                    Reply::Array(mut pair) => {
                        if let Some(score) = pair.pop() {
                            pair.push(double(score));
                        }

                        Reply::Array(pair)
                    }
                    other => other,
                });
                items.push(Reply::Array(pairs.collect()));
            }

            Reply::Array(items)
        }
        (Command::ZSet(Z::Zrandmember), Reply::Array(items)) if has(args, "WITHSCORES") => {
            Reply::Array(pairs(items, double))
        }
        (Command::ZSet(Z::Zmscore), Reply::Array(items)) => {
            Reply::Array(items.into_iter().map(double).collect())
        }
        (
            Command::ZSet(
                Z::Zrange
                | Z::Zrevrange
                | Z::Zrangebyscore
                | Z::Zrevrangebyscore
                | Z::Zunion
                | Z::Zinter
                | Z::Zdiff,
            ),
            Reply::Array(items),
        ) if has(args, "WITHSCORES") => Reply::Array(pairs(items, double)),
        // With a count, each member is paired with its score.
        (Command::ZSet(Z::Zpopmin | Z::Zpopmax), Reply::Array(items)) if args.len() > 2 => {
            Reply::Array(pairs(items, double))
        }
        (
            Command::ZSet(Z::Zpopmin | Z::Zpopmax | Z::Bzpopmin | Z::Bzpopmax),
            Reply::Array(mut items),
        ) => {
            if let Some(score) = items.pop() {
                items.push(double(score));
            }

            Reply::Array(items)
        }
        (Command::Server(ServerCmd::Config), Reply::Array(items)) if subcommand("GET") => {
            Reply::Map(items)
        }
        (Command::Server(ServerCmd::Info), Reply::Bulk(text)) => Reply::Verbatim(text),
        (Command::Server(ServerCmd::Client), Reply::Bulk(text))
            if subcommand("INFO") || subcommand("LIST") =>
        {
            Reply::Verbatim(text)
        }
        (_, reply) => reply,
    }
}
