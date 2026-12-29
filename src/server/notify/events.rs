//! Which events a command amounts to, told from what it added to the log.
//!
//! Every command is listed, so that a new one does not compile until it is said
//! what it tells.

use super::{EXPIRED, GENERIC, HASH, LIST, MODULE, PATHHASH, SET, STREAM, STRING, ZSET};
use crate::command::table::{
    BitCmd as B, Command, GeoCmd as G, GroupVerb, HashCmd as H, KeyCmd as K, ListCmd as L,
    MarkdownCmd as Md, MemoryCmd as Mem, PathHashCmd as P, SetCmd as S, StreamCmd as X,
    StringCmd as St, ZSetCmd as Z,
};
use crate::db::Bytes;
use crate::resp::{Args, Reply};

/// One thing that happened to one key.
pub(super) struct Event {
    pub class: u16,
    pub name: &'static str,
    pub key: Bytes,
}

fn event(class: u16, name: &'static str, key: &[u8]) -> Event {
    Event {
        class,
        name,
        key: key.to_vec(),
    }
}

/// What a command is to be told of.
pub(super) struct Told<'a> {
    pub events: Vec<Event>,
    /// A key it may have left empty, and so removed.
    pub emptied: Option<&'a [u8]>,
    /// What is told after that removal.
    pub then: Option<Event>,
}

impl<'a> Told<'a> {
    fn nothing() -> Self {
        Self::of(Vec::new())
    }

    fn of(events: Vec<Event>) -> Self {
        Self {
            events,
            emptied: None,
            then: None,
        }
    }

    fn emptying(events: Vec<Event>, key: &'a [u8]) -> Self {
        Self {
            emptied: Some(key),
            ..Self::of(events)
        }
    }
}

/// A command that has run.
struct Done<'a> {
    args: &'a [Bytes],
    reply: &'a Reply,
    /// What it logged.
    changes: &'a [Args],
    /// Its first argument, which most commands change.
    key: &'a [u8],
}

impl<'a> Done<'a> {
    fn one(&self, class: u16, name: &'static str) -> Vec<Event> {
        vec![event(class, name, self.key)]
    }

    /// One event of the key.
    fn keep(&self, class: u16, name: &'static str) -> Told<'a> {
        Told::of(self.one(class, name))
    }

    /// One event of a key that may now be empty.
    fn shrink(&self, class: u16, name: &'static str) -> Told<'a> {
        Told::emptying(self.one(class, name), self.key)
    }

    /// The event of a result stored at the key, which is removed if empty.
    fn stored(&self, class: u16, name: &'static str) -> Told<'a> {
        match self.reply {
            Reply::Int(0) => self.keep(GENERIC, "del"),
            _ => self.keep(class, name),
        }
    }

    /// The second argument, or the key if there is none.
    fn second(&self) -> &'a [u8] {
        self.args.get(2).map_or(self.key, Vec::as_slice)
    }
}

fn has(args: &[Bytes], word: &str) -> bool {
    args.iter().any(|a| a.eq_ignore_ascii_case(word.as_bytes()))
}

/// What a logged `XGROUP` did.
fn group_verb(change: &Args) -> Option<GroupVerb> {
    GroupVerb::parse(change.get(1)?)
}

/// Whether some logged change is called `name`.
fn logged(changes: &[Args], name: &str) -> bool {
    changes
        .iter()
        .any(|c| c[0].eq_ignore_ascii_case(name.as_bytes()))
}

/// The events of a command that logged `changes`. `MOVE` and `COPY`, which reach
/// into another database, are told of by the caller.
pub(super) fn events<'a>(
    command: Command,
    args: &'a [Bytes],
    reply: &'a Reply,
    changes: &'a [Args],
) -> Told<'a> {
    let Some(key) = args.get(1).map(Vec::as_slice) else {
        return Told::nothing();
    };
    let done = Done {
        args,
        reply,
        changes,
        key,
    };

    match command {
        Command::String(c) => string(c, done),
        Command::Keys(c) => keys(c, done),
        Command::PathHash(c) => pathhash(c, done),
        Command::Hash(c) => hash(c, done),
        Command::List(c) => list(c, done),
        Command::Geo(c) => geo(c, done),
        // `PFMERGE` is told of as an addition too.
        Command::Hll(_) if changes.is_empty() => Told::nothing(),
        Command::Hll(_) => done.keep(STRING, "pfadd"),
        Command::Set(c) => set(c, done),
        Command::Bitmap(c) => bitmap(c, done),
        // What is logged is the list it stored, if it stored or removed one.
        Command::Sort(_) => {
            let to = changes.first().and_then(|c| c.get(1));
            let events = to.map(|to| {
                if logged(changes, "RPUSH") {
                    event(LIST, "sortstore", to)
                } else {
                    event(GENERIC, "del", to)
                }
            });
            Told::of(events.into_iter().collect())
        }
        Command::Stream(c) => stream(c, done),
        Command::ZSet(c) => zset(c, done),
        Command::Markdown(c) => markdown(c, done),
        Command::Memory(c) => memory(c, done),
        // These change no key themselves. What a script runs is told of as it runs.
        Command::Connection(_)
        | Command::Server(_)
        | Command::PubSub(_)
        | Command::Transaction(_)
        | Command::Inspect(_)
        | Command::Script(_) => Told::nothing(),
    }
}

fn string<'a>(c: St, done: Done<'a>) -> Told<'a> {
    let key = done.key;
    let args = done.args;
    let changes = done.changes;

    match c {
        St::Set | St::Setex | St::Psetex => {
            let mut out = done.one(STRING, "set");
            let expires = c != St::Set
                || ["EX", "PX", "EXAT", "PXAT"]
                    .iter()
                    .any(|w| has(args.get(3..).unwrap_or_default(), w));

            if expires {
                out.push(event(GENERIC, "expire", key));
            }

            Told::of(out)
        }
        St::Setnx | St::Getset => done.keep(STRING, "set"),
        St::Getdel | St::Delifeq | St::Delex => done.keep(GENERIC, "del"),
        St::Increx if logged(changes, "DEL") => done.keep(EXPIRED, "expired"),
        St::Increx if changes.is_empty() => Told::nothing(),
        St::Increx => {
            let float = args.iter().any(|a| a.eq_ignore_ascii_case(b"BYFLOAT"));
            let added = if float { "incrbyfloat" } else { "incrby" };
            let mut events = vec![event(STRING, added, key)];

            if logged(changes, "PEXPIREAT") {
                events.push(event(GENERIC, "expire", key));
            }

            if logged(changes, "PERSIST") {
                events.push(event(GENERIC, "persist", key));
            }

            Told::of(events)
        }
        St::Getex if logged(changes, "PERSIST") => done.keep(GENERIC, "persist"),
        St::Getex if logged(changes, "DEL") => done.keep(EXPIRED, "expired"),
        St::Getex => done.keep(GENERIC, "expire"),
        St::Setrange => done.keep(STRING, "setrange"),
        // Logged as the `SET` of each key.
        St::Msetex => Told::of(
            changes
                .iter()
                .flat_map(|c| {
                    let set = event(STRING, "set", &c[1]);
                    let expires = c.len() > 3;
                    [Some(set), expires.then(|| event(GENERIC, "expire", &c[1]))]
                })
                .flatten()
                .collect(),
        ),
        St::Mset | St::Msetnx => Told::of(
            args[1..]
                .iter()
                .step_by(2)
                .map(|k| event(STRING, "set", k))
                .collect(),
        ),
        // Valkey names all four alike.
        St::Incr | St::Incrby | St::Decr | St::Decrby => done.keep(STRING, "incrby"),
        St::Incrbyfloat => done.keep(STRING, "incrbyfloat"),
        St::Append => done.keep(STRING, "append"),
        St::Get | St::Mget | St::Getrange | St::Substr | St::Strlen | St::Lcs => Told::nothing(),
    }
}

fn keys<'a>(c: K, done: Done<'a>) -> Told<'a> {
    let key = done.key;
    let args = done.args;
    let changes = done.changes;
    let second = done.second();

    match c {
        // Only the keys that were there are logged.
        K::Del | K::Unlink => Told::of(
            changes
                .iter()
                .filter(|c| c[0].eq_ignore_ascii_case(&args[0]))
                .flat_map(|c| &c[1..])
                .map(|k| event(GENERIC, "del", k))
                .collect(),
        ),
        K::Rename | K::Renamenx => Told::of(vec![
            event(GENERIC, "rename_from", key),
            event(GENERIC, "rename_to", second),
        ]),
        K::Expire | K::Pexpire | K::Expireat | K::Pexpireat => {
            // A time that has passed.
            if logged(changes, "DEL") {
                done.keep(EXPIRED, "expired")
            } else {
                done.keep(GENERIC, "expire")
            }
        }
        K::Persist => done.keep(GENERIC, "persist"),
        K::Restore => done.keep(GENERIC, "restore"),
        K::Exists
        | K::Touch
        | K::Type
        | K::Dbsize
        | K::Flushdb
        | K::Swapdb
        | K::Flushall
        | K::Keys
        | K::Scan
        | K::Ttl
        | K::Pttl
        | K::Expiretime
        | K::Pexpiretime
        | K::Randomkey
        | K::Dump
        | K::Migrate
        | K::Move
        | K::Copy => Told::nothing(),
    }
}

fn pathhash<'a>(c: P, done: Done<'a>) -> Told<'a> {
    match c {
        P::Phset => done.keep(PATHHASH, "phset"),
        P::Phmset => done.keep(PATHHASH, "phmset"),
        P::Phdel => done.shrink(PATHHASH, "phdel"),
        P::Phpathdel => done.shrink(PATHHASH, "phpathdel"),
        P::Phget
        | P::Phmget
        | P::Phgetall
        | P::Phpathexists
        | P::Phpathcount
        | P::Phpathscan
        | P::Phprefixes
        | P::Phscan => Told::nothing(),
    }
}

fn hash<'a>(c: H, done: Done<'a>) -> Told<'a> {
    let key = done.key;
    let changes = done.changes;

    match c {
        H::Hset | H::Hsetnx | H::Hmset => done.keep(HASH, "hset"),
        H::Hgetdel => done.shrink(HASH, "hdel"),
        H::Hincrby => done.keep(HASH, "hincrby"),
        H::Hincrbyfloat => done.keep(HASH, "hincrbyfloat"),
        H::Hdel => done.shrink(HASH, "hdel"),
        H::Hpersist => done.keep(HASH, "hpersist"),
        H::Hexpire | H::Hpexpire | H::Hexpireat | H::Hpexpireat | H::Hgetex | H::Hsetex => {
            let mut out = Vec::new();

            if c == H::Hsetex {
                out.push(event(HASH, "hset", key));
            }

            // `HSETEX` announces the time even when it has passed.
            if logged(changes, "HPEXPIREAT") || (c == H::Hsetex && logged(changes, "HDEL")) {
                out.push(event(HASH, "hexpire", key));
            }

            if logged(changes, "HPERSIST") {
                out.push(event(HASH, "hpersist", key));
            }

            if logged(changes, "HDEL") {
                out.push(event(HASH, "hexpired", key));
            }

            Told::emptying(out, key)
        }
        H::Hget
        | H::Hmget
        | H::Hgetall
        | H::Hlen
        | H::Hstrlen
        | H::Hexists
        | H::Hkeys
        | H::Hvals
        | H::Hscan
        | H::Hrandfield
        | H::Httl
        | H::Hpttl
        | H::Hexpiretime
        | H::Hpexpiretime => Told::nothing(),
    }
}

fn list<'a>(c: L, done: Done<'a>) -> Told<'a> {
    let changes = done.changes;

    match c {
        L::Lpush | L::Lpushx => done.keep(LIST, "lpush"),
        L::Rpush | L::Rpushx => done.keep(LIST, "rpush"),
        L::Lpop => done.shrink(LIST, "lpop"),
        L::Rpop => done.shrink(LIST, "rpop"),
        // Logged as the pop it amounts to.
        L::Blpop | L::Brpop | L::Lmpop | L::Blmpop => {
            changes.first().map_or(Told::nothing(), |pop| {
                let name = if pop[0] == b"LPOP" { "lpop" } else { "rpop" };
                Told::emptying(vec![event(LIST, name, &pop[1])], &pop[1])
            })
        }
        L::Lmove | L::Blmove | L::Rpoplpush | L::Brpoplpush => {
            changes.first().map_or(Told::nothing(), |moved| {
                let [_, from, to, take, put] = &moved[..] else {
                    return Told::nothing();
                };
                let push = if put == b"LEFT" { "lpush" } else { "rpush" };
                let pop = if take == b"LEFT" { "lpop" } else { "rpop" };
                Told::emptying(
                    vec![event(LIST, push, to), event(LIST, pop, from)],
                    from.as_slice(),
                )
            })
        }
        L::Lset => done.keep(LIST, "lset"),
        L::Linsert => done.keep(LIST, "linsert"),
        L::Lrem => done.shrink(LIST, "lrem"),
        L::Ltrim => done.shrink(LIST, "ltrim"),
        L::Llen | L::Lrange | L::Lindex | L::Lpos => Told::nothing(),
    }
}

fn geo<'a>(c: G, done: Done<'a>) -> Told<'a> {
    let args = done.args;
    let changes = done.changes;

    match c {
        _ if changes.is_empty() => Told::nothing(),
        G::Geoadd => done.keep(ZSET, "zadd"),
        _ if logged(changes, "DEL") => {
            let gone = changes[0].get(1);
            let events = gone.map(|key| event(GENERIC, "del", key));
            Told::of(events.into_iter().collect())
        }
        G::Geosearchstore => done.keep(ZSET, "geosearchstore"),
        _ => {
            let options = args.windows(2).rev();
            let to = options
                .into_iter()
                .find(|pair| pair[0].to_ascii_uppercase().starts_with(b"STORE"))
                .map(|pair| event(ZSET, "georadiusstore", &pair[1]));
            Told::of(to.into_iter().collect())
        }
    }
}

fn set<'a>(c: S, done: Done<'a>) -> Told<'a> {
    let key = done.key;
    let second = done.second();
    let changes = done.changes;

    match c {
        S::Sadd => done.keep(SET, "sadd"),
        S::Srem => done.shrink(SET, "srem"),
        S::Spop => done.shrink(SET, "spop"),
        S::Smove => {
            let taken = Told::emptying(done.one(SET, "srem"), key);
            // Logged as a mere removal if the destination had the member.
            let added = !logged(changes, "SREM");
            Told {
                then: added.then(|| event(SET, "sadd", second)),
                ..taken
            }
        }
        S::Sinterstore => done.stored(SET, "sinterstore"),
        S::Sunionstore => done.stored(SET, "sunionstore"),
        S::Sdiffstore => done.stored(SET, "sdiffstore"),
        S::Smembers
        | S::Sismember
        | S::Scard
        | S::Sinter
        | S::Sunion
        | S::Sdiff
        | S::Sscan
        | S::Srandmember
        | S::Sintercard
        | S::Smismember => Told::nothing(),
    }
}

fn bitmap<'a>(c: B, done: Done<'a>) -> Told<'a> {
    let reply = done.reply;
    let second = done.second();

    match c {
        B::Setbit | B::Bitfield => done.keep(STRING, "setbit"),
        // The destination comes after the operation.
        B::Bitop => {
            let (class, name) = if matches!(reply, Reply::Int(0)) {
                (GENERIC, "del")
            } else {
                (STRING, "set")
            };
            Told::of(vec![event(class, name, second)])
        }
        B::Getbit | B::Bitcount | B::Bitpos | B::BitfieldRo => Told::nothing(),
    }
}

fn stream<'a>(c: X, done: Done<'a>) -> Told<'a> {
    let key = done.key;
    let changes = done.changes;

    match c {
        X::Xadd => {
            let mut out = done.one(STREAM, "xadd");

            if logged(changes, "XTRIM") {
                out.push(event(STREAM, "xtrim", key));
            }

            Told::of(out)
        }
        X::Xtrim => done.keep(STREAM, "xtrim"),
        X::Xdel => done.keep(STREAM, "xdel"),
        // Only if something went, whatever was acknowledged.
        X::Xdelex | X::Xackdel if logged(changes, "XDEL") => {
            Told::of(vec![event(STREAM, "xdel", key)])
        }
        X::Xdelex | X::Xackdel => Told::nothing(),
        X::Xsetid => done.keep(STREAM, "xsetid"),
        X::Xcfgset => done.keep(STREAM, "xcfgset"),
        // The consumer may be new.
        X::Xreadgroup | X::Xclaim | X::Xautoclaim => Told::of(
            changes
                .iter()
                .filter(|c| c[0] == b"XGROUP" && group_verb(c) == Some(GroupVerb::CreateConsumer))
                .map(|c| event(STREAM, GroupVerb::CreateConsumer.event(), &c[2]))
                .collect(),
        ),
        // The key comes after the subcommand.
        X::Xgroup => {
            let events = changes.first().and_then(|change| {
                let verb = group_verb(change)?;
                Some(event(STREAM, verb.event(), &change[2]))
            });
            Told::of(events.into_iter().collect())
        }
        X::Xlen | X::Xrange | X::Xrevrange | X::Xread | X::Xack | X::Xpending | X::Xinfo => {
            Told::nothing()
        }
    }
}

fn zset<'a>(c: Z, done: Done<'a>) -> Told<'a> {
    let args = done.args;
    let changes = done.changes;

    match c {
        Z::Zadd if has(args, "INCR") => done.keep(ZSET, "zincr"),
        Z::Zadd => done.keep(ZSET, "zadd"),
        Z::Zincrby => done.keep(ZSET, "zincr"),
        Z::Zrem => done.shrink(ZSET, "zrem"),
        Z::Zpopmin => done.shrink(ZSET, "zpopmin"),
        Z::Zpopmax => done.shrink(ZSET, "zpopmax"),
        Z::Bzpopmin | Z::Bzpopmax => changes.first().map_or(Told::nothing(), |pop| {
            let name = if c == Z::Bzpopmin {
                "zpopmin"
            } else {
                "zpopmax"
            };
            Told::emptying(vec![event(ZSET, name, &pop[1])], &pop[1])
        }),
        Z::Zremrangebyrank => done.shrink(ZSET, "zremrangebyrank"),
        Z::Zremrangebyscore => done.shrink(ZSET, "zremrangebyscore"),
        Z::Zunionstore => done.stored(ZSET, "zunionstore"),
        Z::Zrangestore => done.stored(ZSET, "zrangestore"),
        Z::Zremrangebylex => done.shrink(ZSET, "zremrangebylex"),
        Z::Zmpop | Z::Bzmpop => changes.first().map_or(Told::nothing(), |pop| {
            // The direction comes last, or before `COUNT n`.
            let at = match args.len().checked_sub(2) {
                Some(at) if args[at].eq_ignore_ascii_case(b"COUNT") => at - 1,
                _ => args.len() - 1,
            };
            let name = if args[at].eq_ignore_ascii_case(b"MIN") {
                "zpopmin"
            } else {
                "zpopmax"
            };
            Told::emptying(vec![event(ZSET, name, &pop[1])], &pop[1])
        }),
        Z::Zinterstore => done.stored(ZSET, "zinterstore"),
        Z::Zdiffstore => done.stored(ZSET, "zdiffstore"),
        Z::Zscore
        | Z::Zmscore
        | Z::Zcard
        | Z::Zcount
        | Z::Zrange
        | Z::Zrangebyscore
        | Z::Zrank
        | Z::Zscan
        | Z::Zrevrangebyscore
        | Z::Zunion
        | Z::Zinter
        | Z::Zdiff
        | Z::Zrevrange
        | Z::Zrevrank
        | Z::Zrandmember
        | Z::Zlexcount
        | Z::Zrangebylex
        | Z::Zrevrangebylex
        | Z::Zintercard => Told::nothing(),
    }
}

fn markdown<'a>(c: Md, done: Done<'a>) -> Told<'a> {
    match c {
        Md::Set => done.keep(MODULE, "md.set"),
        Md::Append => done.keep(MODULE, "md.append"),
        Md::Get | Md::Toc | Md::Section | Md::Query => Told::nothing(),
    }
}

fn memory<'a>(c: Mem, done: Done<'a>) -> Told<'a> {
    match c {
        Mem::Add => done.keep(MODULE, "mem.add"),
        Mem::Del => done.shrink(MODULE, "mem.del"),
        Mem::Search | Mem::Get | Mem::Len | Mem::Restore | Mem::Touch | Mem::Seq => Told::nothing(),
    }
}
