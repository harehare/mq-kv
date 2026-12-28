//! Keyspace notifications: events published when keys change, expire or are
//! evicted, on `__keyspace@0__:<key>` and `__keyevent@0__:<event>`.

use super::Store;
use crate::command::table::GeoCmd as G;
use crate::command::table::KeyCmd;
use crate::command::table::{
    BitCmd as B, Command, GroupVerb, HashCmd as H, KeyCmd as K, ListCmd as L, MarkdownCmd as Md,
    MemoryCmd as Mem, PathHashCmd as P, SetCmd as S, StreamCmd as X, StringCmd as St, ZSetCmd as Z,
};
use crate::command::{CopyArgs, Logged, Removal};
use crate::db::Bytes;
use crate::db::DbIndex;
use crate::resp::{Args, Reply};

/// Which channels to publish on.
const KEYSPACE: u16 = 1 << 0;
const KEYEVENT: u16 = 1 << 1;
/// Which events to publish.
pub(super) const GENERIC: u16 = 1 << 2;
const STRING: u16 = 1 << 3;
const LIST: u16 = 1 << 4;
const SET: u16 = 1 << 5;
const HASH: u16 = 1 << 6;
const ZSET: u16 = 1 << 7;
const STREAM: u16 = 1 << 11;
pub(super) const EXPIRED: u16 = 1 << 8;
pub(super) const EVICTED: u16 = 1 << 9;
const MODULE: u16 = 1 << 10;
const PATHHASH: u16 = 1 << 12;

/// What `A` stands for, in the order `CONFIG GET` spells them.
const ALL: [(char, u16); 11] = [
    ('g', GENERIC),
    ('$', STRING),
    ('l', LIST),
    ('s', SET),
    ('h', HASH),
    ('z', ZSET),
    ('x', EXPIRED),
    ('e', EVICTED),
    ('t', STREAM),
    ('d', MODULE),
    ('p', PATHHASH),
];

/// Reads a `notify-keyspace-events` value such as `KEA` or `Ex`.
pub(super) fn parse(text: &str) -> Option<u16> {
    text.chars().try_fold(0, |flags, c| {
        let flag = match c {
            'A' => ALL.iter().fold(0, |all, &(_, f)| all | f),
            'K' => KEYSPACE,
            'E' => KEYEVENT,
            _ => ALL.iter().find(|&&(name, _)| name == c)?.1,
        };
        Some(flags | flag)
    })
}

/// The canonical spelling of `flags`.
pub(super) fn describe(flags: u16) -> String {
    let every = ALL.iter().all(|&(_, f)| flags & f != 0);
    let mut out = if every {
        "A".to_string()
    } else {
        ALL.iter()
            .filter(|&&(_, f)| flags & f != 0)
            .map(|&(name, _)| name)
            .collect()
    };

    for (name, flag) in [('K', KEYSPACE), ('E', KEYEVENT)] {
        if flags & flag != 0 {
            out.push(name);
        }
    }

    out
}

/// One thing that happened to one key.
struct Event {
    class: u16,
    name: &'static str,
    key: Bytes,
}

fn event(class: u16, name: &'static str, key: &[u8]) -> Event {
    Event {
        class,
        name,
        key: key.to_vec(),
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

/// The events of a command that logged `changes`, and the keys it may have
/// emptied.
fn events<'a>(
    command: Command,
    args: &'a [Bytes],
    reply: &Reply,
    changes: &'a [Args],
) -> (Vec<Event>, Option<&'a [u8]>) {
    let Some(key) = args.get(1).map(Vec::as_slice) else {
        return (Vec::new(), None);
    };
    let one = |class, name| vec![event(class, name, key)];
    let keep = |class, name| (one(class, name), None);
    let shrink = |class, name| (one(class, name), Some(key));
    let second = args.get(2).map_or(key, Vec::as_slice);
    let stored = |class, name| {
        let name = if matches!(reply, Reply::Int(0)) {
            return (vec![event(GENERIC, "del", key)], None);
        } else {
            name
        };
        (vec![event(class, name, key)], None)
    };

    match command {
        Command::String(c) => match c {
            St::Set | St::Setex | St::Psetex => {
                let mut out = one(STRING, "set");
                let expires = c != St::Set
                    || ["EX", "PX", "EXAT", "PXAT"]
                        .iter()
                        .any(|w| has(args.get(3..).unwrap_or_default(), w));

                if expires {
                    out.push(event(GENERIC, "expire", key));
                }

                (out, None)
            }
            St::Setnx | St::Getset => keep(STRING, "set"),
            St::Getdel | St::Delifeq | St::Delex => keep(GENERIC, "del"),
            St::Increx if logged(changes, "DEL") => keep(EXPIRED, "expired"),
            St::Increx if changes.is_empty() => (Vec::new(), None),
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

                (events, None)
            }
            St::Getex if logged(changes, "PERSIST") => keep(GENERIC, "persist"),
            St::Getex if logged(changes, "DEL") => keep(EXPIRED, "expired"),
            St::Getex => keep(GENERIC, "expire"),
            St::Setrange => keep(STRING, "setrange"),
            // Logged as the `SET` of each key.
            St::Msetex => (
                changes
                    .iter()
                    .flat_map(|c| {
                        let set = event(STRING, "set", &c[1]);
                        let expires = c.len() > 3;
                        [Some(set), expires.then(|| event(GENERIC, "expire", &c[1]))]
                    })
                    .flatten()
                    .collect(),
                None,
            ),
            St::Mset | St::Msetnx => (
                args[1..]
                    .iter()
                    .step_by(2)
                    .map(|k| event(STRING, "set", k))
                    .collect(),
                None,
            ),
            // Valkey names all four alike.
            St::Incr | St::Incrby | St::Decr | St::Decrby => keep(STRING, "incrby"),
            St::Incrbyfloat => keep(STRING, "incrbyfloat"),
            St::Append => keep(STRING, "append"),
            St::Get | St::Mget | St::Getrange | St::Substr | St::Strlen | St::Lcs => {
                (Vec::new(), None)
            }
        },
        Command::Keys(c) => match c {
            // Only the keys that were there are logged.
            K::Del | K::Unlink => (
                changes
                    .iter()
                    .filter(|c| c[0].eq_ignore_ascii_case(&args[0]))
                    .flat_map(|c| &c[1..])
                    .map(|k| event(GENERIC, "del", k))
                    .collect(),
                None,
            ),
            K::Rename | K::Renamenx => (
                vec![
                    event(GENERIC, "rename_from", key),
                    event(GENERIC, "rename_to", second),
                ],
                None,
            ),
            K::Copy => (vec![event(GENERIC, "copy_to", second)], None),
            K::Expire | K::Pexpire | K::Expireat | K::Pexpireat => {
                // A time that has passed.
                if logged(changes, "DEL") {
                    keep(EXPIRED, "expired")
                } else {
                    keep(GENERIC, "expire")
                }
            }
            K::Persist => keep(GENERIC, "persist"),
            K::Restore => keep(GENERIC, "restore"),
            _ => (Vec::new(), None),
        },
        Command::PathHash(c) => match c {
            P::Phset => keep(PATHHASH, "phset"),
            P::Phmset => keep(PATHHASH, "phmset"),
            P::Phdel => shrink(PATHHASH, "phdel"),
            P::Phpathdel => shrink(PATHHASH, "phpathdel"),
            P::Phget
            | P::Phmget
            | P::Phgetall
            | P::Phpathexists
            | P::Phpathcount
            | P::Phpathscan
            | P::Phprefixes
            | P::Phscan => (Vec::new(), None),
        },
        Command::Hash(c) => match c {
            H::Hset | H::Hsetnx | H::Hmset => keep(HASH, "hset"),
            H::Hgetdel => shrink(HASH, "hdel"),
            H::Hincrby => keep(HASH, "hincrby"),
            H::Hincrbyfloat => keep(HASH, "hincrbyfloat"),
            H::Hdel => shrink(HASH, "hdel"),
            H::Hpersist => keep(HASH, "hpersist"),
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

                (out, Some(key))
            }
            _ => (Vec::new(), None),
        },
        Command::List(c) => match c {
            L::Lpush | L::Lpushx => keep(LIST, "lpush"),
            L::Rpush | L::Rpushx => keep(LIST, "rpush"),
            L::Lpop => shrink(LIST, "lpop"),
            L::Rpop => shrink(LIST, "rpop"),
            // Logged as the pop it amounts to.
            L::Blpop | L::Brpop | L::Lmpop | L::Blmpop => {
                changes.first().map_or((Vec::new(), None), |pop| {
                    let name = if pop[0] == b"LPOP" { "lpop" } else { "rpop" };
                    (vec![event(LIST, name, &pop[1])], Some(&pop[1]))
                })
            }
            L::Lmove | L::Blmove | L::Rpoplpush | L::Brpoplpush => {
                changes.first().map_or((Vec::new(), None), |moved| {
                    let [_, from, to, take, put] = &moved[..] else {
                        return (Vec::new(), None);
                    };
                    let push = if put == b"LEFT" { "lpush" } else { "rpush" };
                    let pop = if take == b"LEFT" { "lpop" } else { "rpop" };
                    (
                        vec![event(LIST, push, to), event(LIST, pop, from)],
                        Some(from.as_slice()),
                    )
                })
            }
            L::Lset => keep(LIST, "lset"),
            L::Linsert => keep(LIST, "linsert"),
            L::Lrem => shrink(LIST, "lrem"),
            L::Ltrim => shrink(LIST, "ltrim"),
            L::Llen | L::Lrange | L::Lindex | L::Lpos => (Vec::new(), None),
        },
        // What is logged says whether a search stored or removed anything.
        Command::Geo(c) => match c {
            _ if changes.is_empty() => (Vec::new(), None),
            G::Geoadd => keep(ZSET, "zadd"),
            _ if logged(changes, "DEL") => {
                let gone = changes[0].get(1);
                let events = gone.map(|key| event(GENERIC, "del", key));
                (events.into_iter().collect(), None)
            }
            G::Geosearchstore => keep(ZSET, "geosearchstore"),
            _ => {
                let options = args.windows(2).rev();
                let to = options
                    .into_iter()
                    .find(|pair| pair[0].to_ascii_uppercase().starts_with(b"STORE"))
                    .map(|pair| event(ZSET, "georadiusstore", &pair[1]));
                (to.into_iter().collect(), None)
            }
        },
        // `PFMERGE` is told of as an addition too.
        Command::Hll(_) if changes.is_empty() => (Vec::new(), None),
        Command::Hll(_) => keep(STRING, "pfadd"),
        Command::Set(c) => match c {
            S::Sadd => keep(SET, "sadd"),
            S::Srem => shrink(SET, "srem"),
            S::Spop => shrink(SET, "spop"),
            S::Smove => (
                vec![event(SET, "srem", key), event(SET, "sadd", second)],
                Some(key),
            ),
            S::Sinterstore => stored(SET, "sinterstore"),
            S::Sunionstore => stored(SET, "sunionstore"),
            S::Sdiffstore => stored(SET, "sdiffstore"),
            _ => (Vec::new(), None),
        },
        Command::Bitmap(c) => match c {
            B::Setbit | B::Bitfield => keep(STRING, "setbit"),
            // The destination comes after the operation.
            B::Bitop => {
                let (class, name) = if matches!(reply, Reply::Int(0)) {
                    (GENERIC, "del")
                } else {
                    (STRING, "set")
                };
                (vec![event(class, name, second)], None)
            }
            _ => (Vec::new(), None),
        },
        Command::Inspect(_) => (Vec::new(), None),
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
            (events.into_iter().collect(), None)
        }
        Command::Stream(c) => match c {
            X::Xadd => {
                let mut out = one(STREAM, "xadd");

                if logged(changes, "XTRIM") {
                    out.push(event(STREAM, "xtrim", key));
                }

                (out, None)
            }
            X::Xtrim => keep(STREAM, "xtrim"),
            X::Xdel => keep(STREAM, "xdel"),
            // Only if something went, whatever was acknowledged.
            X::Xdelex | X::Xackdel if logged(changes, "XDEL") => {
                (vec![event(STREAM, "xdel", key)], None)
            }
            X::Xdelex | X::Xackdel => (Vec::new(), None),
            X::Xsetid => keep(STREAM, "xsetid"),
            // The consumer may be new.
            X::Xreadgroup | X::Xclaim | X::Xautoclaim => (
                changes
                    .iter()
                    .filter(|c| {
                        c[0] == b"XGROUP" && group_verb(c) == Some(GroupVerb::CreateConsumer)
                    })
                    .map(|c| event(STREAM, GroupVerb::CreateConsumer.event(), &c[2]))
                    .collect(),
                None,
            ),
            // The key comes after the subcommand.
            X::Xgroup => {
                let events = changes.first().and_then(|change| {
                    let verb = group_verb(change)?;
                    Some(event(STREAM, verb.event(), &change[2]))
                });
                (events.into_iter().collect(), None)
            }
            _ => (Vec::new(), None),
        },
        Command::ZSet(c) => match c {
            Z::Zadd if has(args, "INCR") => keep(ZSET, "zincr"),
            Z::Zadd => keep(ZSET, "zadd"),
            Z::Zincrby => keep(ZSET, "zincr"),
            Z::Zrem => shrink(ZSET, "zrem"),
            Z::Zpopmin => shrink(ZSET, "zpopmin"),
            Z::Zpopmax => shrink(ZSET, "zpopmax"),
            Z::Bzpopmin | Z::Bzpopmax => changes.first().map_or((Vec::new(), None), |pop| {
                let name = if c == Z::Bzpopmin {
                    "zpopmin"
                } else {
                    "zpopmax"
                };
                (vec![event(ZSET, name, &pop[1])], Some(&pop[1]))
            }),
            Z::Zremrangebyrank => shrink(ZSET, "zremrangebyrank"),
            Z::Zremrangebyscore => shrink(ZSET, "zremrangebyscore"),
            Z::Zunionstore => stored(ZSET, "zunionstore"),
            Z::Zrangestore => stored(ZSET, "zrangestore"),
            Z::Zremrangebylex => shrink(ZSET, "zremrangebylex"),
            Z::Zmpop | Z::Bzmpop => changes.first().map_or((Vec::new(), None), |pop| {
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
                (vec![event(ZSET, name, &pop[1])], Some(&pop[1]))
            }),
            Z::Zinterstore => stored(ZSET, "zinterstore"),
            Z::Zdiffstore => stored(ZSET, "zdiffstore"),
            _ => (Vec::new(), None),
        },
        Command::Markdown(c) => match c {
            Md::Set => keep(MODULE, "md.set"),
            Md::Append => keep(MODULE, "md.append"),
            _ => (Vec::new(), None),
        },
        Command::Memory(c) => match c {
            Mem::Add => keep(MODULE, "mem.add"),
            Mem::Del => shrink(MODULE, "mem.del"),
            _ => (Vec::new(), None),
        },
        _ => (Vec::new(), None),
    }
}

impl Store {
    fn publish_event(&mut self, db: DbIndex, class: u16, name: &str, key: &[u8]) {
        let flags = self.config.notify;

        if flags & class == 0 {
            return;
        }

        if flags & KEYSPACE != 0 {
            let mut channel = format!("__keyspace@{db}__:").into_bytes();
            channel.extend_from_slice(key);
            self.pubsub.publish(&channel, name.as_bytes());
        }

        if flags & KEYEVENT != 0 {
            let channel = format!("__keyevent@{db}__:{name}");
            self.pubsub.publish(channel.as_bytes(), key);
        }
    }

    /// Announces the keys and fields found to have expired, or evicted.
    pub(super) fn publish_removals(&mut self) {
        for removal in self.log.take_removals() {
            self.publish_event(removal.db, removal.class, removal.name, &removal.key);
        }
    }

    /// Announces what `command` did, given what it added to the log.
    pub(super) fn notify(
        &mut self,
        db: DbIndex,
        command: Command,
        args: &[Bytes],
        reply: &Reply,
        from: usize,
    ) {
        let to = self.log.commands().len();
        self.notify_logged(db, command, args, reply, from..to);
    }

    /// Like `notify`, for a command whose changes are `logged` in the log.
    pub(super) fn notify_logged(
        &mut self,
        db: DbIndex,
        command: Command,
        args: &[Bytes],
        reply: &Reply,
        logged: std::ops::Range<usize>,
    ) {
        if self.config.notify == 0 || self.is_replica() {
            return;
        }

        // Removals of what had expired are logged too, but announced apart.
        let expiries = self.log.removals();
        let changes: Vec<Args> = self.log.commands()[logged]
            .iter()
            .filter(|c| !expiries.iter().any(|removal| is_removal(c, removal)))
            .map(|c| c.args.clone())
            .collect();
        self.publish_removals();

        if changes.is_empty() {
            return;
        }

        match command {
            // These two reach into another database.
            Command::Keys(KeyCmd::Move) => {
                if let [_, key, to] = args
                    && let Some(to) = DbIndex::parse(to)
                {
                    self.publish_event(db, GENERIC, "move_from", key);
                    self.publish_event(to, GENERIC, "move_to", key);
                }
            }
            Command::Keys(KeyCmd::Copy) => {
                if let Ok(copy) = CopyArgs::parse(args) {
                    let to = copy.db.unwrap_or(db);
                    self.publish_event(to, GENERIC, "copy_to", copy.to);
                }
            }
            _ => {
                let (events, emptied) = events(command, args, reply, &changes);
                self.publish_all(db, events, emptied);
            }
        }
    }

    fn publish_all(&mut self, db: DbIndex, events: Vec<Event>, emptied: Option<&[u8]>) {
        for e in events {
            self.publish_event(db, e.class, e.name, &e.key);
        }

        if let Some(key) = emptied
            && self.dbs[db].value(key).is_none()
        {
            self.publish_event(db, GENERIC, "del", key);
        }
    }
}

/// Whether `command` is the logged form of the expiry `removal`.
fn is_removal(command: &Logged, removal: &Removal) -> bool {
    let logged_as: &[u8] = if removal.name == "hexpired" {
        b"HDEL"
    } else {
        b"DEL"
    };
    command.db == removal.db
        && command.args.len() > 1
        && command.args[0] == logged_as
        && command.args[1] == removal.key
}
