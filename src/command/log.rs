//! The changes made, as commands that reproduce them. Every command the server
//! writes to the AOF or sends to a replica is built here.

use super::Side;
use super::keys::CopyArgs;
use super::table::{BitCmd, Command, GeoCmd, GroupVerb, HllCmd, KeyCmd, SetCmd, Spec, ZSetCmd};
use crate::db::{Bytes, DbIndex};
use crate::recall::NoteId;
use crate::resp;
use crate::resp::Args;
use crate::stream::StreamId;
use crate::time::UnixMillis;

/// Marks a command that was not run in database 0, when written out. Each says
/// for itself where it goes, so a log cut anywhere, or taken up in the middle by
/// a replica, needs nothing from what came before.
const IN_DB: &[u8] = b"INDB";

/// A change, as the command that makes it and the database it was made in.
#[derive(Debug, Clone, PartialEq)]
pub struct Logged {
    /// Where it was run.
    pub db: DbIndex,
    /// The command, its name first.
    pub args: Args,
}

impl Logged {
    /// A command of database 0, or one that is of no database.
    pub fn first(args: Args) -> Self {
        Self {
            db: DbIndex::FIRST,
            args,
        }
    }

    /// Writes it as it is kept and sent: `INDB n command...` outside database 0.
    pub fn encode(&self, out: &mut Vec<u8>) {
        encode_in(self.db, &self.args, out);
    }

    /// Reads what `encode` wrote, once parsed.
    pub fn parse(mut args: Args) -> std::result::Result<Self, &'static str> {
        // What runs a command takes for granted that it has a name.
        if args.first().ok_or("empty command")? != IN_DB {
            return Ok(Self::first(args));
        }

        let db = args.get(1).and_then(|n| DbIndex::parse(n));
        let db = db.ok_or("bad database number")?;
        args.drain(..2);

        if args.is_empty() {
            return Err("empty command");
        }

        Ok(Self { db, args })
    }
}

impl Logged {
    /// The keys it changes, each with its database. `spec` is its command's.
    pub(crate) fn keys<'a>(&'a self, spec: &Spec) -> Vec<(DbIndex, &'a [u8])> {
        let mut keys: Vec<_> = spec.keys(&self.args).map(|k| (self.db, k)).collect();

        // These two also reach into the database they name.
        match spec.command {
            Command::Keys(KeyCmd::Move) => {
                if let [_, key, to] = self.args.as_slice()
                    && let Some(to) = DbIndex::parse(to)
                {
                    keys.push((to, key));
                }
            }
            Command::Keys(KeyCmd::Copy) => {
                if let Ok(CopyArgs { db: Some(to), .. }) = CopyArgs::parse(&self.args)
                    && let [_, destination] = keys.as_mut_slice()
                {
                    destination.0 = to;
                }
            }
            _ => {}
        }

        keys
    }
}

impl Logged {
    /// Those of `keys` that may differ after it: not what it only reads.
    pub(crate) fn changed_keys<'a>(&'a self, spec: &Spec) -> Vec<(DbIndex, &'a [u8])> {
        let mut keys = self.keys(spec);

        match spec.command {
            // The source comes first.
            Command::Keys(KeyCmd::Copy) => {
                keys.drain(..keys.len().min(1));
            }
            // The sources come after, also where `STORE` is an option.
            Command::Geo(GeoCmd::Georadius | GeoCmd::Georadiusbymember) | Command::Sort(_) => {
                keys.truncate(1);
            }
            Command::Set(SetCmd::Sunionstore | SetCmd::Sinterstore | SetCmd::Sdiffstore)
            | Command::ZSet(
                ZSetCmd::Zunionstore
                | ZSetCmd::Zinterstore
                | ZSetCmd::Zdiffstore
                | ZSetCmd::Zrangestore,
            )
            | Command::Geo(GeoCmd::Geosearchstore)
            | Command::Bitmap(BitCmd::Bitop)
            | Command::Hll(HllCmd::Pfmerge) => keys.truncate(1),
            _ => {}
        }

        keys
    }
}

/// Starts a command of the database `db` with `len` arguments, each to be added
/// by `resp::encode_argument`.
pub(crate) fn start_in(db: DbIndex, len: usize, out: &mut Vec<u8>) {
    if db == DbIndex::FIRST {
        return resp::encode_command_start(len, out);
    }

    resp::encode_command_start(len + 2, out);
    resp::encode_argument(IN_DB, out);
    resp::encode_argument(db.to_string().as_bytes(), out);
}

/// Encodes a command of the database `db`.
pub(crate) fn encode_in(db: DbIndex, args: &[Bytes], out: &mut Vec<u8>) {
    start_in(db, args.len(), out);

    for arg in args {
        resp::encode_argument(arg, out);
    }
}

/// Changes waiting to be written out.
#[derive(Default)]
pub struct Log {
    /// The database that what is recorded now is made in.
    db: DbIndex,
    commands: Vec<Logged>,
    enabled: bool,
    /// Keys and fields that expired or were evicted, to be announced.
    removals: Vec<Removal>,
}

/// The class of event, its name and the key.
#[derive(Debug)]
pub struct Removal {
    /// Where the key was.
    pub db: DbIndex,
    /// The class of event.
    pub class: u16,
    /// Its name.
    pub name: &'static str,
    /// The key.
    pub key: Bytes,
}

fn args<const N: usize>(parts: [&[u8]; N]) -> Args {
    parts.iter().map(|p| p.to_vec()).collect()
}

fn number(n: u64) -> Bytes {
    n.to_string().into_bytes()
}

/// How `ENTRIESREAD` spells a count that may not be known.
pub(crate) fn entries_read(read: Option<u64>) -> Bytes {
    read.map_or_else(|| b"-1".to_vec(), number)
}

/// `XCLAIM ... FORCE JUSTID`, which makes `id` pending just so.
pub(crate) fn claim_command(
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
    id: StreamId,
    delivered_at: u64,
    deliveries: u64,
) -> Args {
    args([
        b"XCLAIM",
        key,
        group,
        consumer,
        b"0",
        id.to_string().as_bytes(),
        b"TIME",
        &number(delivered_at),
        b"RETRYCOUNT",
        &number(deliveries),
        b"FORCE",
        b"JUSTID",
    ])
}

impl Log {
    /// A log that keeps what it is given.
    pub fn recording() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }

    /// What is recorded from now on is made in `db`.
    pub fn set_db(&mut self, db: DbIndex) {
        self.db = db;
    }

    /// Turns recording on or off; off saves copying when nothing reads the log.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// The recorded commands, oldest first.
    pub fn commands(&self) -> &[Logged] {
        &self.commands
    }

    /// Whether nothing has been recorded.
    pub fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }

    /// Removes and returns everything recorded.
    pub fn take(&mut self) -> Vec<Logged> {
        std::mem::take(&mut self.commands)
    }

    /// Hands back the emptied buffer from `take`, keeping its allocation.
    pub fn reuse(&mut self, mut buffer: Vec<Logged>) {
        buffer.clear();
        self.commands = buffer;
    }

    /// Hands back what `take` gave, as it was.
    pub fn put_back(&mut self, commands: Vec<Logged>) {
        self.commands = commands;
    }

    fn push(&mut self, command: impl FnOnce() -> Args) {
        if self.enabled {
            let args = command();
            self.commands.push(Logged { db: self.db, args });
        }
    }

    /// Notes a removal the server did on its own, to be announced.
    pub fn removed(&mut self, class: u16, name: &'static str, key: &[u8]) {
        if self.enabled {
            self.removals.push(Removal {
                db: self.db,
                class,
                name,
                key: key.to_vec(),
            });
        }
    }

    /// The removals not yet announced.
    pub fn removals(&self) -> &[Removal] {
        &self.removals
    }

    /// Removes and returns the removals.
    pub fn take_removals(&mut self) -> Vec<Removal> {
        std::mem::take(&mut self.removals)
    }

    /// Records a command that replays as it was received.
    pub fn verbatim(&mut self, command: &[Bytes]) {
        self.push(|| command.to_vec());
    }

    /// `DEL key`
    pub fn del(&mut self, key: &[u8]) {
        self.push(|| args([b"DEL", key]));
    }

    /// `SET key value`, with the expiry as an absolute time.
    pub fn set(&mut self, key: &[u8], value: &[u8], expire_at: Option<UnixMillis>) {
        self.push(|| {
            let mut command = args([b"SET", key, value]);

            if let Some(at) = expire_at {
                command.extend([b"PXAT".to_vec(), number(at.get())]);
            }

            command
        });
    }

    /// `PEXPIREAT key at`
    pub fn expire_at(&mut self, key: &[u8], at: UnixMillis) {
        self.push(|| args([b"PEXPIREAT", key, &number(at.get())]));
    }

    /// `HPERSIST key FIELDS n field...`
    pub fn hpersist(&mut self, key: &[u8], fields: &[Bytes]) {
        self.push(|| {
            let count = number(fields.len() as u64);
            let mut command = args([b"HPERSIST", key, b"FIELDS", &count]);
            command.extend_from_slice(fields);
            command
        });
    }

    /// `PERSIST key`
    pub fn persist(&mut self, key: &[u8]) {
        self.push(|| args([b"PERSIST", key]));
    }

    /// `HSET key field value`
    pub fn hset(&mut self, key: &[u8], field: &[u8], value: &[u8]) {
        self.push(|| args([b"HSET", key, field, value]));
    }

    /// `HDEL key field...`
    pub fn hdel(&mut self, key: &[u8], fields: Vec<Bytes>) {
        self.push(|| {
            let mut command = args([b"HDEL", key]);
            command.extend(fields);
            command
        });
    }

    /// `HPEXPIREAT key at FIELDS n field...`
    pub fn hexpire_at(&mut self, key: &[u8], at: UnixMillis, fields: &[Bytes]) {
        self.push(|| {
            let mut command = args([
                b"HPEXPIREAT",
                key,
                &number(at.get()),
                b"FIELDS",
                &number(fields.len() as u64),
            ]);
            command.extend_from_slice(fields);
            command
        });
    }

    /// `SREM key member...`
    pub fn srem(&mut self, key: &[u8], members: &[Bytes]) {
        self.push(|| {
            let mut command = args([b"SREM", key]);
            command.extend_from_slice(members);
            command
        });
    }

    /// `ZREM key member...`
    pub fn zrem(&mut self, key: &[u8], members: impl IntoIterator<Item = Bytes>) {
        self.push(|| {
            let mut command = args([b"ZREM", key]);
            command.extend(members);
            command
        });
    }

    /// `RPUSH key value...`
    pub fn rpush(&mut self, key: &[u8], values: &[Bytes]) {
        self.push(|| {
            let mut command = args([b"RPUSH", key]);
            command.extend_from_slice(values);
            command
        });
    }

    /// `XADD key id field value...`
    pub fn xadd(&mut self, key: &[u8], id: StreamId, fields: &[Bytes]) {
        self.push(|| {
            let mut command = args([b"XADD", key, id.to_string().as_bytes()]);
            command.extend_from_slice(fields);
            command
        });
    }

    /// `XTRIM key MAXLEN len`
    pub fn xtrim(&mut self, key: &[u8], len: usize) {
        self.push(|| args([b"XTRIM", key, b"MAXLEN", &number(len as u64)]));
    }

    /// `claim_command`
    pub fn xclaim(
        &mut self,
        key: &[u8],
        group: &[u8],
        consumer: &[u8],
        id: StreamId,
        delivered_at: u64,
        deliveries: u64,
    ) {
        self.push(|| claim_command(key, group, consumer, id, delivered_at, deliveries));
    }

    /// `XACK key group id...`
    pub fn xack(&mut self, key: &[u8], group: &[u8], ids: &[StreamId]) {
        // In parts, so that none has more arguments than a command may.
        for part in ids.chunks(1024) {
            self.push(|| {
                let mut command = args([b"XACK", key, group]);
                command.extend(part.iter().map(|id| id.to_string().into_bytes()));
                command
            });
        }
    }

    /// `XDEL key id...`
    pub fn xdel(&mut self, key: &[u8], ids: &[StreamId]) {
        for part in ids.chunks(1024) {
            self.push(|| {
                let mut command = args([b"XDEL", key]);
                command.extend(part.iter().map(|id| id.to_string().into_bytes()));
                command
            });
        }
    }

    /// `XGROUP CREATE key group id MKSTREAM ENTRIESREAD n`
    pub fn xgroup_create(&mut self, key: &[u8], group: &[u8], id: StreamId, read: Option<u64>) {
        self.push(|| {
            args([
                b"XGROUP",
                GroupVerb::Create.name().as_bytes(),
                key,
                group,
                id.to_string().as_bytes(),
                b"MKSTREAM",
                b"ENTRIESREAD",
                &entries_read(read),
            ])
        });
    }

    /// `XGROUP SETID key group id ENTRIESREAD n`
    pub fn xgroup_set_id(&mut self, key: &[u8], group: &[u8], id: StreamId, read: Option<u64>) {
        self.push(|| {
            args([
                b"XGROUP",
                GroupVerb::SetId.name().as_bytes(),
                key,
                group,
                id.to_string().as_bytes(),
                b"ENTRIESREAD",
                &entries_read(read),
            ])
        });
    }

    /// `XGROUP DESTROY key group`
    pub fn xgroup_destroy(&mut self, key: &[u8], group: &[u8]) {
        self.push(|| args([b"XGROUP", GroupVerb::Destroy.name().as_bytes(), key, group]));
    }

    /// `XGROUP CREATECONSUMER key group consumer`
    pub fn xgroup_create_consumer(&mut self, key: &[u8], group: &[u8], consumer: &[u8]) {
        self.push(|| {
            args([
                b"XGROUP",
                GroupVerb::CreateConsumer.name().as_bytes(),
                key,
                group,
                consumer,
            ])
        });
    }

    /// `XGROUP DELCONSUMER key group consumer`
    pub fn xgroup_delete_consumer(&mut self, key: &[u8], group: &[u8], consumer: &[u8]) {
        self.push(|| {
            args([
                b"XGROUP",
                GroupVerb::DeleteConsumer.name().as_bytes(),
                key,
                group,
                consumer,
            ])
        });
    }

    /// `LPOP key count` or `RPOP key count`
    pub fn pop_count(&mut self, side: Side, key: &[u8], count: usize) {
        let name: &[u8] = match side {
            Side::Left => b"LPOP",
            Side::Right => b"RPOP",
        };
        self.push(|| args([name, key, &number(count as u64)]));
    }

    /// `LPOP key` or `RPOP key`
    pub fn pop(&mut self, side: Side, key: &[u8]) {
        let name: &[u8] = match side {
            Side::Left => b"LPOP",
            Side::Right => b"RPOP",
        };

        self.push(|| args([name, key]));
    }

    /// `LMOVE from to LEFT|RIGHT LEFT|RIGHT`
    pub fn lmove(&mut self, from: &[u8], to: &[u8], take: Side, put: Side) {
        self.push(|| args([b"LMOVE", from, to, take.name(), put.name()]));
    }

    /// A note with everything needed to recreate it.
    pub fn mem_restore(&mut self, command: impl FnOnce() -> Args) {
        self.push(command);
    }

    /// `MEM.DEL key id`
    pub fn mem_del(&mut self, key: &[u8], id: NoteId) {
        self.push(|| args([b"MEM.DEL", key, &number(id.0)]));
    }

    /// `MEM.TOUCH key at id...`
    pub fn mem_touch(&mut self, key: &[u8], at: u64, ids: impl IntoIterator<Item = NoteId>) {
        self.push(|| {
            let mut command = args([b"MEM.TOUCH", key, &number(at)]);
            command.extend(ids.into_iter().map(|id| number(id.0)));
            command
        });
    }

    /// Surrounds what was recorded with `MULTI` and `EXEC`, so that it applies
    /// as a whole.
    pub fn wrap_in_transaction(&mut self) {
        if self.commands.len() > 1 {
            self.commands.insert(0, Logged::first(args([b"MULTI"])));
            self.commands.push(Logged::first(args([b"EXEC"])));
        }
    }
}
