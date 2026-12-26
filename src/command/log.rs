//! The changes made, as commands that reproduce them. Every command the server
//! writes to the AOF or sends to a replica is built here.

use super::Side;
use super::table::GroupVerb;
use crate::db::Bytes;
use crate::recall::NoteId;
use crate::resp::Args;
use crate::stream::StreamId;
use crate::time::UnixMillis;

/// Changes waiting to be written out.
#[derive(Default)]
pub struct Log {
    commands: Vec<Args>,
    enabled: bool,
    /// Keys and fields that expired or were evicted, to be announced.
    removals: Vec<Removal>,
}

/// The class of event, its name and the key.
pub type Removal = (u16, &'static str, Bytes);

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
            commands: Vec::new(),
            enabled: true,
            removals: Vec::new(),
        }
    }

    /// Turns recording on or off; off saves copying when nothing reads the log.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// The recorded commands, oldest first.
    pub fn commands(&self) -> &[Args] {
        &self.commands
    }

    /// Whether nothing has been recorded.
    pub fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }

    /// Removes and returns everything recorded.
    pub fn take(&mut self) -> Vec<Args> {
        std::mem::take(&mut self.commands)
    }

    /// Hands back the emptied buffer from `take`, keeping its allocation.
    pub fn reuse(&mut self, mut buffer: Vec<Args>) {
        buffer.clear();
        self.commands = buffer;
    }

    fn push(&mut self, command: impl FnOnce() -> Args) {
        if self.enabled {
            self.commands.push(command());
        }
    }

    /// Notes a removal the server did on its own, to be announced.
    pub fn removed(&mut self, class: u16, name: &'static str, key: &[u8]) {
        if self.enabled {
            self.removals.push((class, name, key.to_vec()));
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
            self.commands.insert(0, args([b"MULTI"]));
            self.commands.push(args([b"EXEC"]));
        }
    }
}
