//! Publish and subscribe. Messages are not stored: whoever is subscribed when
//! one is published gets it.

use std::collections::{BTreeSet, HashMap, HashSet};

use super::session::Subscriptions;
use super::{ClientId, Store};
use crate::command::script::Publisher;
use crate::command::table::PubSubCmd;
use crate::db::Bytes;
use crate::glob::matches;
use crate::resp::{Protocol, Reply};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Channel,
    Pattern,
    /// Its own set of channels, which patterns do not see.
    Shard,
}

impl Kind {
    fn subscribed(self) -> &'static str {
        match self {
            Self::Channel => "subscribe",
            Self::Pattern => "psubscribe",
            Self::Shard => "ssubscribe",
        }
    }

    fn unsubscribed(self) -> &'static str {
        match self {
            Self::Channel => "unsubscribe",
            Self::Pattern => "punsubscribe",
            Self::Shard => "sunsubscribe",
        }
    }

    fn held(self, of: &mut Subscriptions) -> &mut BTreeSet<Bytes> {
        match self {
            Self::Channel => &mut of.channels,
            Self::Pattern => &mut of.patterns,
            Self::Shard => &mut of.shards,
        }
    }

    /// How many a confirmation of this kind says there are.
    fn count(self, of: &Subscriptions) -> usize {
        match self {
            Self::Shard => of.shards.len(),
            Self::Channel | Self::Pattern => of.count(),
        }
    }
}

type Subscribers = HashMap<Bytes, BTreeSet<ClientId>>;

/// Who is subscribed to what, and messages not yet delivered.
#[derive(Default)]
pub(super) struct PubSub {
    channels: Subscribers,
    patterns: Subscribers,
    shards: Subscribers,
    /// Clients shown every command as it runs.
    monitors: BTreeSet<ClientId>,
    /// Encoded messages not yet handed to their connections.
    mail: HashMap<ClientId, Vec<u8>>,
    /// Clients that speak RESP3.
    resp3: HashSet<ClientId>,
}

impl Publisher for PubSub {
    fn publish(&mut self, channel: &[u8], message: &[u8]) -> usize {
        PubSub::publish(self, channel, message)
    }
}

impl PubSub {
    /// How many channels, patterns and shard channels someone subscribes to.
    pub fn subscribed(&self) -> [usize; 3] {
        [&self.channels, &self.patterns, &self.shards].map(|s| s.len())
    }

    fn has_subscribers(&self) -> bool {
        !self.channels.is_empty() || !self.patterns.is_empty() || !self.shards.is_empty()
    }

    pub fn set_protocol(&mut self, id: ClientId, protocol: Protocol) {
        match protocol {
            Protocol::Resp2 => self.resp3.remove(&id),
            Protocol::Resp3 => self.resp3.insert(id),
        };
    }

    pub fn pending_bytes(&self) -> usize {
        self.mail.values().map(Vec::capacity).sum()
    }

    pub fn take_into(&mut self, id: ClientId, output: &mut Vec<u8>) {
        if !self.mail.is_empty()
            && let Some(mut messages) = self.mail.remove(&id)
        {
            output.append(&mut messages);
        }
    }

    pub fn take_all(&mut self) -> HashMap<ClientId, Vec<u8>> {
        std::mem::take(&mut self.mail)
    }

    fn of(&mut self, kind: Kind) -> &mut Subscribers {
        match kind {
            Kind::Channel => &mut self.channels,
            Kind::Pattern => &mut self.patterns,
            Kind::Shard => &mut self.shards,
        }
    }

    fn post(&mut self, id: ClientId, fields: &[&[u8]]) {
        self.push(id, fields.iter().map(|f| Reply::Bulk(f.to_vec())).collect());
    }

    /// Sends a client something it did not just ask for.
    pub fn push(&mut self, id: ClientId, fields: Vec<Reply>) {
        let message = Reply::Push(fields);
        let protocol = if self.resp3.contains(&id) {
            Protocol::Resp3
        } else {
            Protocol::Resp2
        };
        message.encode(self.mail.entry(id).or_default(), protocol);
    }

    pub fn monitor(&mut self, id: ClientId) {
        self.monitors.insert(id);
    }

    pub fn is_monitor(&self, id: ClientId) -> bool {
        self.monitors.contains(&id)
    }

    pub fn is_monitored(&self) -> bool {
        !self.monitors.is_empty()
    }

    /// Sends `line` to whoever is monitoring.
    pub fn show(&mut self, line: &str) {
        for &id in &self.monitors {
            let out = self.mail.entry(id).or_default();
            out.push(b'+');
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }

    /// Returns how many subscriptions the message reached.
    pub fn publish(&mut self, channel: &[u8], message: &[u8]) -> usize {
        let direct: Vec<ClientId> = self
            .channels
            .get(channel)
            .into_iter()
            .flatten()
            .copied()
            .collect();
        let by_pattern: Vec<(Bytes, ClientId)> = self
            .patterns
            .iter()
            .filter(|(pattern, _)| matches(pattern, channel))
            .flat_map(|(pattern, ids)| ids.iter().map(|&id| (pattern.clone(), id)))
            .collect();
        for &id in &direct {
            self.post(id, &[b"message", channel, message]);
        }

        for (pattern, id) in &by_pattern {
            self.post(*id, &[b"pmessage", pattern, channel, message]);
        }

        direct.len() + by_pattern.len()
    }

    /// As `publish`, for `SSUBSCRIBE`rs.
    pub fn publish_shard(&mut self, channel: &[u8], message: &[u8]) -> usize {
        let to: Vec<ClientId> = self
            .shards
            .get(channel)
            .into_iter()
            .flatten()
            .copied()
            .collect();

        for &id in &to {
            self.post(id, &[b"smessage", channel, message]);
        }

        to.len()
    }

    fn remove(&mut self, kind: Kind, name: &[u8], id: ClientId) {
        let subscribers = self.of(kind);

        if let Some(ids) = subscribers.get_mut(name) {
            ids.remove(&id);

            if ids.is_empty() {
                subscribers.remove(name);
            }
        }
    }
}

/// The channels with subscribers, or those that match.
fn channels_of(subscribers: &Subscribers, pattern: Option<&Bytes>) -> Reply {
    let names = subscribers
        .keys()
        .filter(|c| pattern.is_none_or(|p| matches(p, c)))
        .map(|c| Reply::Bulk(c.clone()));
    Reply::Array(names.collect())
}

/// Each channel with how many are subscribed to it.
fn numbers(subscribers: &Subscribers, channels: &[Bytes]) -> Reply {
    let each = channels.iter().flat_map(|c| {
        let count = subscribers.get(c).map_or(0, BTreeSet::len);
        [Reply::Bulk(c.clone()), Reply::count(count)]
    });
    Reply::Array(each.collect())
}

fn confirmation(word: &str, name: Option<&[u8]>, count: usize) -> Reply {
    Reply::Push(vec![
        Reply::Bulk(word.as_bytes().to_vec()),
        name.map_or(Reply::Null, |n| Reply::Bulk(n.to_vec())),
        Reply::count(count),
    ])
}

impl Store {
    /// Whether the client is in subscriber mode.
    pub(super) fn is_subscribed(&self, id: ClientId) -> bool {
        self.sessions
            .get(&id)
            .is_some_and(|s| s.subscriptions.count() + s.subscriptions.shards.len() > 0)
    }

    /// The publish and subscribe commands.
    pub(super) fn pubsub_command(
        &mut self,
        id: ClientId,
        command: PubSubCmd,
        args: &[Bytes],
    ) -> Reply {
        let names = &args[1..];

        match command {
            PubSubCmd::Subscribe => self.subscribe(id, Kind::Channel, names),
            PubSubCmd::Psubscribe => self.subscribe(id, Kind::Pattern, names),
            PubSubCmd::Unsubscribe => self.unsubscribe(id, Kind::Channel, names),
            PubSubCmd::Punsubscribe => self.unsubscribe(id, Kind::Pattern, names),
            PubSubCmd::Ssubscribe => self.subscribe(id, Kind::Shard, names),
            PubSubCmd::Sunsubscribe => self.unsubscribe(id, Kind::Shard, names),
            PubSubCmd::Publish | PubSubCmd::Spublish => match names {
                [channel, message] => {
                    let reached = if command == PubSubCmd::Publish {
                        self.spread_message(channel, message);
                        self.pubsub.publish(channel, message)
                    } else {
                        self.pubsub.publish_shard(channel, message)
                    };
                    // For replicas' subscribers.
                    self.log.set_enabled(self.logging());
                    self.log.verbatim(args);
                    self.drain_log();
                    Reply::count(reached)
                }
                _ => Reply::Error("ERR wrong number of arguments".into()),
            },
            PubSubCmd::Pubsub => self.inspect(names),
        }
    }

    fn subscribe(&mut self, id: ClientId, kind: Kind, names: &[Bytes]) -> Reply {
        let Some(session) = self.sessions.get_mut(&id) else {
            return Reply::Error("ERR no session".into());
        };
        let mut replies = Vec::with_capacity(names.len());

        for name in names {
            kind.held(&mut session.subscriptions).insert(name.clone());
            self.pubsub
                .of(kind)
                .entry(name.clone())
                .or_default()
                .insert(id);
            let count = kind.count(&session.subscriptions);
            replies.push(confirmation(kind.subscribed(), Some(name), count));
        }

        Reply::Many(replies)
    }

    /// With no names, everything of that kind.
    fn unsubscribe(&mut self, id: ClientId, kind: Kind, names: &[Bytes]) -> Reply {
        let Some(session) = self.sessions.get_mut(&id) else {
            return Reply::Error("ERR no session".into());
        };
        let names: Vec<Bytes> = if names.is_empty() {
            kind.held(&mut session.subscriptions)
                .iter()
                .cloned()
                .collect()
        } else {
            names.to_vec()
        };
        let mut replies = Vec::with_capacity(names.len());

        for name in &names {
            kind.held(&mut session.subscriptions).remove(name);
            self.pubsub.remove(kind, name, id);
            let count = kind.count(&session.subscriptions);
            replies.push(confirmation(kind.unsubscribed(), Some(name), count));
        }

        if replies.is_empty() {
            let count = kind.count(&session.subscriptions);
            replies.push(confirmation(kind.unsubscribed(), None, count));
        }

        Reply::Many(replies)
    }

    /// Removes every subscription of a client.
    pub(super) fn unsubscribe_all(&mut self, id: ClientId) {
        self.unsubscribe(id, Kind::Channel, &[]);
        self.unsubscribe(id, Kind::Pattern, &[]);
        self.unsubscribe(id, Kind::Shard, &[]);
        self.pubsub.monitors.remove(&id);
        self.pubsub.mail.remove(&id);
    }

    /// `PUBSUB CHANNELS [pattern] | NUMSUB [channel...] | NUMPAT`
    fn inspect(&self, args: &[Bytes]) -> Reply {
        let sub = args.first().map(|a| a.to_ascii_uppercase());
        let rest = args.get(1..).unwrap_or_default();

        match (sub.as_deref(), rest) {
            (Some(b"CHANNELS"), pattern) if pattern.len() <= 1 => {
                channels_of(&self.pubsub.channels, pattern.first())
            }
            (Some(b"NUMSUB"), channels) => numbers(&self.pubsub.channels, channels),
            (Some(b"SHARDCHANNELS"), pattern) if pattern.len() <= 1 => {
                channels_of(&self.pubsub.shards, pattern.first())
            }
            (Some(b"SHARDNUMSUB"), channels) => numbers(&self.pubsub.shards, channels),
            (Some(b"NUMPAT"), []) => Reply::count(self.pubsub.patterns.len()),
            _ => Reply::Error("ERR PUBSUB takes CHANNELS, NUMSUB or NUMPAT".into()),
        }
    }

    /// While subscribed, RESP2 allows only a few commands; RESP3 tells
    /// messages from replies, so allows all.
    pub(super) fn check_subscribed(
        &self,
        id: ClientId,
        spec: &crate::command::table::Spec,
    ) -> Result<(), Reply> {
        use crate::command::table::{Command, ConnectionCmd as C};
        let allowed = matches!(
            spec.command,
            Command::PubSub(
                PubSubCmd::Subscribe
                    | PubSubCmd::Unsubscribe
                    | PubSubCmd::Psubscribe
                    | PubSubCmd::Punsubscribe
                    | PubSubCmd::Ssubscribe
                    | PubSubCmd::Sunsubscribe
            ) | Command::Connection(C::Ping | C::Quit | C::Reset)
        );

        if allowed
            || !self.pubsub.has_subscribers()
            || !self.is_subscribed(id)
            || self.protocol(id) == Protocol::Resp3
        {
            return Ok(());
        }

        Err(Reply::Error(format!(
            "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET \
             are allowed in this context",
            spec.name.to_lowercase()
        )))
    }
}
