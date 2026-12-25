//! Publish and subscribe. Messages are not stored: whoever is subscribed when
//! one is published gets it.

use std::collections::{BTreeSet, HashMap, HashSet};

use super::{ClientId, Store};
use crate::command::table::PubSubCmd;
use crate::db::Bytes;
use crate::glob::matches;
use crate::resp::{Protocol, Reply};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Channel,
    Pattern,
}

type Subscribers = HashMap<Bytes, BTreeSet<ClientId>>;

/// Who is subscribed to what, and messages not yet delivered.
#[derive(Default)]
pub(super) struct PubSub {
    channels: Subscribers,
    patterns: Subscribers,
    /// Encoded messages not yet handed to their connections.
    mail: HashMap<ClientId, Vec<u8>>,
    /// Clients that speak RESP3.
    resp3: HashSet<ClientId>,
}

impl PubSub {
    fn has_subscribers(&self) -> bool {
        !self.channels.is_empty() || !self.patterns.is_empty()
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
        }
    }

    fn post(&mut self, id: ClientId, fields: &[&[u8]]) {
        let message = Reply::Push(fields.iter().map(|f| Reply::Bulk(f.to_vec())).collect());
        let protocol = if self.resp3.contains(&id) {
            Protocol::Resp3
        } else {
            Protocol::Resp2
        };
        message.encode(self.mail.entry(id).or_default(), protocol);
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

fn confirmation(word: &str, name: Option<&[u8]>, count: usize) -> Reply {
    Reply::Push(vec![
        Reply::Bulk(word.as_bytes().to_vec()),
        name.map_or(Reply::Null, |n| Reply::Bulk(n.to_vec())),
        Reply::Int(count as i64),
    ])
}

impl Store {
    /// Whether the client is in subscriber mode.
    pub(super) fn is_subscribed(&self, id: ClientId) -> bool {
        self.sessions
            .get(&id)
            .is_some_and(|s| s.subscriptions.count() > 0)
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
            PubSubCmd::Publish => match names {
                [channel, message] => {
                    let reached = self.pubsub.publish(channel, message);
                    // For replicas' subscribers.
                    self.log.set_enabled(self.logging());
                    self.log.verbatim(args);
                    self.drain_log();
                    Reply::Int(reached as i64)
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

        let word = match kind {
            Kind::Channel => "subscribe",
            Kind::Pattern => "psubscribe",
        };

        let mut replies = Vec::with_capacity(names.len());

        for name in names {
            let held = match kind {
                Kind::Channel => &mut session.subscriptions.channels,
                Kind::Pattern => &mut session.subscriptions.patterns,
            };

            held.insert(name.clone());
            self.pubsub
                .of(kind)
                .entry(name.clone())
                .or_default()
                .insert(id);
            replies.push(confirmation(
                word,
                Some(name),
                session.subscriptions.count(),
            ));
        }

        Reply::Many(replies)
    }

    /// With no names, everything of that kind.
    fn unsubscribe(&mut self, id: ClientId, kind: Kind, names: &[Bytes]) -> Reply {
        let Some(session) = self.sessions.get_mut(&id) else {
            return Reply::Error("ERR no session".into());
        };

        let word = match kind {
            Kind::Channel => "unsubscribe",
            Kind::Pattern => "punsubscribe",
        };

        let held = match kind {
            Kind::Channel => &session.subscriptions.channels,
            Kind::Pattern => &session.subscriptions.patterns,
        };

        let names: Vec<Bytes> = if names.is_empty() {
            held.iter().cloned().collect()
        } else {
            names.to_vec()
        };

        let mut replies = Vec::with_capacity(names.len());

        for name in &names {
            match kind {
                Kind::Channel => session.subscriptions.channels.remove(name),
                Kind::Pattern => session.subscriptions.patterns.remove(name),
            };

            self.pubsub.remove(kind, name, id);
            replies.push(confirmation(
                word,
                Some(name),
                session.subscriptions.count(),
            ));
        }

        if replies.is_empty() {
            replies.push(confirmation(word, None, session.subscriptions.count()));
        }

        Reply::Many(replies)
    }

    /// Removes every subscription of a client.
    pub(super) fn unsubscribe_all(&mut self, id: ClientId) {
        self.unsubscribe(id, Kind::Channel, &[]);
        self.unsubscribe(id, Kind::Pattern, &[]);
        self.pubsub.mail.remove(&id);
    }

    /// `PUBSUB CHANNELS [pattern] | NUMSUB [channel...] | NUMPAT`
    fn inspect(&self, args: &[Bytes]) -> Reply {
        let sub = args.first().map(|a| a.to_ascii_uppercase());
        let rest = args.get(1..).unwrap_or_default();

        match (sub.as_deref(), rest) {
            (Some(b"CHANNELS"), pattern) if pattern.len() <= 1 => Reply::Array(
                self.pubsub
                    .channels
                    .keys()
                    .filter(|c| pattern.first().is_none_or(|p| matches(p, c)))
                    .map(|c| Reply::Bulk(c.clone()))
                    .collect(),
            ),
            (Some(b"NUMSUB"), channels) => Reply::Array(
                channels
                    .iter()
                    .flat_map(|c| {
                        let count = self.pubsub.channels.get(c).map_or(0, BTreeSet::len);
                        [Reply::Bulk(c.clone()), Reply::Int(count as i64)]
                    })
                    .collect(),
            ),
            (Some(b"NUMPAT"), []) => Reply::Int(self.pubsub.patterns.len() as i64),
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
