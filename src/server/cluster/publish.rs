//! Published messages on their way to the subscribers of the other members.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::sync::mpsc::{Receiver, sync_channel};

use crate::address::Address;
use crate::cluster::Member;
use crate::replication::{self, Credentials};
use crate::resp;
use crate::server::Store;

/// Messages waiting to be passed on to the others.
const MESSAGES: usize = 10_000;

/// Writes messages to the other members over connections it keeps.
fn pass_on(messages: Receiver<(Vec<Address>, Vec<u8>)>, credentials: Credentials) {
    let mut links: HashMap<Address, Box<dyn replication::Stream>> = HashMap::new();

    while let Ok(first) = messages.recv() {
        // All that have gathered go out together.
        let mut outgoing: HashMap<Address, (Vec<u8>, usize)> = HashMap::new();

        for (members, message) in std::iter::once(first).chain(messages.try_iter().take(1000)) {
            for member in members {
                let (bytes, count) = outgoing.entry(member).or_default();
                bytes.extend_from_slice(&message);
                *count += 1;
            }
        }

        for (member, (bytes, count)) in outgoing {
            let sent = (|| -> io::Result<()> {
                let link = match links.entry(member.clone()) {
                    std::collections::hash_map::Entry::Occupied(link) => link.into_mut(),
                    std::collections::hash_map::Entry::Vacant(free) => {
                        free.insert(replication::open(&member, &credentials)?)
                    }
                };
                link.write_all(&bytes)?;
                link.flush()?;
                // One line answers each.
                let (mut lines, mut chunk) = (0, [0; 4096]);

                while lines < count {
                    let n = link.read(&mut chunk)?;

                    if n == 0 {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }

                    lines += chunk[..n].iter().filter(|&&b| b == b'\n').count();
                }

                Ok(())
            })();

            // Messages are not kept for a member that cannot be reached.
            if sent.is_err() {
                links.remove(&member);
            }
        }
    }
}

impl Store {
    /// Passes a published message on to the other members, whose subscribers
    /// are to get it too.
    pub(in crate::server) fn spread_message(&mut self, channel: &[u8], message: &[u8]) {
        let Some(cluster) = &mut self.cluster else {
            return;
        };
        let others = cluster.view.others.values().filter_map(Member::address);
        let others: Vec<Address> = others.collect();

        if others.is_empty() {
            return;
        }

        let messages = cluster.messages.get_or_insert_with(|| {
            let (send, receive) = sync_channel(MESSAGES);
            let credentials = self.config.primary.clone();
            std::thread::spawn(move || pass_on(receive, credentials));
            send
        });
        let command = [b"CLUSTER".as_slice(), b"PUBLISH", channel, message];
        let mut out = Vec::new();
        resp::encode_command(&command.map(<[u8]>::to_vec), &mut out);
        // Dropped if the others are too far behind, rather than kept for ever.
        let _ = messages.try_send((others, out));
    }
}
