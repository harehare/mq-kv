//! What `CLUSTER` and `INFO` tell of the cluster, as Valkey writes it.

use std::collections::BTreeMap;

use super::{Cluster, bulk, int};
use crate::cluster::{Member, Move, ShardId};
use crate::resp::Reply;

pub(super) fn cluster_info(cluster: &Cluster) -> String {
    let view = &cluster.view;
    let health = &cluster.health;
    let slots_of = |failed: bool| {
        view.voters()
            .filter(|id| health.failed.contains(id) == failed)
            .map(|id| view.served(id).len())
            .sum::<usize>()
    };
    let suspected = view
        .voters()
        .filter(|id| !health.failed.contains(id) && health.suspects(*id, cluster.timeout))
        .map(|id| view.served(id).len())
        .sum::<usize>();
    let epoch = |m: &Member| {
        let primary = m.primary.and_then(|id| view.member(id));
        primary.unwrap_or(m).epoch
    };
    let fields = [
        ("cluster_slots_assigned", view.assigned() as u64),
        ("cluster_slots_ok", slots_of(false) as u64),
        ("cluster_slots_pfail", suspected as u64),
        ("cluster_slots_fail", slots_of(true) as u64),
        ("cluster_known_nodes", view.members().count() as u64),
        ("cluster_size", view.size() as u64),
        ("cluster_current_epoch", view.current_epoch.get()),
        ("cluster_my_epoch", epoch(&view.me).get()),
    ];
    let state = if health.down { "fail" } else { "ok" };
    let mut info = format!("cluster_state:{state}\r\n");

    for (name, value) in fields {
        info += &format!("{name}:{value}\r\n");
    }

    info
}

/// One member as Valkey writes it. Nothing listens at a port of its own for the
/// others, so the one after `@` is that of the clients.
pub(super) fn node_line(cluster: &Cluster, m: &Member) -> String {
    let view = &cluster.view;
    let primary = m.primary.and_then(|id| view.member(id));
    let mut flags = Vec::new();

    if m.id == view.me.id {
        flags.push("myself");
    }

    flags.push(if m.primary.is_some() {
        "slave"
    } else {
        "master"
    });

    if cluster.health.failed.contains(&m.id) {
        flags.push("fail");
    } else if cluster.health.suspects(m.id, cluster.timeout) {
        flags.push("fail?");
    }

    let link = if cluster.connected(m.id) {
        "connected"
    } else {
        "disconnected"
    };
    let mut line = format!(
        "{} {}:{}@{} {} {} 0 0 {} {link}",
        m.id,
        m.ip,
        m.port,
        m.port,
        flags.join(","),
        m.primary.map_or_else(|| "-".into(), |id| id.to_string()),
        primary.unwrap_or(m).epoch
    );
    let served = view.served(m.id);

    if !served.is_empty() {
        line = line + " " + &served.text(" ");
    }

    if m.id == view.me.id && m.primary.is_none() {
        for (slot, way) in &view.moving {
            let slot = slot.get();
            line += &match way {
                Move::To(id) => format!(" [{slot}->-{id}]"),
                Move::From(id) => format!(" [{slot}-<-{id}]"),
            };
        }
    }

    line + "\n"
}

pub(super) fn nodes(cluster: &Cluster) -> String {
    let members = cluster.view.members();
    members.map(|m| node_line(cluster, m)).collect()
}

pub(super) fn slots(cluster: &Cluster) -> Reply {
    let view = &cluster.view;
    let node = |m: &Member| {
        Reply::Array(vec![
            bulk(&m.ip),
            int(m.port),
            bulk(m.id.to_string()),
            Reply::Map(Vec::new()),
        ])
    };
    let mut ranges: Vec<(u16, u16, &Member)> = view
        .members()
        .flat_map(|m| {
            let served = view.served(m.id).ranges().into_iter();
            served.map(move |(a, b)| (a, b, m))
        })
        .collect();
    ranges.sort_by_key(|&(first, ..)| first);
    let entry = |(first, last, primary): (u16, u16, &Member)| {
        let replicas = view
            .replicas(primary.id)
            .filter(|m| !cluster.health.failed.contains(&m.id));
        let mut entry = vec![int(first), int(last), node(primary)];
        entry.extend(replicas.map(node));
        Reply::Array(entry)
    };
    Reply::Array(ranges.into_iter().map(entry).collect())
}

pub(super) fn shards(cluster: &Cluster, offset: u64) -> Reply {
    let view = &cluster.view;
    let node = |m: &Member| {
        let theirs = cluster
            .health
            .offsets
            .get(&m.id)
            .copied()
            .unwrap_or_default();
        let health = if cluster.health.failed.contains(&m.id) {
            "fail"
        } else {
            "online"
        };
        Reply::Map(vec![
            bulk("id"),
            bulk(m.id.to_string()),
            bulk("port"),
            int(m.port),
            bulk("ip"),
            bulk(&m.ip),
            bulk("endpoint"),
            bulk(&m.ip),
            bulk("role"),
            bulk(if m.primary.is_some() {
                "replica"
            } else {
                "master"
            }),
            bulk("replication-offset"),
            int(if m.id == view.me.id {
                offset
            } else {
                theirs.get()
            }),
            bulk("health"),
            bulk(health),
        ])
    };
    let mut shards: BTreeMap<ShardId, Vec<&Member>> = BTreeMap::new();

    for member in view.members() {
        shards.entry(member.shard).or_default().push(member);
    }

    let shard = |(id, members): (ShardId, Vec<&Member>)| {
        let ranges = members.iter().flat_map(|m| view.served(m.id).ranges());
        let ranges = ranges.flat_map(|(a, b)| [int(a), int(b)]).collect();
        Reply::Map(vec![
            bulk("slots"),
            Reply::Array(ranges),
            bulk("nodes"),
            Reply::Array(members.into_iter().map(node).collect()),
            bulk("id"),
            bulk(id.to_string()),
        ])
    };
    Reply::Array(shards.into_iter().map(shard).collect())
}
