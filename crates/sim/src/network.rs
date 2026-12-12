//! The simulated network: a single priority queue of in-flight packets.
//!
//! Every packet gets a delivery tick drawn uniformly from `[min_delay, max_delay]`, so
//! messages between the same pair of endpoints can be reordered. Each send may also be
//! duplicated (the copy gets its own id and an independent delay) or lost. The queue is
//! ordered by `(deliver_at, id)`, and ids are handed out in send order, which makes delivery
//! order a pure function of the seed.
//!
//! A lost copy is reported as such by [`Network::send`] and never enters the queue (the
//! trace format records random drops at send time).
//!
//! Partitions are evaluated at **arrival** time: a packet sent before a split but arriving
//! after it is dropped, and one sent during a split but arriving after the heal gets
//! through. That is how a real switch failure behaves (packets are lost on the wire, not at
//! the sender's syscall) and it exercises more interleavings than deciding at send time.
//! Partitions only cut node-to-node links; clients can always reach every node.

use std::collections::BTreeMap;

use serde::Serialize;
use swarm_kv::{ClientRequest, ClientResponse};
use swarm_raft::{Message, NodeId};

use crate::rng::Rng;

pub type MsgId = u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Endpoint {
    Node(NodeId),
    Client(u64),
}

impl Endpoint {
    /// Trace name: `"n1"`, `"c2"`.
    pub fn name(self) -> String {
        match self {
            Endpoint::Node(id) => format!("n{id}"),
            Endpoint::Client(id) => format!("c{id}"),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Payload {
    Raft(Message),
    Request(ClientRequest),
    Response(ClientResponse),
}

#[derive(Clone, Debug)]
pub struct Packet {
    pub id: MsgId,
    pub from: Endpoint,
    pub to: Endpoint,
    pub payload: Payload,
}

/// A copy of a message put on the wire by [`Network::send`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sent {
    pub id: MsgId,
    pub deliver_at: u64,
    /// Lost on the wire: it will never be delivered.
    pub lost: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NetworkConfig {
    pub min_delay: u64,
    pub max_delay: u64,
    pub drop_rate: f64,
    pub dup_rate: f64,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        NetworkConfig {
            min_delay: 1,
            max_delay: 5,
            drop_rate: 0.02,
            dup_rate: 0.01,
        }
    }
}

pub struct Network {
    config: NetworkConfig,
    rng: Rng,
    next_id: MsgId,
    queue: BTreeMap<(u64, MsgId), Packet>,
    /// Node -> group number while a partition is active.
    groups: Option<BTreeMap<NodeId, usize>>,
}

impl Network {
    pub fn new(config: NetworkConfig, rng: Rng) -> Self {
        assert!(
            config.min_delay >= 1,
            "a zero delay would deliver within the sending tick"
        );
        assert!(config.min_delay <= config.max_delay);
        Network {
            config,
            rng,
            next_id: 0,
            queue: BTreeMap::new(),
            groups: None,
        }
    }

    /// Puts a message on the wire at tick `now`. Returns one entry per copy (two if it was
    /// duplicated), in id order.
    pub fn send(&mut self, now: u64, from: Endpoint, to: Endpoint, payload: Payload) -> Vec<Sent> {
        let mut sent = Vec::with_capacity(2);
        if self.rng.chance(self.config.dup_rate) {
            sent.push(self.enqueue(now, from, to, payload.clone()));
        }
        sent.push(self.enqueue(now, from, to, payload));
        sent
    }

    fn enqueue(&mut self, now: u64, from: Endpoint, to: Endpoint, payload: Payload) -> Sent {
        let id = self.next_id;
        self.next_id += 1;
        let deliver_at = now + self.rng.range(self.config.min_delay, self.config.max_delay);
        let lost = self.rng.chance(self.config.drop_rate);
        if !lost {
            self.queue.insert(
                (deliver_at, id),
                Packet {
                    id,
                    from,
                    to,
                    payload,
                },
            );
        }
        Sent { id, deliver_at, lost }
    }

    /// The next packet due at or before `now`, if any.
    pub fn pop_due(&mut self, now: u64) -> Option<Packet> {
        let entry = self.queue.first_entry()?;
        (entry.key().0 <= now).then(|| entry.remove())
    }

    /// Splits the nodes into `groups`; nodes in different groups cannot talk.
    pub fn partition(&mut self, groups: &[Vec<NodeId>]) {
        let map = groups
            .iter()
            .enumerate()
            .flat_map(|(g, nodes)| nodes.iter().map(move |&n| (n, g)))
            .collect();
        self.groups = Some(map);
    }

    pub fn heal(&mut self) {
        self.groups = None;
    }

    pub fn is_partitioned(&self) -> bool {
        self.groups.is_some()
    }

    /// Whether the current partition cuts the link between `a` and `b`.
    pub fn blocked(&self, a: Endpoint, b: Endpoint) -> bool {
        match (&self.groups, a, b) {
            (Some(groups), Endpoint::Node(a), Endpoint::Node(b)) => groups.get(&a) != groups.get(&b),
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use swarm_kv::Op;

    fn request(seq: u64) -> Payload {
        Payload::Request(ClientRequest {
            client_id: 1,
            seq,
            op: Op::Get { key: "x".into() },
        })
    }

    fn seq_of(packet: &Packet) -> u64 {
        match &packet.payload {
            Payload::Request(r) => r.seq,
            _ => unreachable!(),
        }
    }

    fn net(config: NetworkConfig, seed: u64) -> Network {
        Network::new(config, Rng::new(seed))
    }

    #[test]
    fn delivers_in_deliver_at_then_id_order_and_respects_delays() {
        let config = NetworkConfig {
            min_delay: 1,
            max_delay: 10,
            drop_rate: 0.0,
            dup_rate: 0.0,
        };
        let mut net = net(config, 1);
        let mut sent = Vec::new();
        for seq in 0..200 {
            let s = net.send(5, Endpoint::Client(1), Endpoint::Node(1), request(seq));
            assert_eq!(s.len(), 1);
            assert!((6..=15).contains(&s[0].deliver_at));
            sent.push((s[0].deliver_at, s[0].id, seq));
        }
        sent.sort();
        let mut delivered = Vec::new();
        for now in 0..=15 {
            while let Some(p) = net.pop_due(now) {
                assert!(sent.iter().any(|&(at, id, _)| id == p.id && at <= now));
                delivered.push(seq_of(&p));
            }
        }
        assert_eq!(delivered, sent.iter().map(|&(_, _, seq)| seq).collect::<Vec<_>>());
        assert!(net.pop_due(u64::MAX).is_none());
    }

    #[test]
    fn nothing_is_delivered_early() {
        let mut net = net(
            NetworkConfig {
                min_delay: 3,
                max_delay: 3,
                ..Default::default()
            },
            2,
        );
        net.send(10, Endpoint::Node(1), Endpoint::Node(2), request(0));
        assert!(net.pop_due(12).is_none());
        assert!(net.pop_due(13).is_some());
    }

    #[test]
    fn drop_and_dup_rates_are_honoured() {
        let config = NetworkConfig {
            min_delay: 1,
            max_delay: 1,
            drop_rate: 0.2,
            dup_rate: 0.1,
        };
        let mut net = net(config, 3);
        let sent: Vec<Sent> = (0..10_000)
            .flat_map(|seq| net.send(0, Endpoint::Node(1), Endpoint::Node(2), request(seq)))
            .collect();
        let copies = sent.len();
        assert!((10_800..11_200).contains(&copies), "copies = {copies}");
        let lost = sent.iter().filter(|s| s.lost).count();
        let mut queued = 0;
        while net.pop_due(1).is_some() {
            queued += 1;
        }
        assert_eq!(queued, copies - lost, "lost copies never arrive");
        let rate = lost as f64 / copies as f64;
        assert!((0.18..0.22).contains(&rate), "loss rate = {rate}");
    }

    #[test]
    fn duplicates_get_distinct_ids() {
        let config = NetworkConfig {
            dup_rate: 1.0,
            ..Default::default()
        };
        let mut net = net(config, 4);
        let sent = net.send(0, Endpoint::Node(1), Endpoint::Node(2), request(0));
        assert_eq!(sent.len(), 2);
        assert_ne!(sent[0].id, sent[1].id);
    }

    #[test]
    fn same_seed_same_schedule() {
        let run = |seed| {
            let mut net = net(
                NetworkConfig {
                    drop_rate: 0.3,
                    dup_rate: 0.3,
                    ..Default::default()
                },
                seed,
            );
            (0..100)
                .flat_map(|seq| net.send(seq, Endpoint::Node(1), Endpoint::Node(2), request(seq)))
                .map(|s| (s.id, s.deliver_at, s.lost))
                .collect::<Vec<_>>()
        };
        assert_eq!(run(9), run(9));
        assert_ne!(run(9), run(10));
    }

    #[test]
    fn partitions_cut_only_node_links_across_groups() {
        let mut net = net(NetworkConfig::default(), 5);
        let (n1, n2, n3) = (Endpoint::Node(1), Endpoint::Node(2), Endpoint::Node(3));
        assert!(!net.blocked(n1, n3));
        net.partition(&[vec![1, 2], vec![3]]);
        assert!(net.is_partitioned());
        assert!(!net.blocked(n1, n2));
        assert!(net.blocked(n1, n3));
        assert!(net.blocked(n3, n2));
        assert!(!net.blocked(Endpoint::Client(1), n3));
        assert!(!net.blocked(n3, Endpoint::Client(1)));
        net.heal();
        assert!(!net.blocked(n1, n3));
    }
}
