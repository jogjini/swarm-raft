//! In-memory cluster harness: `Raft` nodes wired through a lossy, reordering network,
//! with crashes, partitions, and safety checks run on every output.

// Each test binary uses a different subset of the harness.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use swarm_raft::{
    Config, Entry, Envelope, LogIndex, NodeId, NotLeader, PersistentState, Raft, RaftEvent, Role, Term,
};

/// splitmix64, for fault injection.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

/// Network faults. Delays are in ticks; delay 0 delivers within the same tick.
#[derive(Clone, Copy, Default)]
pub struct Net {
    pub drop_pct: u64,
    pub dup_pct: u64,
    pub max_delay: u64,
}

pub struct Node {
    /// `None` while crashed.
    pub raft: Option<Raft>,
    config: Config,
    seed: u64,
    saved: PersistentState,
    /// Entries emitted through `Ready.committed` during the current lifetime.
    pub applied: Vec<Entry>,
}

pub struct Cluster {
    pub nodes: BTreeMap<NodeId, Node>,
    pub net: Net,
    /// Messages matching this are silently dropped.
    pub drop_if: fn(&Envelope) -> bool,
    /// Directed links that drop everything.
    blocked: BTreeSet<(NodeId, NodeId)>,
    in_flight: Vec<(u64, Envelope)>,
    now: u64,
    rng: Rng,
    leaders: BTreeMap<Term, NodeId>,
    /// The committed log as observed across all nodes; every node must agree with it.
    committed: Vec<Entry>,
}

impl Cluster {
    pub fn new(n: u64, seed: u64) -> Self {
        Self::with_states(vec![PersistentState::default(); n as usize], seed, |_| {})
    }

    /// Nodes `1..=states.len()` restored from `states`, with `tweak` applied to each config.
    pub fn with_states(states: Vec<PersistentState>, seed: u64, tweak: impl Fn(&mut Config)) -> Self {
        let ids: Vec<NodeId> = (1..=states.len() as NodeId).collect();
        let nodes = ids
            .iter()
            .zip(states)
            .map(|(&id, saved)| {
                let mut config = Config::new(id, ids.clone());
                tweak(&mut config);
                let raft = Raft::restore(config.clone(), saved.clone(), seed);
                (
                    id,
                    Node {
                        raft: Some(raft),
                        config,
                        seed,
                        saved,
                        applied: Vec::new(),
                    },
                )
            })
            .collect();
        Cluster {
            nodes,
            net: Net::default(),
            drop_if: |_| false,
            blocked: BTreeSet::new(),
            in_flight: Vec::new(),
            now: 0,
            rng: Rng::new(seed),
            leaders: BTreeMap::new(),
            committed: Vec::new(),
        }
    }

    pub fn raft(&self, id: NodeId) -> &Raft {
        self.nodes[&id]
            .raft
            .as_ref()
            .unwrap_or_else(|| panic!("node {id} is down"))
    }

    pub fn live(&self) -> impl Iterator<Item = &Raft> {
        self.nodes.values().filter_map(|n| n.raft.as_ref())
    }

    pub fn ids(&self) -> Vec<NodeId> {
        self.nodes.keys().copied().collect()
    }

    pub fn committed(&self) -> &[Entry] {
        &self.committed
    }

    /// One unit of time: tick every live node, then deliver every message that is due.
    pub fn tick(&mut self) {
        self.now += 1;
        for id in self.ids() {
            if let Some(raft) = self.nodes.get_mut(&id).unwrap().raft.as_mut() {
                raft.tick();
                self.drain(id);
            }
        }
        while let Some(pos) = self.in_flight.iter().position(|(at, _)| *at <= self.now) {
            let (_, env) = self.in_flight.remove(pos);
            let to = env.to;
            if let Some(raft) = self.nodes.get_mut(&to).and_then(|n| n.raft.as_mut()) {
                raft.step(env);
                self.drain(to);
            }
        }
    }

    pub fn run(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.tick();
        }
    }

    pub fn run_until(&mut self, max_ticks: u64, done: impl Fn(&Cluster) -> bool) -> bool {
        for _ in 0..max_ticks {
            if done(self) {
                return true;
            }
            self.tick();
        }
        done(self)
    }

    /// The leader every live node agrees on, if there is one.
    pub fn stable_leader(&self) -> Option<NodeId> {
        let first = self.live().next()?;
        let (leader, term) = (first.leader()?, first.term());
        let agreed = self
            .live()
            .all(|r| r.leader() == Some(leader) && r.term() == term);
        let leaders = self.live().filter(|r| r.role() == Role::Leader).count();
        (agreed && leaders == 1).then_some(leader)
    }

    pub fn elect(&mut self) -> NodeId {
        assert!(
            self.run_until(1000, |c| c.stable_leader().is_some()),
            "no leader elected"
        );
        self.stable_leader().unwrap()
    }

    pub fn propose(&mut self, id: NodeId, data: &[u8]) -> Result<LogIndex, NotLeader> {
        let result = self
            .nodes
            .get_mut(&id)
            .unwrap()
            .raft
            .as_mut()
            .unwrap()
            .propose(data.to_vec());
        self.drain(id);
        result
    }

    /// Runs until every live node has committed `index`.
    pub fn commit_everywhere(&mut self, index: LogIndex) {
        let done = self.run_until(1000, |c| c.live().all(|r| r.commit_index() >= index));
        assert!(done, "index {index} not committed on every live node");
    }

    pub fn crash(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).unwrap();
        node.saved = node.raft.take().expect("node already down").persistent_state();
    }

    pub fn restart(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).unwrap();
        assert!(node.raft.is_none(), "node {id} is up");
        node.raft = Some(Raft::restore(node.config.clone(), node.saved.clone(), node.seed));
        node.applied.clear();
    }

    pub fn is_down(&self, id: NodeId) -> bool {
        self.nodes[&id].raft.is_none()
    }

    /// Cuts every link between `side` and the rest of the cluster.
    pub fn partition(&mut self, side: &[NodeId]) {
        for a in self.ids() {
            for b in self.ids() {
                if side.contains(&a) != side.contains(&b) {
                    self.blocked.insert((a, b));
                }
            }
        }
    }

    pub fn heal(&mut self) {
        self.blocked.clear();
    }

    /// Log Matching (§5.3): if two logs agree on the term at some index, they are identical
    /// up to it.
    pub fn check_log_matching(&self) {
        let logs: Vec<&[Entry]> = self.nodes.values().map(|n| n.log()).collect();
        for (i, a) in logs.iter().enumerate() {
            for b in &logs[i + 1..] {
                let common = a.len().min(b.len());
                if let Some(last) = (0..common).rev().find(|&k| a[k].term == b[k].term) {
                    assert_eq!(
                        a[..=last],
                        b[..=last],
                        "logs agree on term at {} but differ before",
                        last + 1
                    );
                }
            }
        }
    }

    fn drain(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).unwrap();
        let ready = node.raft.as_mut().unwrap().take_ready();

        for event in ready.events {
            if let RaftEvent::BecameLeader { term } = event {
                let leader = *self.leaders.entry(term).or_insert(id);
                assert_eq!(leader, id, "Election Safety: two leaders in term {term}");
            }
        }
        for entry in ready.committed {
            assert_eq!(
                entry.index,
                node.applied.len() as LogIndex + 1,
                "node {id} committed out of order"
            );
            match self.committed.get(entry.index as usize - 1) {
                Some(known) => assert_eq!(
                    known, &entry,
                    "State Machine Safety: node {id} committed a different entry"
                ),
                None => self.committed.push(entry.clone()),
            }
            node.applied.push(entry);
        }
        for env in ready.messages {
            if self.blocked.contains(&(env.from, env.to))
                || (self.drop_if)(&env)
                || self.rng.below(100) < self.net.drop_pct
            {
                continue;
            }
            let copies = if self.rng.below(100) < self.net.dup_pct {
                2
            } else {
                1
            };
            for _ in 0..copies {
                let at = self.now + self.rng.below(self.net.max_delay + 1);
                self.in_flight.push((at, env.clone()));
            }
        }
    }
}

impl Node {
    /// The current log, or the persisted one while crashed.
    pub fn log(&self) -> &[Entry] {
        self.raft.as_ref().map_or(&self.saved.log, |r| r.log())
    }
}
