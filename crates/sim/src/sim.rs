//! The simulation loop: real `KvServer`s (and thus real `Raft` nodes) wired to a simulated
//! network, clients and nemesis, all driven by one seeded clock.
//!
//! ## One tick
//!
//! Every tick runs the same fixed sequence:
//!
//! 1. **deliver** every packet due at this tick, in `(deliver_at, id)` order, or drop it
//!    if its destination is crashed or the current partition cuts its link (random losses
//!    never enter the queue, see [`crate::network`]);
//! 2. **tick** every live node;
//! 3. **nemesis** applies this tick's faults (crash, restart, partition, heal);
//! 4. **clients** act: start operations, resend after timeouts, give up;
//! 5. **drain** each live node in id order: take its `Ready`, record its role / log /
//!    commit changes in the trace, check the safety invariants against them, then route its
//!    messages and client responses into the network.
//!
//! Outputs of a tick are delivered at the earliest one tick later, so nothing happens
//! "instantaneously" and the order within a tick never depends on message content.
//!
//! A run keeps going after an invariant breaks: internal corruption (two leaders, a
//! rewritten committed entry) often only becomes visible to clients later, and the
//! linearizability check over the full history is what shows that it did.

use std::time::Duration;

use swarm_checker::{check, CheckOptions, CheckResult, KvModel, KvOperation, Operation};
use swarm_kv::KvServer;
use swarm_raft::{
    Bugs, Config, Entry, Envelope, LogIndex, Message, NodeId, PersistentState, Raft, RaftEvent, Role,
};

use crate::client::{Action, Client};
use crate::invariants::{Invariants, Violation};
use crate::nemesis::{Fault, FaultConfig, Nemesis, View};
use crate::network::{Endpoint, Network, NetworkConfig, Packet, Payload};
use crate::rng::{mix, Rng};
use crate::trace::{
    label, message_json, DropReason, Event, EventKind, HistoryOp, LogEntry, Trace, TraceConfig, TraceFaults,
    TraceResult, VERSION,
};

/// Time budget for the final linearizability check. The only wall-clock input of a run: it
/// can turn a verdict into `Unknown` on an overloaded machine, never change it otherwise.
const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

// Independent random streams derived from the run seed.
const NETWORK_STREAM: u64 = 1;
const NEMESIS_STREAM: u64 = 2;
const CLIENT_STREAM: u64 = 3;
const NODE_STREAM: u64 = 4;

/// Raft timing used by every node. All durations are in ticks.
#[derive(Clone, Debug, PartialEq)]
pub struct RaftTiming {
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub heartbeat_interval: u64,
    pub max_batch: usize,
}

impl Default for RaftTiming {
    fn default() -> Self {
        RaftTiming {
            election_timeout_min: 10,
            election_timeout_max: 20,
            heartbeat_interval: 3,
            max_batch: 1,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: u64,
    pub clients: u64,
    pub ticks: u64,
    /// Number of distinct keys. Few keys mean heavy contention.
    pub keys: u64,
    pub network: NetworkConfig,
    pub faults: FaultConfig,
    pub bugs: Bugs,
    pub raft: RaftTiming,
    /// Record a full [`Trace`]. Off by default: bulk runs only need the verdict.
    pub trace: bool,
}

impl Default for SimConfig {
    fn default() -> Self {
        SimConfig {
            seed: 0,
            nodes: 5,
            clients: 3,
            ticks: 3000,
            keys: 3,
            network: NetworkConfig::default(),
            faults: FaultConfig::default(),
            bugs: Bugs::default(),
            raft: RaftTiming::default(),
            trace: false,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Candidacies started.
    pub elections: u64,
    /// Times a node became leader.
    pub leader_changes: u64,
    pub ops_ok: u64,
    pub ops_indeterminate: u64,
    pub messages_sent: u64,
    pub messages_dropped: u64,
    pub crashes: u64,
    pub partitions: u64,
}

impl Stats {
    pub fn add(&mut self, other: &Stats) {
        self.elections += other.elections;
        self.leader_changes += other.leader_changes;
        self.ops_ok += other.ops_ok;
        self.ops_indeterminate += other.ops_indeterminate;
        self.messages_sent += other.messages_sent;
        self.messages_dropped += other.messages_dropped;
        self.crashes += other.crashes;
        self.partitions += other.partitions;
    }
}

#[derive(Clone, Debug)]
pub struct SimReport {
    pub seed: u64,
    pub violations: Vec<Violation>,
    pub linearizability: CheckResult,
    pub stats: Stats,
    pub trace: Option<Trace>,
}

impl SimReport {
    /// A safety invariant broke or the history is provably not linearizable. A check that
    /// ran out of time (`Unknown`) is not counted as a failure.
    pub fn failed(&self) -> bool {
        !self.violations.is_empty() || matches!(self.linearizability, CheckResult::NotLinearizable { .. })
    }
}

enum NodeState {
    Up(Box<KvServer>),
    /// Crashed; only what Raft persists survives.
    Down(PersistentState),
}

struct Slot {
    state: NodeState,
    /// Restarts so far; part of the node's seed so each incarnation draws fresh timeouts.
    incarnation: u64,
    /// Highest index whose commit by this incarnation has been checked.
    checked_commit: LogIndex,
    /// The log and commit index as last written to the trace.
    traced_log: Vec<Entry>,
    traced_commit: LogIndex,
}

impl Slot {
    fn server(&mut self) -> Option<&mut KvServer> {
        match &mut self.state {
            NodeState::Up(server) => Some(server),
            NodeState::Down(_) => None,
        }
    }
}

pub struct Simulation {
    config: SimConfig,
    now: u64,
    /// `slots[i]` is node `i + 1`.
    slots: Vec<Slot>,
    network: Network,
    nemesis: Nemesis,
    /// `clients[i]` is client `i + 1`.
    clients: Vec<Client>,
    client_rng: Rng,
    /// History index of each client's outstanding operation.
    open_ops: Vec<Option<usize>>,
    history: Vec<KvOperation>,
    invariants: Invariants,
    /// Violations already written to the trace.
    traced_violations: usize,
    stats: Stats,
    /// `Some` when tracing.
    events: Option<Vec<Event>>,
}

impl Simulation {
    pub fn new(config: SimConfig) -> Self {
        assert!(config.nodes >= 1 && config.clients >= 1 && config.keys >= 1 && config.ticks >= 1);
        let seed = config.seed;
        let mut sim = Simulation {
            now: 0,
            slots: Vec::new(),
            network: Network::new(config.network.clone(), Rng::new(mix(seed, NETWORK_STREAM))),
            nemesis: Nemesis::new(
                config.faults.clone(),
                config.nodes,
                config.ticks,
                Rng::new(mix(seed, NEMESIS_STREAM)),
            ),
            clients: (1..=config.clients)
                .map(|id| Client::new(id, config.nodes, config.keys))
                .collect(),
            client_rng: Rng::new(mix(seed, CLIENT_STREAM)),
            open_ops: vec![None; config.clients as usize],
            history: Vec::new(),
            invariants: Invariants::default(),
            traced_violations: 0,
            stats: Stats::default(),
            events: config.trace.then(Vec::new),
            config,
        };
        sim.slots = (1..=sim.config.nodes)
            .map(|id| Slot {
                state: NodeState::Up(Box::new(KvServer::new(Raft::new(
                    sim.raft_config(id),
                    sim.node_seed(id, 0),
                )))),
                incarnation: 0,
                checked_commit: 0,
                traced_log: Vec::new(),
                traced_commit: 0,
            })
            .collect();
        sim
    }

    fn raft_config(&self, id: NodeId) -> Config {
        let timing = &self.config.raft;
        Config {
            id,
            peers: (1..=self.config.nodes).collect(),
            election_timeout_min: timing.election_timeout_min,
            election_timeout_max: timing.election_timeout_max,
            heartbeat_interval: timing.heartbeat_interval,
            max_batch: timing.max_batch,
            bugs: self.config.bugs,
        }
    }

    fn node_seed(&self, id: NodeId, incarnation: u64) -> u64 {
        mix(mix(self.config.seed, NODE_STREAM), id << 32 | incarnation)
    }

    pub fn run(mut self) -> SimReport {
        for now in 0..self.config.ticks {
            self.now = now;
            self.step();
            self.trace_violations();
        }
        // Convergence is only meaningful if the replicas never diverged.
        let diverged = !self.invariants.violations().is_empty();
        self.finish(!diverged)
    }

    fn step(&mut self) {
        while let Some(packet) = self.network.pop_due(self.now) {
            self.deliver(packet);
        }

        for slot in &mut self.slots {
            if let Some(server) = slot.server() {
                server.tick();
            }
        }

        let view = self.view();
        for fault in self.nemesis.step(self.now, &view) {
            self.apply(fault);
        }

        let may_invoke = self.now < self.config.ticks - self.config.ticks / 20;
        for i in 0..self.clients.len() {
            if let Some(action) = self.clients[i].poll(self.now, &mut self.client_rng, may_invoke) {
                self.client_action(i, action);
            }
        }

        for i in 0..self.slots.len() {
            self.drain(i);
        }
    }

    fn view(&mut self) -> View {
        let mut view = View::default();
        let mut leader_term = None;
        for slot in &mut self.slots {
            let Some(server) = slot.server() else { continue };
            let raft = server.raft();
            view.up.push(raft.id());
            match raft.role() {
                Role::Leader if leader_term.is_none_or(|t| raft.term() > t) => {
                    view.leader = Some(raft.id());
                    leader_term = Some(raft.term());
                }
                Role::Candidate => view.candidates.push(raft.id()),
                _ => {}
            }
        }
        view
    }

    fn deliver(&mut self, packet: Packet) {
        let Packet {
            id,
            from,
            to,
            payload,
        } = packet;
        let reason = if matches!(to, Endpoint::Node(n) if self.slots[n as usize - 1].server().is_none()) {
            Some(DropReason::Crashed)
        } else if self.network.blocked(from, to) {
            Some(DropReason::Partition)
        } else {
            None
        };
        if let Some(reason) = reason {
            self.stats.messages_dropped += 1;
            self.record(|| EventKind::Drop { id, reason });
            return;
        }
        self.record(|| EventKind::Deliver { id });

        match (from, to, payload) {
            (Endpoint::Node(from), Endpoint::Node(node), Payload::Raft(msg)) => {
                // Only an AppendEntries can rewrite a log, and only past its prev_log_index.
                let rewrite_from = match &msg {
                    Message::AppendEntries { prev_log_index, .. } => Some(prev_log_index + 1),
                    _ => None,
                };
                let slot = &mut self.slots[node as usize - 1];
                let checked = slot.checked_commit;
                let server = slot.server().expect("checked above");
                server.step(Envelope { from, to: node, msg });
                if let Some(lo) = rewrite_from.filter(|&lo| lo <= checked) {
                    let log = server.raft().log();
                    self.invariants
                        .check_committed_unchanged(self.now, node, log, lo, checked);
                }
            }
            (Endpoint::Client(_), Endpoint::Node(node), Payload::Request(req)) => {
                self.slots[node as usize - 1]
                    .server()
                    .expect("checked above")
                    .handle_client(req);
            }
            (Endpoint::Node(from), Endpoint::Client(client), Payload::Response(resp)) => {
                let i = client as usize - 1;
                if let Some(action) = self.clients[i].on_response(self.now, &mut self.client_rng, from, resp)
                {
                    self.client_action(i, action);
                }
            }
            (from, to, payload) => unreachable!("misrouted packet {from:?} -> {to:?}: {payload:?}"),
        }
    }

    fn apply(&mut self, fault: Fault) {
        match fault {
            Fault::Crash(node) => {
                // Whatever the node did this tick (votes, appends) is durable, so record and
                // check it; the messages it had not sent yet die with it.
                let i = node as usize - 1;
                let server = self.slots[i].server().expect("nemesis crashes live nodes");
                let ready = server.take_ready();
                let state = server.raft().persistent_state();
                self.observe(i, &ready.events);
                self.slots[i].state = NodeState::Down(state);
                self.stats.crashes += 1;
                self.record(|| EventKind::Crash {
                    node: Endpoint::Node(node).name(),
                });
            }
            Fault::Restart(node) => {
                let i = node as usize - 1;
                self.slots[i].incarnation += 1;
                let seed = self.node_seed(node, self.slots[i].incarnation);
                let config = self.raft_config(node);
                let slot = &mut self.slots[i];
                let NodeState::Down(state) =
                    std::mem::replace(&mut slot.state, NodeState::Down(Default::default()))
                else {
                    panic!("nemesis restarts crashed nodes");
                };
                slot.state = NodeState::Up(Box::new(KvServer::new(Raft::restore(config, state, seed))));
                // The trace consumer resets the commit index on restart, as Raft does.
                slot.checked_commit = 0;
                slot.traced_commit = 0;
                self.record(|| EventKind::Restart {
                    node: Endpoint::Node(node).name(),
                });
            }
            Fault::Partition(groups) => {
                self.network.partition(&groups);
                self.stats.partitions += 1;
                self.record(|| EventKind::Partition {
                    groups: groups
                        .iter()
                        .map(|g| g.iter().map(|&n| Endpoint::Node(n).name()).collect())
                        .collect(),
                });
            }
            Fault::Heal => {
                self.network.heal();
                self.record(|| EventKind::Heal);
            }
        }
    }

    fn client_action(&mut self, i: usize, action: Action) {
        let client = Endpoint::Client(i as u64 + 1);
        match action {
            Action::Invoke { to, request } => {
                let op = self.history.len();
                self.history.push(Operation {
                    id: op as u64,
                    client: i as u64 + 1,
                    input: request.op.clone(),
                    output: None,
                    call: self.now,
                    ret: None,
                });
                self.open_ops[i] = Some(op);
                self.record(|| EventKind::Invoke {
                    op: op as u64,
                    client: client.name(),
                    request: request.op.clone(),
                });
                self.send(client, Endpoint::Node(to), Payload::Request(request));
            }
            Action::Resend { to, request } => {
                self.send(client, Endpoint::Node(to), Payload::Request(request))
            }
            Action::Complete { result } => {
                let op = self.open_ops[i].take().expect("client completes its open op");
                self.history[op].ret = Some(self.now);
                self.history[op].output = Some(result.clone());
                self.stats.ops_ok += 1;
                self.record(|| EventKind::Complete {
                    op: op as u64,
                    result,
                });
            }
            Action::GiveUp => {
                let op = self.open_ops[i].take().expect("client gives up its open op");
                self.stats.ops_indeterminate += 1;
                self.record(|| EventKind::Timeout { op: op as u64 });
            }
        }
    }

    fn drain(&mut self, i: usize) {
        let Some(server) = self.slots[i].server() else {
            return;
        };
        let ready = server.take_ready();
        self.observe(i, &ready.events);
        let node = Endpoint::Node(i as u64 + 1);
        for Envelope { to, msg, .. } in ready.messages {
            self.send(node, Endpoint::Node(to), Payload::Raft(msg));
        }
        for resp in ready.responses {
            self.send(node, Endpoint::Client(resp.client_id), Payload::Response(resp));
        }
    }

    /// Records live node `i`'s role changes (`events`, from its latest `Ready`), log and
    /// commit changes, and checks them against the invariants.
    fn observe(&mut self, i: usize, events: &[RaftEvent]) {
        let id = i as u64 + 1;
        let name = Endpoint::Node(id).name();

        for event in events {
            let (role, term, leader) = match *event {
                RaftEvent::BecameFollower { term, leader } => (Role::Follower, term, leader),
                RaftEvent::BecameCandidate { term } => {
                    self.stats.elections += 1;
                    (Role::Candidate, term, None)
                }
                RaftEvent::BecameLeader { term } => {
                    self.stats.leader_changes += 1;
                    self.invariants.on_leader(self.now, id, term);
                    (Role::Leader, term, Some(id))
                }
            };
            let leader = leader.map(|l| Endpoint::Node(l).name());
            self.record(|| EventKind::Role {
                node: name.clone(),
                role,
                term,
                leader,
            });
        }

        let slot = &mut self.slots[i];
        let NodeState::Up(server) = &slot.state else {
            unreachable!("observed nodes are up")
        };
        let raft = server.raft();
        let log = raft.log();
        let commit = raft.commit_index();
        for index in slot.checked_commit + 1..=commit {
            self.invariants
                .on_commit(self.now, id, index, &log[(index - 1) as usize]);
        }
        slot.checked_commit = slot.checked_commit.max(commit);

        let Some(events) = &mut self.events else { return };
        let common = slot
            .traced_log
            .iter()
            .zip(log)
            .take_while(|(a, b)| a == b)
            .count();
        if common < slot.traced_log.len() || common < log.len() {
            let entries = log[common..]
                .iter()
                .map(|e| LogEntry {
                    index: e.index,
                    term: e.term,
                    label: label(&e.data),
                })
                .collect();
            let kind = EventKind::Log {
                node: name.clone(),
                truncate_after: common as LogIndex,
                entries,
            };
            events.push(Event { t: self.now, kind });
            slot.traced_log.truncate(common);
            slot.traced_log.extend_from_slice(&log[common..]);
        }
        if commit > slot.traced_commit {
            slot.traced_commit = commit;
            events.push(Event {
                t: self.now,
                kind: EventKind::Commit {
                    node: name,
                    commit_index: commit,
                },
            });
        }
    }

    fn send(&mut self, from: Endpoint, to: Endpoint, payload: Payload) {
        let msg = self.events.is_some().then(|| message_json(&payload));
        let sent = self.network.send(self.now, from, to, payload);
        self.stats.messages_sent += sent.len() as u64;
        for copy in sent {
            self.stats.messages_dropped += u64::from(copy.lost);
            let Some(events) = &mut self.events else { continue };
            let msg = msg.clone().expect("built when tracing");
            let kind = EventKind::Send {
                id: copy.id,
                from: from.name(),
                to: to.name(),
                deliver_at: copy.deliver_at,
                msg,
            };
            events.push(Event { t: self.now, kind });
            if copy.lost {
                events.push(Event {
                    t: self.now,
                    kind: EventKind::Drop {
                        id: copy.id,
                        reason: DropReason::Random,
                    },
                });
            }
        }
    }

    /// Appends an event at the current tick if tracing. `kind` is only built when needed.
    fn record(&mut self, kind: impl FnOnce() -> EventKind) {
        if let Some(events) = &mut self.events {
            events.push(Event {
                t: self.now,
                kind: kind(),
            });
        }
    }

    fn trace_violations(&mut self) {
        let Some(events) = &mut self.events else { return };
        for v in &self.invariants.violations()[self.traced_violations..] {
            events.push(Event {
                t: v.t,
                kind: EventKind::Violation {
                    invariant: v.invariant,
                    detail: v.detail.clone(),
                },
            });
        }
        self.traced_violations = self.invariants.violations().len();
    }

    /// Closes the run: open operations become indeterminate, replicas are compared (if the
    /// run reached its end, i.e. went through quiescence) and the history is checked.
    fn finish(mut self, completed: bool) -> SimReport {
        for i in 0..self.open_ops.len() {
            if let Some(op) = self.open_ops[i].take() {
                self.stats.ops_indeterminate += 1;
                self.record(|| EventKind::Timeout { op: op as u64 });
            }
        }

        if completed {
            let replicas: Vec<_> = self
                .slots
                .iter()
                .filter_map(|slot| match &slot.state {
                    NodeState::Up(server) => Some((
                        server.raft().id(),
                        server.raft().commit_index(),
                        server.store().data(),
                    )),
                    NodeState::Down(_) => None,
                })
                .collect();
            self.invariants.check_convergence(self.now, &replicas);
            self.trace_violations();
        }

        let linearizability = check(
            &KvModel,
            &self.history,
            &CheckOptions {
                timeout: Some(CHECK_TIMEOUT),
            },
        );
        let violations = self.invariants.into_violations();
        let trace = self.events.map(|events| Trace {
            version: VERSION,
            seed: self.config.seed,
            config: TraceConfig {
                nodes: (1..=self.config.nodes)
                    .map(|n| Endpoint::Node(n).name())
                    .collect(),
                clients: (1..=self.config.clients)
                    .map(|c| Endpoint::Client(c).name())
                    .collect(),
                ticks: self.config.ticks,
                bugs: self.config.bugs,
                network: self.config.network.clone(),
                faults: TraceFaults {
                    crashes: self.config.faults.crashes,
                    partitions: self.config.faults.partitions,
                },
            },
            events,
            history: self
                .history
                .iter()
                .map(|op| HistoryOp {
                    id: op.id,
                    client: Endpoint::Client(op.client).name(),
                    op: op.input.clone(),
                    call: op.call,
                    ret: op.ret,
                    result: op.output.clone(),
                })
                .collect(),
            result: TraceResult {
                invariant_violations: violations.clone(),
                linearizability: linearizability.clone(),
            },
        });
        SimReport {
            seed: self.config.seed,
            violations,
            linearizability,
            stats: self.stats,
            trace,
        }
    }
}
