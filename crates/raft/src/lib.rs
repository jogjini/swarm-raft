//! Sans-IO Raft consensus core.
//!
//! The [`Raft`] type is a pure, deterministic state machine. It never reads a clock,
//! spawns a thread or touches a socket. The embedder drives it with three inputs:
//!
//! * [`Raft::tick`]: one unit of logical time has passed,
//! * [`Raft::step`]: a message from a peer arrived,
//! * [`Raft::propose`]: a client wants to append a command,
//!
//! and drains its outputs with [`Raft::take_ready`]. Given the same seed and the same
//! input sequence, a node produces exactly the same outputs, which is what makes
//! deterministic simulation testing (`swarm-sim`) possible. The real TCP node
//! (`swarm-node`) drives the very same type.
//!
//! Scope: leader election, log replication, commitment (only current-term entries are
//! committed by counting replicas, Raft paper §5.4.2), a no-op entry on election, and
//! persistence via [`PersistentState`]. Out of scope: snapshots / log compaction and
//! membership changes.

use serde::{Deserialize, Serialize};

pub type NodeId = u64;
pub type Term = u64;
/// 1-based log index. Index 0 means "before the first entry".
pub type LogIndex = u64;

/// Static configuration. All durations are in ticks.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub id: NodeId,
    /// Every member of the cluster, including `id`.
    pub peers: Vec<NodeId>,
    /// Election timeout is drawn uniformly from `[election_timeout_min, election_timeout_max)`
    /// every time the timer is reset.
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub heartbeat_interval: u64,
    /// Max entries per AppendEntries message.
    pub max_batch: usize,
    /// Deliberately injected bugs, used to prove the simulator and checker catch them.
    /// Must default to all-off.
    #[serde(default)]
    pub bugs: Bugs,
}

impl Config {
    pub fn new(id: NodeId, peers: Vec<NodeId>) -> Self {
        Config {
            id,
            peers,
            election_timeout_min: 10,
            election_timeout_max: 20,
            heartbeat_interval: 3,
            max_batch: 64,
            bugs: Bugs::default(),
        }
    }
}

/// Fault-injection switches. Each one breaks a specific Raft safety rule.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bugs {
    /// Leader commits entries from previous terms by counting replicas
    /// (the "Figure 8" bug, Raft paper §5.4.2).
    pub commit_previous_term: bool,
    /// Voters grant votes without the log up-to-date check (§5.4.1).
    pub skip_log_up_to_date_check: bool,
    /// Node forgets `voted_for` across restarts (not persisted), allowing double votes.
    pub forget_vote_on_restart: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub term: Term,
    pub index: LogIndex,
    /// Opaque command bytes. Empty means a leader no-op.
    pub data: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Message {
    RequestVote {
        term: Term,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResponse {
        term: Term,
        granted: bool,
    },
    AppendEntries {
        term: Term,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<Entry>,
        leader_commit: LogIndex,
    },
    AppendEntriesResponse {
        term: Term,
        success: bool,
        /// On success: index of the last entry known to match the leader.
        /// On failure: a hint for the leader's next `next_index` (follower's conflict index).
        match_index: LogIndex,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// State that must survive a crash. The embedder must durably store it before
/// sending any message produced in the same [`Ready`] (the simulator models this
/// by snapshotting it on crash).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistentState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<Entry>,
}

/// Outputs accumulated since the last [`Raft::take_ready`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ready {
    /// Messages to send, in order.
    pub messages: Vec<Envelope>,
    /// Newly committed entries, in index order, each exactly once per node lifetime
    /// (after a restart they are re-emitted from index 1, since the state machine is volatile).
    pub committed: Vec<Entry>,
    /// Role / term / leader changes, for observability.
    pub events: Vec<RaftEvent>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum RaftEvent {
    BecameFollower { term: Term, leader: Option<NodeId> },
    BecameCandidate { term: Term },
    BecameLeader { term: Term },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotLeader {
    pub leader_hint: Option<NodeId>,
}

pub struct Raft {
    // implementation-defined
}

impl Raft {
    /// Fresh node with an empty log.
    pub fn new(config: Config, seed: u64) -> Self {
        Self::restore(config, PersistentState::default(), seed)
    }

    /// Node restarting from durable state. Volatile state (role, commit index,
    /// leader bookkeeping) starts from scratch: follower, commit index 0.
    pub fn restore(config: Config, state: PersistentState, seed: u64) -> Self {
        let _ = (config, state, seed);
        todo!()
    }

    pub fn tick(&mut self) {
        todo!()
    }

    /// Messages addressed to another node or from a non-member are ignored.
    pub fn step(&mut self, envelope: Envelope) {
        let _ = envelope;
        todo!()
    }

    /// Append a command to the leader's log. Returns the index it will occupy if committed.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<LogIndex, NotLeader> {
        let _ = data;
        todo!()
    }

    pub fn take_ready(&mut self) -> Ready {
        todo!()
    }

    pub fn persistent_state(&self) -> PersistentState {
        todo!()
    }

    pub fn id(&self) -> NodeId {
        todo!()
    }

    pub fn role(&self) -> Role {
        todo!()
    }

    pub fn term(&self) -> Term {
        todo!()
    }

    pub fn leader(&self) -> Option<NodeId> {
        todo!()
    }

    pub fn commit_index(&self) -> LogIndex {
        todo!()
    }

    pub fn log(&self) -> &[Entry] {
        todo!()
    }
}
