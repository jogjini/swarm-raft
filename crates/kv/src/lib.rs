//! Replicated key-value store on top of `swarm-raft`.
//!
//! * [`Command`] / [`Op`] / [`OpResult`]: the client protocol, also the vocabulary of the
//!   linearizability checker's model.
//! * [`KvStore`]: the deterministic state machine. Exactly-once semantics come from
//!   per-client sessions: a retried `(client_id, seq)` returns the cached result instead of
//!   applying twice.
//! * [`KvServer`]: sans-IO glue between a [`Raft`] node, the store and pending client
//!   requests. Driven identically by the simulator and the TCP node.
//!
//! Reads go through the log, so every operation, including `Get`, is linearizable.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use swarm_raft::{Entry, Envelope, LogIndex, NodeId, NotLeader, Raft, RaftEvent, Role, Term};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum Op {
    Get {
        key: String,
    },
    Put {
        key: String,
        value: String,
    },
    Append {
        key: String,
        value: String,
    },
    /// Compare-and-swap. `expected: None` means "key must be absent".
    Cas {
        key: String,
        expected: Option<String>,
        new: String,
    },
}

impl Op {
    pub fn key(&self) -> &str {
        match self {
            Op::Get { key } | Op::Put { key, .. } | Op::Append { key, .. } | Op::Cas { key, .. } => key,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "lowercase")]
pub enum OpResult {
    /// Result of `Get`.
    Value { value: Option<String> },
    /// Result of `Put` and `Append`.
    Ok,
    /// Result of `Cas`.
    Cas { swapped: bool },
}

/// What goes into a Raft log entry (serialized with `serde_json`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub client_id: u64,
    /// Strictly increasing per client; a client has at most one outstanding request.
    pub seq: u64,
    pub op: Op,
}

impl Command {
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("command serializes")
    }

    pub fn decode(bytes: &[u8]) -> Option<Command> {
        serde_json::from_slice(bytes).ok()
    }
}

pub type ClientRequest = Command;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientResponse {
    pub client_id: u64,
    pub seq: u64,
    pub result: Result<OpResult, ClientError>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "error")]
pub enum ClientError {
    /// This node is not the leader; try `leader_hint` if present.
    NotLeader { leader_hint: Option<NodeId> },
    /// Leadership was lost while the request was pending. The command may or may not
    /// commit; retrying with the same `seq` is safe thanks to session deduplication.
    Retry,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KvStore {
    data: BTreeMap<String, String>,
    /// client_id -> (last applied seq, its result)
    sessions: HashMap<u64, (u64, OpResult)>,
}

impl KvStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply a committed command. Duplicate `(client_id, seq)` returns the cached result
    /// without re-applying. Commands with `seq` lower than the last applied one are stale
    /// retries whose response the client already discarded; they are ignored and return the
    /// cached result of the latest seq.
    pub fn apply(&mut self, cmd: &Command) -> OpResult {
        if let Some((last_seq, result)) = self.sessions.get(&cmd.client_id) {
            if cmd.seq <= *last_seq {
                return result.clone();
            }
        }
        let result = apply_op(&mut self.data, &cmd.op);
        self.sessions.insert(cmd.client_id, (cmd.seq, result.clone()));
        result
    }

    pub fn get(&self, key: &str) -> Option<&String> {
        self.data.get(key)
    }

    pub fn data(&self) -> &BTreeMap<String, String> {
        &self.data
    }
}

/// The sequential specification of a single operation. Shared with the checker's model.
pub fn apply_op(data: &mut BTreeMap<String, String>, op: &Op) -> OpResult {
    match op {
        Op::Get { key } => OpResult::Value {
            value: data.get(key).cloned(),
        },
        Op::Put { key, value } => {
            data.insert(key.clone(), value.clone());
            OpResult::Ok
        }
        Op::Append { key, value } => {
            data.entry(key.clone()).or_default().push_str(value);
            OpResult::Ok
        }
        Op::Cas { key, expected, new } => {
            let swapped = data.get(key) == expected.as_ref();
            if swapped {
                data.insert(key.clone(), new.clone());
            }
            OpResult::Cas { swapped }
        }
    }
}

/// Outputs accumulated since the last [`KvServer::take_ready`].
#[derive(Clone, Debug, Default)]
pub struct ServerReady {
    pub messages: Vec<Envelope>,
    pub responses: Vec<ClientResponse>,
    pub events: Vec<RaftEvent>,
    /// Every entry applied to the store, in order: (index, command, result).
    /// No-op entries are not included.
    pub applied: Vec<(LogIndex, Command, OpResult)>,
}

pub struct KvServer {
    raft: Raft,
    store: KvStore,
    /// Requests this node proposed as leader, by log index: (client_id, seq).
    pending: BTreeMap<LogIndex, (u64, u64)>,
    /// The leader term in which every `pending` request was proposed.
    pending_term: Term,
    ready: ServerReady,
}

impl KvServer {
    pub fn new(raft: Raft) -> Self {
        KvServer {
            pending_term: raft.term(),
            raft,
            store: KvStore::new(),
            pending: BTreeMap::new(),
            ready: ServerReady::default(),
        }
    }

    /// Non-leaders answer `NotLeader` immediately (via the next `take_ready`).
    /// Leaders propose and answer once the entry is applied. If the entry at that index
    /// turns out to hold a different command, or this node stops being leader / changes
    /// term while the request is pending, answer `Retry`.
    pub fn handle_client(&mut self, req: ClientRequest) {
        match self.raft.propose(req.encode()) {
            Ok(index) => {
                self.pending.insert(index, (req.client_id, req.seq));
                self.pending_term = self.raft.term();
            }
            Err(NotLeader { leader_hint }) => self.respond(
                req.client_id,
                req.seq,
                Err(ClientError::NotLeader { leader_hint }),
            ),
        }
        self.process();
    }

    pub fn tick(&mut self) {
        self.raft.tick();
        self.process();
    }

    pub fn step(&mut self, envelope: Envelope) {
        self.raft.step(envelope);
        self.process();
    }

    pub fn take_ready(&mut self) -> ServerReady {
        std::mem::take(&mut self.ready)
    }

    pub fn raft(&self) -> &Raft {
        &self.raft
    }

    pub fn store(&self) -> &KvStore {
        &self.store
    }

    /// Runs after every Raft input, so pending requests never outlive the term they were
    /// proposed in.
    fn process(&mut self) {
        let ready = self.raft.take_ready();
        self.ready.messages.extend(ready.messages);
        self.ready.events.extend(ready.events);
        // Apply before checking leadership: a request that committed in the same step that
        // deposed this node gets its real result instead of a needless Retry.
        for entry in ready.committed {
            self.apply(entry);
        }
        if self.raft.role() != Role::Leader || self.raft.term() != self.pending_term {
            for (_, (client_id, seq)) in std::mem::take(&mut self.pending) {
                self.respond(client_id, seq, Err(ClientError::Retry));
            }
        }
    }

    fn apply(&mut self, entry: Entry) {
        // Empty data is a leader no-op.
        let applied = if entry.data.is_empty() {
            None
        } else {
            Command::decode(&entry.data)
        }
        .map(|cmd| {
            let result = self.store.apply(&cmd);
            (cmd, result)
        });
        if let Some((client_id, seq)) = self.pending.remove(&entry.index) {
            let result = match &applied {
                Some((cmd, result)) if (cmd.client_id, cmd.seq) == (client_id, seq) => Ok(result.clone()),
                // Another leader's entry won this index.
                _ => Err(ClientError::Retry),
            };
            self.respond(client_id, seq, result);
        }
        if let Some((cmd, result)) = applied {
            self.ready.applied.push((entry.index, cmd, result));
        }
    }

    fn respond(&mut self, client_id: u64, seq: u64, result: Result<OpResult, ClientError>) {
        self.ready.responses.push(ClientResponse {
            client_id,
            seq,
            result,
        });
    }
}
