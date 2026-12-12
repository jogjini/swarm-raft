//! The JSON trace of a run, exactly as specified in `docs/trace-format.md` (the contract
//! with the web visualizer).
//!
//! Recording is opt-in: bulk runs skip it entirely, and a failing seed is re-run with
//! tracing on to get its trace, which determinism guarantees is the same run.

use serde::Serialize;
use serde_json::{json, Value};
use swarm_checker::CheckResult;
use swarm_kv::{Command, Op, OpResult};
use swarm_raft::{Bugs, LogIndex, Message, Role, Term};

use crate::invariants::Violation;
use crate::network::{MsgId, NetworkConfig, Payload};

pub const VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize)]
pub struct Trace {
    pub version: u32,
    pub seed: u64,
    pub config: TraceConfig,
    pub events: Vec<Event>,
    pub history: Vec<HistoryOp>,
    pub result: TraceResult,
}

impl Trace {
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("trace serializes")
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct TraceConfig {
    pub nodes: Vec<String>,
    pub clients: Vec<String>,
    pub ticks: u64,
    pub bugs: Bugs,
    pub network: NetworkConfig,
    pub faults: TraceFaults,
}

#[derive(Clone, Debug, Serialize)]
pub struct TraceFaults {
    pub crashes: bool,
    pub partitions: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct TraceResult {
    pub invariant_violations: Vec<Violation>,
    pub linearizability: CheckResult,
}

#[derive(Clone, Debug, Serialize)]
pub struct Event {
    pub t: u64,
    #[serde(flatten)]
    pub kind: EventKind,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EventKind {
    Send {
        id: MsgId,
        from: String,
        to: String,
        deliver_at: u64,
        msg: Value,
    },
    Deliver {
        id: MsgId,
    },
    Drop {
        id: MsgId,
        reason: DropReason,
    },
    Role {
        node: String,
        role: Role,
        term: Term,
        leader: Option<String>,
    },
    Log {
        node: String,
        truncate_after: LogIndex,
        entries: Vec<LogEntry>,
    },
    Commit {
        node: String,
        commit_index: LogIndex,
    },
    Crash {
        node: String,
    },
    Restart {
        node: String,
    },
    Partition {
        groups: Vec<Vec<String>>,
    },
    Heal,
    Invoke {
        op: u64,
        client: String,
        request: Op,
    },
    Complete {
        op: u64,
        result: OpResult,
    },
    Timeout {
        op: u64,
    },
    Violation {
        invariant: &'static str,
        detail: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum DropReason {
    Random,
    Partition,
    Crashed,
}

#[derive(Clone, Debug, Serialize)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub label: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct HistoryOp {
    pub id: u64,
    pub client: String,
    pub op: Op,
    pub call: u64,
    pub ret: Option<u64>,
    pub result: Option<OpResult>,
}

/// Short human-readable text for a log entry's command: `"put x=c1-4"`, `"noop"`.
pub fn label(data: &[u8]) -> String {
    if data.is_empty() {
        return "noop".into();
    }
    match Command::decode(data).map(|c| c.op) {
        Some(Op::Get { key }) => format!("get {key}"),
        Some(Op::Put { key, value }) => format!("put {key}={value}"),
        Some(Op::Append { key, value }) => format!("append {key}+={value}"),
        Some(Op::Cas { key, expected, new }) => {
            format!("cas {key}:{}->{new}", expected.as_deref().unwrap_or("nil"))
        }
        None => format!("<{} bytes>", data.len()),
    }
}

/// The trace `msg` of a packet: raft messages verbatim except that entry `data` becomes a
/// `label`; client traffic tagged `ClientRequest` / `ClientResponse`.
pub fn message_json(payload: &Payload) -> Value {
    match payload {
        Payload::Raft(msg) => {
            let mut value = serde_json::to_value(msg).expect("message serializes");
            if let Message::AppendEntries { entries, .. } = msg {
                value["entries"] = entries
                    .iter()
                    .map(|e| json!({ "term": e.term, "index": e.index, "label": label(&e.data) }))
                    .collect();
            }
            value
        }
        Payload::Request(req) => {
            json!({ "type": "ClientRequest", "client_id": req.client_id, "seq": req.seq, "op": req.op })
        }
        Payload::Response(resp) => {
            json!({ "type": "ClientResponse", "client_id": resp.client_id, "seq": resp.seq, "result": resp.result })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use swarm_kv::{ClientError, ClientResponse};
    use swarm_raft::Entry;

    #[test]
    fn labels() {
        let cmd = |op| {
            Command {
                client_id: 1,
                seq: 4,
                op,
            }
            .encode()
        };
        assert_eq!(label(&[]), "noop");
        assert_eq!(
            label(&cmd(Op::Put {
                key: "x".into(),
                value: "c1-4".into()
            })),
            "put x=c1-4"
        );
        assert_eq!(label(&cmd(Op::Get { key: "y".into() })), "get y");
        assert_eq!(
            label(&cmd(Op::Append {
                key: "x".into(),
                value: "a".into()
            })),
            "append x+=a"
        );
        let cas = Op::Cas {
            key: "z".into(),
            expected: None,
            new: "c1-4".into(),
        };
        assert_eq!(label(&cmd(cas)), "cas z:nil->c1-4");
    }

    #[test]
    fn event_and_message_json_match_the_format() {
        let event = Event {
            t: 3,
            kind: EventKind::Drop {
                id: 9,
                reason: DropReason::Partition,
            },
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            json!({ "t": 3, "kind": "drop", "id": 9, "reason": "partition" })
        );
        assert_eq!(
            serde_json::to_value(Event {
                t: 1,
                kind: EventKind::Heal
            })
            .unwrap(),
            json!({ "t": 1, "kind": "heal" })
        );

        let ae = Message::AppendEntries {
            term: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![Entry {
                term: 2,
                index: 1,
                data: Vec::new(),
            }],
            leader_commit: 0,
        };
        assert_eq!(
            message_json(&Payload::Raft(ae)),
            json!({ "type": "AppendEntries", "term": 2, "prev_log_index": 0, "prev_log_term": 0,
                    "entries": [{ "term": 2, "index": 1, "label": "noop" }], "leader_commit": 0 })
        );

        let resp = ClientResponse {
            client_id: 1,
            seq: 2,
            result: Err(ClientError::NotLeader { leader_hint: Some(2) }),
        };
        assert_eq!(
            message_json(&Payload::Response(resp)),
            json!({ "type": "ClientResponse", "client_id": 1, "seq": 2,
                    "result": { "Err": { "error": "NotLeader", "leader_hint": 2 } } })
        );
    }
}
