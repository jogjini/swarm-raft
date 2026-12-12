//! Simulated clients: a pure state machine per client, with one outstanding operation.
//!
//! An operation is a random `get` / `put` / `append` / `cas` on one of a few keys (few keys
//! means heavy contention, which is what exposes ordering bugs). Every written value is
//! unique (`"c2-17"` is client 2's operation 17), so a read pins down exactly which write it
//! observed and the linearizability checker has as little freedom as possible.
//!
//! Retries reuse the operation's `(client_id, seq)`, so the server's session table applies
//! it at most once no matter how many attempts land:
//!
//! * `NotLeader` with a hint: redirect to the hinted node immediately.
//! * `NotLeader` without a hint, or `Retry`: back off briefly, then try another node.
//! * no answer within [`ATTEMPT_TIMEOUT`]: try another node.
//! * no definite answer within [`OP_TIMEOUT`]: give up. The operation may or may not have
//!   taken effect, so it enters the history as indeterminate.

use std::collections::BTreeMap;

use swarm_kv::{ClientError, ClientRequest, ClientResponse, Op, OpResult};
use swarm_raft::NodeId;

use crate::rng::Rng;

/// Ticks to wait for an answer before resending elsewhere. Comfortably above a round trip
/// through the leader and one replication round at the default delays.
pub const ATTEMPT_TIMEOUT: u64 = 40;
/// Ticks after invocation at which an operation is abandoned as indeterminate. Long enough
/// to ride out an election or two.
pub const OP_TIMEOUT: u64 = 250;
/// Pause before retrying when the cluster has no known leader.
pub const RETRY_BACKOFF: u64 = 3;
/// Maximum idle ticks between an operation finishing and the next one starting.
pub const MAX_THINK: u64 = 5;

/// What the simulator must do on the client's behalf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Start a new operation by sending its first attempt.
    Invoke { to: NodeId, request: ClientRequest },
    /// Send another attempt of the outstanding operation.
    Resend { to: NodeId, request: ClientRequest },
    /// The outstanding operation got a definite answer.
    Complete { result: OpResult },
    /// The outstanding operation's deadline passed; its outcome is unknown.
    GiveUp,
}

struct Pending {
    request: ClientRequest,
    /// Node the latest attempt went to.
    target: NodeId,
    resend_at: u64,
    deadline: u64,
}

pub struct Client {
    id: u64,
    nodes: u64,
    keys: u64,
    seq: u64,
    leader: Option<NodeId>,
    pending: Option<Pending>,
    next_op_at: u64,
    /// Last value this client saw for each key, used as a plausible `cas` expectation so
    /// that some swaps actually succeed.
    known: BTreeMap<String, Option<String>>,
}

/// Key names: `x`, `y`, `z`, then `k3`, `k4`, ...
pub fn key_name(i: u64) -> String {
    match i {
        0 => "x".into(),
        1 => "y".into(),
        2 => "z".into(),
        _ => format!("k{i}"),
    }
}

impl Client {
    /// Client `id` (1-based) of a cluster with nodes `1..=nodes`, working on `keys` keys.
    pub fn new(id: u64, nodes: u64, keys: u64) -> Self {
        assert!(nodes >= 1 && keys >= 1);
        Client {
            id,
            nodes,
            keys,
            seq: 0,
            leader: None,
            pending: None,
            next_op_at: 0,
            known: BTreeMap::new(),
        }
    }

    pub fn is_idle(&self) -> bool {
        self.pending.is_none()
    }

    /// Advances the client's timers. `may_invoke` is false once the run winds down.
    pub fn poll(&mut self, now: u64, rng: &mut Rng, may_invoke: bool) -> Option<Action> {
        let Some(pending) = &mut self.pending else {
            if !may_invoke || now < self.next_op_at {
                return None;
            }
            self.seq += 1;
            let request = ClientRequest {
                client_id: self.id,
                seq: self.seq,
                op: self.random_op(rng),
            };
            let to = self.leader.unwrap_or_else(|| rng.range(1, self.nodes));
            self.pending = Some(Pending {
                request: request.clone(),
                target: to,
                resend_at: now + ATTEMPT_TIMEOUT,
                deadline: now + OP_TIMEOUT,
            });
            return Some(Action::Invoke { to, request });
        };
        if now >= pending.deadline {
            self.pending = None;
            self.next_op_at = now + rng.range(0, MAX_THINK);
            return Some(Action::GiveUp);
        }
        if now < pending.resend_at {
            return None;
        }
        // Whoever we were waiting on may be down or partitioned away, so move elsewhere.
        let to = match self.leader {
            Some(leader) if leader != pending.target => leader,
            _ => other_node(rng, self.nodes, pending.target),
        };
        self.leader = None;
        pending.target = to;
        pending.resend_at = now + ATTEMPT_TIMEOUT;
        Some(Action::Resend {
            to,
            request: pending.request.clone(),
        })
    }

    /// Handles a response from node `from`. Responses for other operations (late answers
    /// to an earlier seq) are ignored.
    pub fn on_response(
        &mut self,
        now: u64,
        rng: &mut Rng,
        from: NodeId,
        resp: ClientResponse,
    ) -> Option<Action> {
        let pending = self.pending.as_mut().filter(|p| p.request.seq == resp.seq)?;
        match resp.result {
            Ok(result) => {
                self.leader = Some(from);
                self.learn(&result);
                self.pending = None;
                self.next_op_at = now + rng.range(0, MAX_THINK);
                Some(Action::Complete { result })
            }
            // Errors from an attempt we already moved on from are stale advice.
            Err(_) if from != pending.target => None,
            Err(ClientError::NotLeader {
                leader_hint: Some(hint),
            }) if hint != from => {
                self.leader = Some(hint);
                pending.target = hint;
                pending.resend_at = now + ATTEMPT_TIMEOUT;
                Some(Action::Resend {
                    to: hint,
                    request: pending.request.clone(),
                })
            }
            Err(_) => {
                self.leader = None;
                pending.resend_at = now + RETRY_BACKOFF;
                None
            }
        }
    }

    fn random_op(&self, rng: &mut Rng) -> Op {
        let key = key_name(rng.below(self.keys));
        let value = format!("c{}-{}", self.id, self.seq);
        match rng.below(10) {
            0..=2 => Op::Get { key },
            3..=5 => Op::Put { key, value },
            6..=7 => Op::Append { key, value },
            _ => {
                let expected = self.known.get(&key).cloned().flatten();
                Op::Cas {
                    key,
                    expected,
                    new: value,
                }
            }
        }
    }

    fn learn(&mut self, result: &OpResult) {
        let Some(pending) = &self.pending else { return };
        let known = match (&pending.request.op, result) {
            (Op::Get { .. }, OpResult::Value { value }) => Some(value.clone()),
            (Op::Put { value, .. }, _) => Some(Some(value.clone())),
            (Op::Cas { new, .. }, OpResult::Cas { swapped: true }) => Some(Some(new.clone())),
            _ => None,
        };
        let key = pending.request.op.key().to_owned();
        match known {
            Some(value) => self.known.insert(key, value),
            None => self.known.remove(&key),
        };
    }
}

/// A uniformly random node of `1..=nodes` other than `not` (or `not` if it is the only one).
fn other_node(rng: &mut Rng, nodes: u64, not: NodeId) -> NodeId {
    if nodes == 1 {
        return not;
    }
    let n = rng.range(1, nodes - 1);
    if n >= not {
        n + 1
    } else {
        n
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn invoke(client: &mut Client, rng: &mut Rng, now: u64) -> (NodeId, ClientRequest) {
        match client.poll(now, rng, true) {
            Some(Action::Invoke { to, request }) => (to, request),
            other => panic!("expected Invoke, got {other:?}"),
        }
    }

    fn response(req: &ClientRequest, result: Result<OpResult, ClientError>) -> ClientResponse {
        ClientResponse {
            client_id: req.client_id,
            seq: req.seq,
            result,
        }
    }

    #[test]
    fn completes_on_matching_response_and_ignores_others() {
        let mut rng = Rng::new(1);
        let mut client = Client::new(2, 5, 3);
        let (to, req) = invoke(&mut client, &mut rng, 0);
        assert_eq!((req.client_id, req.seq), (2, 1));
        assert_eq!(
            client.poll(1, &mut rng, true),
            None,
            "one outstanding op at a time"
        );

        let stale = ClientResponse {
            client_id: 2,
            seq: 0,
            result: Ok(OpResult::Ok),
        };
        assert_eq!(client.on_response(2, &mut rng, to, stale), None);

        let done = client.on_response(3, &mut rng, to, response(&req, Ok(OpResult::Ok)));
        assert_eq!(done, Some(Action::Complete { result: OpResult::Ok }));
        assert!(client.is_idle());

        // The responder is now the believed leader and the next op gets a fresh seq.
        let (to2, req2) = invoke(&mut client, &mut rng, 3 + MAX_THINK);
        assert_eq!((to2, req2.seq), (to, 2));
    }

    #[test]
    fn redirects_immediately_on_leader_hint() {
        let mut rng = Rng::new(2);
        let mut client = Client::new(1, 5, 3);
        let (to, req) = invoke(&mut client, &mut rng, 0);
        let hint = if to == 4 { 5 } else { 4 };
        let resp = response(
            &req,
            Err(ClientError::NotLeader {
                leader_hint: Some(hint),
            }),
        );
        assert_eq!(
            client.on_response(1, &mut rng, to, resp),
            Some(Action::Resend {
                to: hint,
                request: req
            })
        );
    }

    #[test]
    fn backs_off_on_retry_then_tries_another_node() {
        let mut rng = Rng::new(3);
        let mut client = Client::new(1, 5, 3);
        let (to, req) = invoke(&mut client, &mut rng, 0);
        assert_eq!(
            client.on_response(1, &mut rng, to, response(&req, Err(ClientError::Retry))),
            None
        );
        assert_eq!(client.poll(1 + RETRY_BACKOFF - 1, &mut rng, true), None);
        match client.poll(1 + RETRY_BACKOFF, &mut rng, true) {
            Some(Action::Resend { to: next, request }) => {
                assert_ne!(next, to);
                assert_eq!(request, req, "a retry is the same (client_id, seq)");
            }
            other => panic!("expected Resend, got {other:?}"),
        }
    }

    #[test]
    fn errors_from_abandoned_attempts_are_ignored() {
        let mut rng = Rng::new(4);
        let mut client = Client::new(1, 5, 3);
        let (first, req) = invoke(&mut client, &mut rng, 0);
        let Some(Action::Resend { to: second, .. }) = client.poll(ATTEMPT_TIMEOUT, &mut rng, true) else {
            panic!("expected a resend after the attempt timeout");
        };
        assert_ne!(first, second);
        let late = response(
            &req,
            Err(ClientError::NotLeader {
                leader_hint: Some(first),
            }),
        );
        assert_eq!(
            client.on_response(ATTEMPT_TIMEOUT + 1, &mut rng, first, late),
            None
        );
        // But a late success for the same seq is a definite answer wherever it comes from.
        let ok = response(&req, Ok(OpResult::Ok));
        assert_eq!(
            client.on_response(ATTEMPT_TIMEOUT + 2, &mut rng, first, ok),
            Some(Action::Complete { result: OpResult::Ok })
        );
    }

    #[test]
    fn resends_on_timeout_and_gives_up_at_the_deadline() {
        let mut rng = Rng::new(5);
        let mut client = Client::new(1, 3, 3);
        let (mut target, req) = invoke(&mut client, &mut rng, 0);
        let mut resends = 0;
        for now in 1..OP_TIMEOUT {
            match client.poll(now, &mut rng, true) {
                None => {}
                Some(Action::Resend { to, request }) => {
                    assert_eq!(now % ATTEMPT_TIMEOUT, 0);
                    assert_ne!(to, target);
                    assert_eq!(request, req);
                    target = to;
                    resends += 1;
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(resends, (OP_TIMEOUT - 1) / ATTEMPT_TIMEOUT);
        assert_eq!(client.poll(OP_TIMEOUT, &mut rng, true), Some(Action::GiveUp));
        let (_, next) = invoke(&mut client, &mut rng, OP_TIMEOUT + MAX_THINK);
        assert_eq!(next.seq, req.seq + 1);
    }

    #[test]
    fn values_are_unique_and_no_invocations_when_winding_down() {
        let mut rng = Rng::new(6);
        let mut client = Client::new(3, 5, 3);
        assert_eq!(client.poll(0, &mut rng, false), None);
        let mut values = std::collections::BTreeSet::new();
        for i in 0..200 {
            let now = i * (MAX_THINK + 2);
            let (to, req) = invoke(&mut client, &mut rng, now);
            if let Op::Put { value, .. } | Op::Append { value, .. } | Op::Cas { new: value, .. } = &req.op {
                assert!(values.insert(value.clone()), "duplicate value {value}");
            }
            client.on_response(now + 1, &mut rng, to, response(&req, Ok(OpResult::Ok)));
        }
        assert!(values.len() > 100);
    }

    #[test]
    fn other_node_never_returns_the_excluded_one() {
        let mut rng = Rng::new(7);
        for _ in 0..1000 {
            let not = rng.range(1, 5);
            let n = other_node(&mut rng, 5, not);
            assert!((1..=5).contains(&n) && n != not);
        }
    }
}
