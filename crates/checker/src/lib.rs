//! Linearizability checker.
//!
//! Given a concurrent history of operations (invocation time, return time, observed
//! output), decide whether some total order of the operations both respects real-time
//! order (if A returned before B was invoked, A comes first) and is legal under a
//! sequential [`Model`].
//!
//! Algorithm: Wing & Gong search with Lowe's memoization of `(linearized-set, state)` pairs,
//! as popularised by Porcupine and Knossos, plus P-compositionality: a model may split a
//! history into independent sub-histories (e.g. one per key) that are checked separately.
//!
//! ## Interval semantics
//!
//! Operation intervals `[call, ret]` are treated as **closed**: operation A strictly precedes
//! operation B iff `A.ret < B.call`. An operation returning at time `t` and another invoked
//! at time `t` share timestamp `t` and are therefore concurrent, and zero-duration operations
//! `[t, t]` are well-defined. In the sorted event list, `Call` events sort before `Return`
//! events at equal timestamps so the calls preceding the first remaining `Return` are
//! precisely the real-time-minimal operations `{ op | op.call <= min_ret }`.
//!
//! ## Indeterminate operations
//!
//! Indeterminate operations (client timed out, `output == None` and `ret == None`) are given
//! return time `+infinity` and may linearize at any point after their invocation (with
//! `model.step(state, input, None)`), or never take effect at all once all non-indeterminate
//! operations have been linearized.

mod bitset;
mod search;

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::hash::Hash;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use swarm_kv::{Op, OpResult};

use crate::search::PartitionOutcome;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Operation<I, O> {
    pub id: u64,
    pub client: u64,
    pub input: I,
    /// `None` if the client never learned the outcome.
    pub output: Option<O>,
    /// Invocation time.
    pub call: u64,
    /// Return time; `None` (with `output == None`) for indeterminate operations.
    pub ret: Option<u64>,
}

pub trait Model {
    type State: Clone + Eq + Hash + Debug;
    type Input: Clone + Debug;
    type Output: Clone + Debug + PartialEq;

    fn init(&self) -> Self::State;

    /// Apply `input` to `state`. `output` is the observed output, or `None` if unknown.
    /// Returns the next state if the observation is consistent, `None` otherwise.
    fn step(
        &self,
        state: &Self::State,
        input: &Self::Input,
        output: Option<&Self::Output>,
    ) -> Option<Self::State>;

    /// Split a history into independently checkable groups of indices.
    /// The default keeps the history whole.
    fn partition(&self, history: &[Operation<Self::Input, Self::Output>]) -> Vec<Vec<usize>> {
        vec![(0..history.len()).collect()]
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum CheckResult {
    Linearizable,
    NotLinearizable {
        /// Ids of the operations in the smallest failing partition.
        partition: Vec<u64>,
        /// Longest linearizable prefix order found for that partition (op ids), for debugging
        /// and visualisation.
        longest_prefix: Vec<u64>,
    },
    /// Search exceeded the time budget.
    Unknown,
}

#[derive(Clone, Debug, Default)]
pub struct CheckOptions {
    pub timeout: Option<Duration>,
}

pub fn check<M: Model>(
    model: &M,
    history: &[Operation<M::Input, M::Output>],
    opts: &CheckOptions,
) -> CheckResult {
    if history.is_empty() {
        return CheckResult::Linearizable;
    }

    let deadline = opts.timeout.and_then(|d| Instant::now().checked_add(d));

    let mut partitions = model.partition(history);
    // Check smaller partitions first (preserving model partition order on ties) so that
    // the first failing partition encountered is guaranteed to be a smallest failing partition.
    partitions.sort_by_key(Vec::len);

    for indices in partitions {
        if indices.is_empty() {
            continue;
        }
        match search::check_partition(model, history, &indices, deadline) {
            PartitionOutcome::Linearizable => {}
            PartitionOutcome::NotLinearizable { longest_prefix } => {
                let partition = indices.iter().map(|&idx| history[idx].id).collect();
                let longest_prefix = longest_prefix
                    .iter()
                    .map(|&local| history[indices[local]].id)
                    .collect();
                return CheckResult::NotLinearizable {
                    partition,
                    longest_prefix,
                };
            }
            PartitionOutcome::Timeout => return CheckResult::Unknown,
        }
    }

    CheckResult::Linearizable
}

/// Model of `swarm-kv`: partitioned per key, state is the key's value.
/// Uses [`swarm_kv::apply_op`] as the sequential specification.
pub struct KvModel;

pub type KvOperation = Operation<Op, OpResult>;

impl Model for KvModel {
    type State = Option<String>;
    type Input = Op;
    type Output = OpResult;

    fn init(&self) -> Self::State {
        None
    }

    fn step(&self, state: &Self::State, input: &Op, output: Option<&OpResult>) -> Option<Self::State> {
        let mut data = BTreeMap::new();
        if let Some(val) = state {
            data.insert(input.key().to_owned(), val.clone());
        }
        let actual = swarm_kv::apply_op(&mut data, input);
        if let Some(expected) = output {
            if &actual != expected {
                return None;
            }
        }
        Some(data.remove(input.key()))
    }

    fn partition(&self, history: &[KvOperation]) -> Vec<Vec<usize>> {
        let mut by_key: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (idx, op) in history.iter().enumerate() {
            by_key.entry(op.input.key()).or_default().push(idx);
        }
        by_key.into_values().collect()
    }
}
