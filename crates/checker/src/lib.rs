//! Linearizability checker.
//!
//! Given a concurrent history of operations (invocation time, return time, observed
//! output), decide whether some total order of the operations both respects real-time
//! order (if A returned before B was invoked, A comes first) and is legal under a
//! sequential [`Model`].
//!
//! Algorithm: Wing & Gong search with Lowe's memoization of (linearized-set, state) pairs,
//! as popularised by Porcupine and Knossos, plus P-compositionality: a model may split a
//! history into independent sub-histories (e.g. one per key) that are checked separately.
//!
//! Indeterminate operations (client timed out, `output == None` and `ret == None`) may
//! have taken effect at any point after their invocation, or never.

use std::fmt::Debug;
use std::hash::Hash;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use swarm_kv::{Op, OpResult};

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
    fn step(&self, state: &Self::State, input: &Self::Input, output: Option<&Self::Output>) -> Option<Self::State>;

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

pub fn check<M: Model>(model: &M, history: &[Operation<M::Input, M::Output>], opts: &CheckOptions) -> CheckResult {
    let _ = (model, history, opts);
    todo!()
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
        let _ = (state, input, output);
        todo!()
    }

    fn partition(&self, history: &[KvOperation]) -> Vec<Vec<usize>> {
        let _ = history;
        todo!()
    }
}
