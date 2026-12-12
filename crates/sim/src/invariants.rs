//! Raft safety properties, checked continuously against the whole run.
//!
//! * `election_safety`: at most one leader per term, ever (Raft §5.2). Tracked as a
//!   run-wide `term -> leader` map, so two leaders of the same term are caught even if
//!   they never coexist.
//! * `state_machine_safety`: no two nodes commit different entries at the same index
//!   (§5.4.3). Every entry any node commits is compared against the first entry committed
//!   at that index by anyone, including no-ops and re-commits after a restart.
//! * `log_matching`: a node never rewrites an entry inside its own committed prefix.
//! * `replica_convergence`: at the end of the run, live nodes that have applied the same
//!   index hold identical key-value data.

use std::collections::BTreeMap;

use serde::Serialize;
use swarm_raft::{Entry, LogIndex, NodeId, Term};

use crate::trace::label;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Violation {
    pub t: u64,
    pub invariant: &'static str,
    pub detail: String,
}

#[derive(Default)]
pub struct Invariants {
    leaders: BTreeMap<Term, NodeId>,
    /// Entry `i` (1-based) committed by the cluster, with the node that first committed it.
    /// Always a contiguous prefix because every node commits its log in index order.
    committed: Vec<(Entry, NodeId)>,
    violations: Vec<Violation>,
}

fn describe(entry: &Entry) -> String {
    format!("(term {}, {})", entry.term, label(&entry.data))
}

impl Invariants {
    pub fn violations(&self) -> &[Violation] {
        &self.violations
    }

    pub fn into_violations(self) -> Vec<Violation> {
        self.violations
    }

    /// Records only the first violation of each invariant: once the cluster has diverged,
    /// later breaks are consequences of the first one and would bury it.
    fn violate(&mut self, t: u64, invariant: &'static str, detail: String) {
        if self.violations.iter().all(|v| v.invariant != invariant) {
            self.violations.push(Violation { t, invariant, detail });
        }
    }

    pub fn on_leader(&mut self, t: u64, node: NodeId, term: Term) {
        match self.leaders.get(&term) {
            Some(&other) if other != node => self.violate(
                t,
                "election_safety",
                format!("n{other} and n{node} both leader in term {term}"),
            ),
            Some(_) => {}
            None => {
                self.leaders.insert(term, node);
            }
        }
    }

    /// `node` committed `entry` at `index`. Each node reports its commits in index order.
    pub fn on_commit(&mut self, t: u64, node: NodeId, index: LogIndex, entry: &Entry) {
        let i = (index - 1) as usize;
        match self.committed.get(i) {
            Some((first, by)) if (first.term, &first.data) != (entry.term, &entry.data) => {
                let detail = format!(
                    "n{node} committed {} at index {index} but n{by} committed {}",
                    describe(entry),
                    describe(first)
                );
                self.violate(t, "state_machine_safety", detail);
            }
            Some(_) => {}
            None => {
                assert_eq!(
                    i,
                    self.committed.len(),
                    "n{node} committed index {index} out of order"
                );
                self.committed.push((entry.clone(), node));
            }
        }
    }

    /// `log[index - 1]` for `index` in `from..=to`, all within `node`'s committed prefix,
    /// must still be the committed entry.
    pub fn check_committed_unchanged(
        &mut self,
        t: u64,
        node: NodeId,
        log: &[Entry],
        from: LogIndex,
        to: LogIndex,
    ) {
        for index in from..=to {
            let (committed, _) = &self.committed[(index - 1) as usize];
            let current = log.get((index - 1) as usize);
            if current.is_none_or(|e| (e.term, &e.data) != (committed.term, &committed.data)) {
                let now = current.map_or_else(|| "nothing".to_owned(), describe);
                let detail = format!(
                    "n{node} replaced committed index {index} {} with {now}",
                    describe(committed)
                );
                self.violate(t, "log_matching", detail);
                return;
            }
        }
    }

    /// `replicas`: `(node, applied index, data)` for every live node.
    pub fn check_convergence(&mut self, t: u64, replicas: &[(NodeId, LogIndex, &BTreeMap<String, String>)]) {
        let mut by_index: BTreeMap<LogIndex, (NodeId, &BTreeMap<String, String>)> = BTreeMap::new();
        for &(node, applied, data) in replicas {
            match by_index.get(&applied) {
                Some(&(first, first_data)) if first_data != data => {
                    let detail =
                        format!("n{first} and n{node} both applied index {applied} but hold different data");
                    self.violate(t, "replica_convergence", detail);
                }
                Some(_) => {}
                None => {
                    by_index.insert(applied, (node, data));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(term: Term, index: LogIndex, data: &[u8]) -> Entry {
        Entry {
            term,
            index,
            data: data.to_vec(),
        }
    }

    #[test]
    fn election_safety_spans_the_whole_run() {
        let mut inv = Invariants::default();
        inv.on_leader(1, 1, 2);
        inv.on_leader(5, 1, 2);
        inv.on_leader(9, 2, 3);
        assert!(inv.violations().is_empty());
        inv.on_leader(100, 3, 2);
        assert_eq!(inv.violations()[0].invariant, "election_safety");
        assert_eq!(inv.violations()[0].detail, "n1 and n3 both leader in term 2");
    }

    #[test]
    fn state_machine_safety_compares_every_commit() {
        let mut inv = Invariants::default();
        inv.on_commit(1, 1, 1, &entry(1, 1, b""));
        inv.on_commit(2, 2, 1, &entry(1, 1, b""));
        inv.on_commit(2, 1, 2, &entry(1, 2, b"a"));
        assert!(inv.violations().is_empty());
        inv.on_commit(3, 2, 2, &entry(2, 2, b""));
        assert_eq!(inv.violations()[0].invariant, "state_machine_safety");
        assert_eq!(inv.violations()[0].t, 3);
    }

    #[test]
    fn committed_prefix_must_not_change() {
        let mut inv = Invariants::default();
        let log = vec![entry(1, 1, b""), entry(1, 2, b"a")];
        inv.on_commit(1, 1, 1, &log[0]);
        inv.on_commit(1, 1, 2, &log[1]);
        inv.check_committed_unchanged(2, 1, &log, 1, 2);
        assert!(inv.violations().is_empty());
        inv.check_committed_unchanged(3, 1, &[entry(1, 1, b""), entry(2, 2, b"b")], 2, 2);
        assert_eq!(inv.violations()[0].invariant, "log_matching");
    }

    #[test]
    fn convergence_only_compares_equal_applied_indexes() {
        let mut inv = Invariants::default();
        let a = BTreeMap::from([("x".to_owned(), "1".to_owned())]);
        let b = BTreeMap::from([("x".to_owned(), "2".to_owned())]);
        inv.check_convergence(9, &[(1, 5, &a), (2, 6, &b), (3, 5, &a)]);
        assert!(inv.violations().is_empty());
        inv.check_convergence(9, &[(1, 5, &a), (2, 5, &b)]);
        assert_eq!(inv.violations()[0].invariant, "replica_convergence");
    }
}
