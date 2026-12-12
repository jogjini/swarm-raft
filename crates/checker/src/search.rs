use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::time::Instant;

use crate::bitset::BitSet;
use crate::{Model, Operation};

/// Sentinel index for an absent neighbour in [`EntryList`].
const NONE: usize = usize::MAX;
/// Sentinel head node index in [`EntryList`]; never lifted.
const HEAD: usize = 0;

/// Check the timeout clock every 1024 loop iterations to avoid syscall overhead in the hot loop.
const TIMEOUT_CHECK_MASK: u64 = 1023;

/// Maximum number of states stored inline per bitset before promoting to a `HashSet`.
const SMALL_BUCKET_LIMIT: usize = 8;

/// Timestamp of a call or return event.
///
/// `Inf` sorts strictly after `At(u64::MAX)` so indeterminate operations
/// (`ret == None`) never constrain the real-time order of any later call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum EventTime {
    At(u64),
    Inf,
}

#[derive(Clone, Copy)]
struct Entry {
    op_idx: usize,
    is_return: bool,
    /// Index of the matching Return (for a Call) or Call (for a Return).
    partner: usize,
    prev: usize,
    next: usize,
}

/// Arena-allocated doubly linked list of sorted call/return events (Knuth's Dancing Links).
///
/// Removing a pair via [`lift`](Self::lift) and restoring it in strict LIFO order via
/// [`unlift`](Self::unlift) takes O(1) time with zero heap allocations, even when the
/// call and return entries are adjacent.
struct EntryList {
    entries: Vec<Entry>,
}

impl EntryList {
    fn from_partition<I, O>(history: &[Operation<I, O>], indices: &[usize]) -> Self {
        let n = indices.len();
        let mut raw: Vec<(EventTime, bool, usize)> = Vec::with_capacity(2 * n);
        for (local_idx, &hist_idx) in indices.iter().enumerate() {
            let op = &history[hist_idx];
            let call_time = EventTime::At(op.call);
            // Clamp `ret` to at least `call` so a malformed timestamp cannot place a return
            // before its own call and break the linked-list invariant.
            let ret_time = match op.ret {
                Some(r) => EventTime::At(r.max(op.call)),
                None => EventTime::Inf,
            };
            raw.push((call_time, false, local_idx));
            raw.push((ret_time, true, local_idx));
        }

        // Closed intervals `[call, ret]`: op A strictly precedes op B iff `A.ret < B.call`.
        // Sorting `Call` (`false`) before `Return` (`true`) at equal timestamps ensures that
        // the prefix before the first `Return` in the list is `{ op | op.call <= min_ret }`:
        // an op invoked at time `t` is concurrent with an op returning at `t`, and zero-duration
        // ops `[t, t]` always have their Call before their Return.
        raw.sort_unstable();

        let total = 2 * n;
        let mut entries = Vec::with_capacity(total + 1);
        entries.push(Entry {
            op_idx: 0,
            is_return: false,
            partner: NONE,
            prev: NONE,
            next: if total > 0 { 1 } else { NONE },
        });

        let mut call_nodes = vec![NONE; n];
        let mut ret_nodes = vec![NONE; n];

        for (pos, &(_, is_return, op_idx)) in raw.iter().enumerate() {
            let node_idx = pos + 1;
            let prev = pos; // HEAD (0) for pos == 0
            let next = if pos + 1 < total { node_idx + 1 } else { NONE };
            entries.push(Entry {
                op_idx,
                is_return,
                partner: NONE,
                prev,
                next,
            });
            if is_return {
                ret_nodes[op_idx] = node_idx;
            } else {
                call_nodes[op_idx] = node_idx;
            }
        }

        for i in 0..n {
            let c = call_nodes[i];
            let r = ret_nodes[i];
            entries[c].partner = r;
            entries[r].partner = c;
        }

        Self { entries }
    }

    #[inline]
    fn first(&self) -> usize {
        self.entries[HEAD].next
    }

    #[inline]
    fn next(&self, idx: usize) -> usize {
        self.entries[idx].next
    }

    #[inline]
    fn is_return(&self, idx: usize) -> bool {
        self.entries[idx].is_return
    }

    #[inline]
    fn op_idx(&self, idx: usize) -> usize {
        self.entries[idx].op_idx
    }

    #[inline]
    fn unlink(&mut self, idx: usize) {
        let prev = self.entries[idx].prev;
        let next = self.entries[idx].next;
        self.entries[prev].next = next;
        if next != NONE {
            self.entries[next].prev = prev;
        }
    }

    #[inline]
    fn relink(&mut self, idx: usize) {
        let prev = self.entries[idx].prev;
        let next = self.entries[idx].next;
        self.entries[prev].next = idx;
        if next != NONE {
            self.entries[next].prev = idx;
        }
    }

    /// Remove `call_idx` and its matching return from the active list.
    #[inline]
    fn lift(&mut self, call_idx: usize) {
        let ret_idx = self.entries[call_idx].partner;
        self.unlink(call_idx);
        self.unlink(ret_idx);
    }

    /// Restore `call_idx` and its matching return in exact reverse order of [`lift`](Self::lift).
    #[inline]
    fn unlift(&mut self, call_idx: usize) {
        let ret_idx = self.entries[call_idx].partner;
        self.relink(ret_idx);
        self.relink(call_idx);
    }
}

/// Per-bitset set of visited model states.
///
/// Most bitsets are only ever reached in a single model state, so storing the first state inline
/// avoids allocating a `HashSet` per visited bitset while keeping O(1) lookup under high branching.
enum StateBucket<S> {
    One(S),
    Small(Vec<S>),
    Set(HashSet<S>),
}

impl<S: Clone + Eq + Hash> StateBucket<S> {
    fn insert(&mut self, state: &S) -> bool {
        match self {
            StateBucket::One(existing) => {
                if existing == state {
                    return false;
                }
                let mut vec = Vec::with_capacity(SMALL_BUCKET_LIMIT);
                vec.push(state.clone());
                if let StateBucket::One(prev) = std::mem::replace(self, StateBucket::Small(vec)) {
                    if let StateBucket::Small(v) = self {
                        v.push(prev);
                    }
                }
                true
            }
            StateBucket::Small(vec) => {
                if vec.iter().any(|s| s == state) {
                    return false;
                }
                if vec.len() < SMALL_BUCKET_LIMIT {
                    vec.push(state.clone());
                } else {
                    let mut set = HashSet::with_capacity(vec.len() + 1);
                    for s in vec.drain(..) {
                        set.insert(s);
                    }
                    set.insert(state.clone());
                    *self = StateBucket::Set(set);
                }
                true
            }
            StateBucket::Set(set) => {
                if set.contains(state) {
                    return false;
                }
                set.insert(state.clone())
            }
        }
    }
}

struct Visited<S> {
    map: HashMap<BitSet, StateBucket<S>>,
}

impl<S: Clone + Eq + Hash> Visited<S> {
    fn new() -> Self {
        Self { map: HashMap::new() }
    }

    /// Returns `true` if `(bitset, state)` has not been visited yet (and records it).
    fn insert(&mut self, bitset: &BitSet, state: &S) -> bool {
        if let Some(bucket) = self.map.get_mut(bitset) {
            bucket.insert(state)
        } else {
            self.map.insert(bitset.clone(), StateBucket::One(state.clone()));
            true
        }
    }
}

struct Frame<S> {
    call_idx: usize,
    op_idx: usize,
    prev_state: S,
}

pub(crate) enum PartitionOutcome {
    Linearizable,
    NotLinearizable {
        /// Local indices into the partition's `indices` slice, in linearization order.
        longest_prefix: Vec<usize>,
    },
    Timeout,
}

/// Run Wing & Gong's search with Lowe's `(linearized_set, state)` memoization on a single
/// partition using an explicit stack (safe for arbitrarily deep histories).
pub(crate) fn check_partition<M: Model>(
    model: &M,
    history: &[Operation<M::Input, M::Output>],
    indices: &[usize],
    deadline: Option<Instant>,
) -> PartitionOutcome {
    let n = indices.len();
    if n == 0 {
        return PartitionOutcome::Linearizable;
    }

    // An operation with neither a return time nor an observed output is indeterminate:
    // it may linearize at any point after its invocation, or never take effect at all.
    let is_indeterminate: Vec<bool> = indices
        .iter()
        .map(|&idx| history[idx].ret.is_none() && history[idx].output.is_none())
        .collect();
    let mut remaining_required = is_indeterminate.iter().filter(|&&indet| !indet).count();
    if remaining_required == 0 {
        return PartitionOutcome::Linearizable;
    }

    if let Some(d) = deadline {
        if Instant::now() >= d {
            return PartitionOutcome::Timeout;
        }
    }

    let mut list = EntryList::from_partition(history, indices);
    let mut state = model.init();
    let mut bitset = BitSet::new(n);
    let mut visited = Visited::new();
    let mut stack: Vec<Frame<M::State>> = Vec::with_capacity(n);

    // Track the longest linearizable prefix without O(n^2) copies: only copy the suffix
    // beyond `prefix_shared` when hitting a dead end deeper than `best_prefix`.
    let mut best_prefix: Vec<usize> = Vec::new();
    let mut prefix_shared: usize = 0;

    let mut curr = list.first();
    let mut iterations: u64 = 0;

    loop {
        iterations += 1;
        if iterations & TIMEOUT_CHECK_MASK == 0 {
            if let Some(d) = deadline {
                if Instant::now() >= d {
                    return PartitionOutcome::Timeout;
                }
            }
        }

        if curr != NONE && !list.is_return(curr) {
            let op_idx = list.op_idx(curr);
            let op = &history[indices[op_idx]];

            if let Some(next_state) = model.step(&state, &op.input, op.output.as_ref()) {
                let next_remaining = remaining_required - usize::from(!is_indeterminate[op_idx]);
                // Once every non-indeterminate operation is linearized, any remaining
                // indeterminate operations can be dropped as never having taken effect.
                if next_remaining == 0 {
                    return PartitionOutcome::Linearizable;
                }

                bitset.set(op_idx);
                if visited.insert(&bitset, &next_state) {
                    list.lift(curr);
                    let prev_state = std::mem::replace(&mut state, next_state);
                    remaining_required = next_remaining;
                    stack.push(Frame {
                        call_idx: curr,
                        op_idx,
                        prev_state,
                    });
                    curr = list.first();
                    continue;
                }
                bitset.clear(op_idx);
            }

            curr = list.next(curr);
        } else {
            if stack.len() > best_prefix.len() {
                best_prefix.truncate(prefix_shared);
                best_prefix.extend(stack[prefix_shared..].iter().map(|f| f.op_idx));
                prefix_shared = best_prefix.len();
            }

            let Some(frame) = stack.pop() else {
                return PartitionOutcome::NotLinearizable {
                    longest_prefix: best_prefix,
                };
            };

            prefix_shared = prefix_shared.min(stack.len());
            state = frame.prev_state;
            remaining_required += usize::from(!is_indeterminate[frame.op_idx]);
            bitset.clear(frame.op_idx);
            list.unlift(frame.call_idx);
            curr = list.next(frame.call_idx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dummy_op(id: u64, call: u64, ret: Option<u64>) -> Operation<(), ()> {
        Operation {
            id,
            client: 0,
            input: (),
            output: ret.map(|_| ()),
            call,
            ret,
        }
    }

    fn active_events(list: &EntryList) -> Vec<(usize, bool)> {
        let mut out = Vec::new();
        let mut cur = list.first();
        while cur != NONE {
            out.push((list.op_idx(cur), list.is_return(cur)));
            cur = list.next(cur);
        }
        out
    }

    #[test]
    fn dancing_links_lift_unlift_adjacent_and_non_adjacent() {
        // Op 0: [1, 2] (adjacent call/ret), Op 1: [3, 6], Op 2: [4, 5] (nested inside 1).
        let history = vec![
            dummy_op(0, 1, Some(2)),
            dummy_op(1, 3, Some(6)),
            dummy_op(2, 4, Some(5)),
        ];
        let indices = [0, 1, 2];
        let mut list = EntryList::from_partition(&history, &indices);
        let initial = active_events(&list);
        assert_eq!(
            initial,
            vec![
                (0, false),
                (0, true),
                (1, false),
                (2, false),
                (2, true),
                (1, true)
            ]
        );

        let c0 = list.first();
        list.lift(c0);
        assert_eq!(
            active_events(&list),
            vec![(1, false), (2, false), (2, true), (1, true)]
        );

        let c1 = list.first();
        list.lift(c1);
        assert_eq!(active_events(&list), vec![(2, false), (2, true)]);

        let c2 = list.first();
        list.lift(c2);
        assert_eq!(active_events(&list), vec![]);

        list.unlift(c2);
        assert_eq!(active_events(&list), vec![(2, false), (2, true)]);

        list.unlift(c1);
        assert_eq!(
            active_events(&list),
            vec![(1, false), (2, false), (2, true), (1, true)]
        );

        list.unlift(c0);
        assert_eq!(active_events(&list), initial);
    }

    #[test]
    fn state_bucket_transitions_one_small_set() {
        let mut visited = Visited::new();
        let mut bs = BitSet::new(8);
        bs.set(3);

        // Insert 20 distinct states under the same bitset to exercise One -> Small -> Set.
        for s in 0..20u32 {
            assert!(visited.insert(&bs, &s), "first insert of {s} should be new");
            assert!(
                !visited.insert(&bs, &s),
                "duplicate insert of {s} should be rejected"
            );
        }
        for s in 0..20u32 {
            assert!(
                !visited.insert(&bs, &s),
                "re-checking {s} after promotion to HashSet"
            );
        }
    }
}
