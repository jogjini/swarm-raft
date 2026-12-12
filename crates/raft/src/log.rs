//! The replicated log: entries at 1-based indices, with the lookups Raft needs.

use crate::{Entry, LogIndex, Term};

pub(crate) struct Log {
    /// `entries[i].index == i + 1`.
    entries: Vec<Entry>,
}

impl Log {
    pub fn new(entries: Vec<Entry>) -> Self {
        debug_assert!(entries.iter().zip(1..).all(|(e, i)| e.index == i));
        Log { entries }
    }

    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }

    pub fn last_index(&self) -> LogIndex {
        self.entries.len() as LogIndex
    }

    pub fn last_term(&self) -> Term {
        self.entries.last().map_or(0, |e| e.term)
    }

    /// Term of the entry at `index`. Index 0, the empty prefix, has term 0.
    pub fn term(&self, index: LogIndex) -> Option<Term> {
        match index {
            0 => Some(0),
            _ => self.entries.get(index as usize - 1).map(|e| e.term),
        }
    }

    /// Up to `max` entries starting at `from` (which may be `last_index() + 1`).
    pub fn slice(&self, from: LogIndex, max: usize) -> &[Entry] {
        let start = from as usize - 1;
        let end = self.entries.len().min(start.saturating_add(max));
        &self.entries[start..end]
    }

    pub fn append(&mut self, term: Term, data: Vec<u8>) -> LogIndex {
        let index = self.last_index() + 1;
        self.entries.push(Entry { term, index, data });
        index
    }

    /// Whether a log ending at (`last_term`, `last_index`) is at least as up to date as
    /// this one (§5.4.1).
    pub fn is_up_to_date(&self, last_term: Term, last_index: LogIndex) -> bool {
        (last_term, last_index) >= (self.last_term(), self.last_index())
    }

    /// First index holding the same term as the entry at `index`. Terms never decrease
    /// along a log, so this is a binary search.
    pub fn first_index_of_term_at(&self, index: LogIndex) -> LogIndex {
        let term = self.term(index).expect("index within log");
        self.entries.partition_point(|e| e.term < term) as LogIndex + 1
    }

    /// Appends `entries`, which directly follow an entry known to match the leader.
    /// Returns the first index that was overwritten, if any.
    ///
    /// Existing entries are replaced only on a real conflict (same index, different term,
    /// §5.3). Skipping a matching suffix instead of truncating it means a delayed or
    /// duplicated AppendEntries can never shorten the log.
    pub fn merge(&mut self, entries: Vec<Entry>) -> Option<LogIndex> {
        let mut conflict = None;
        for entry in entries {
            match self.term(entry.index) {
                Some(term) if term == entry.term => continue,
                Some(_) => {
                    conflict.get_or_insert(entry.index);
                    self.entries.truncate(entry.index as usize - 1);
                }
                None => {}
            }
            debug_assert_eq!(entry.index, self.last_index() + 1);
            self.entries.push(entry);
        }
        conflict
    }
}

#[cfg(test)]
mod tests {
    use super::Log;
    use crate::Entry;

    fn log(terms: &[u64]) -> Log {
        Log::new(
            terms
                .iter()
                .zip(1..)
                .map(|(&term, index)| Entry {
                    term,
                    index,
                    data: vec![],
                })
                .collect(),
        )
    }

    fn terms(log: &Log) -> Vec<u64> {
        log.entries().iter().map(|e| e.term).collect()
    }

    #[test]
    fn lookups() {
        let l = log(&[1, 1, 2, 2, 2, 4]);
        assert_eq!((l.last_index(), l.last_term()), (6, 4));
        assert_eq!((l.term(0), l.term(3), l.term(7)), (Some(0), Some(2), None));
        assert_eq!(l.first_index_of_term_at(5), 3);
        assert_eq!(l.first_index_of_term_at(1), 1);
        assert_eq!(l.slice(5, 10).len(), 2);
        assert!(l.slice(7, 10).is_empty());
        assert!(l.is_up_to_date(5, 1) && l.is_up_to_date(4, 6));
        assert!(!l.is_up_to_date(4, 5) && !l.is_up_to_date(3, 100));
    }

    #[test]
    fn merge_keeps_matching_suffix_and_truncates_only_on_conflict() {
        let mut l = log(&[1, 1, 1]);
        let stale = log(&[1, 1]).entries().to_vec();
        assert_eq!(l.merge(stale), None);
        assert_eq!(terms(&l), [1, 1, 1]);

        let newer = log(&[1, 2, 2, 2]).entries()[1..].to_vec();
        assert_eq!(l.merge(newer), Some(2));
        assert_eq!(terms(&l), [1, 2, 2, 2]);
    }
}
