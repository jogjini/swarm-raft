//! Durable storage for the Raft [`PersistentState`].
//!
//! The state lives in an append-only journal, `node-<id>.wal`, of newline-delimited JSON
//! [`Record`]s. [`Storage::sync`] diffs the state it is handed against what is already
//! on disk and appends only the difference (a new term/vote, a log truncation, new
//! entries), then `fsync`s. Rewriting the whole state on every change would make each
//! write cost O(log length), turning a long run into quadratic I/O.
//!
//! shortcut: no snapshotting or compaction, so the journal grows with the log and startup
//! replays all of it; upgrade together with log compaction in `swarm-raft`.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use swarm_raft::{Entry, NodeId, PersistentState, Term};

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
enum Record {
    /// The current term and vote. Always the full pair, last one wins.
    Hard { term: Term, voted_for: Option<NodeId> },
    /// Keep only the first `len` log entries.
    Truncate { len: usize },
    /// Entries appended after the current end of the log.
    Append { entries: Vec<Entry> },
}

pub struct Storage {
    journal: File,
    /// What the journal currently replays to, so `sync` can compute a delta without
    /// re-reading the file.
    on_disk: PersistentState,
}

fn journal_path(dir: &Path, id: NodeId) -> PathBuf {
    dir.join(format!("node-{id}.wal"))
}

fn invalid_data(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

impl Storage {
    /// Opens (creating if needed) the journal of node `id` in `dir` and returns it along
    /// with the state it replays to (empty for a fresh node).
    ///
    /// A corrupt journal is an error, never "start fresh": silently forgetting a vote or
    /// committed entries would break Raft's safety guarantees.
    pub fn open(dir: &Path, id: NodeId) -> io::Result<(Storage, PersistentState)> {
        fs::create_dir_all(dir)?;
        let path = journal_path(dir, id);
        let existed = path.exists();
        let journal = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&path)?;

        let (state, valid_len) = replay(&fs::read(&path)?)?;
        if valid_len < journal.metadata()?.len() {
            // A crash in the middle of an append left a torn tail; it was never
            // acknowledged, so drop it before appending after it.
            journal.set_len(valid_len)?;
            journal.sync_all()?;
        }
        if !existed {
            // Make the new directory entry itself durable.
            File::open(dir)?.sync_all()?;
        }
        Ok((
            Storage {
                journal,
                on_disk: state.clone(),
            },
            state,
        ))
    }

    /// Durably records `state`. Returns only once the data is on stable storage.
    pub fn sync(&mut self, state: &PersistentState) -> io::Result<()> {
        let records = self.delta(state);
        if records.is_empty() {
            return Ok(());
        }

        let mut buf = Vec::new();
        for record in &records {
            serde_json::to_writer(&mut buf, record)?;
            buf.push(b'\n');
        }
        self.journal.write_all(&buf)?;
        self.journal.sync_data()?;

        for record in records {
            apply(&mut self.on_disk, record).expect("delta against on_disk is always applicable");
        }
        Ok(())
    }

    fn delta(&self, state: &PersistentState) -> Vec<Record> {
        let old = &self.on_disk;
        let mut records = Vec::new();

        if (old.current_term, old.voted_for) != (state.current_term, state.voted_for) {
            records.push(Record::Hard {
                term: state.current_term,
                voted_for: state.voted_for,
            });
        }

        // Log Matching (Raft §5.3): if two logs hold an identical entry at some index, they
        // are identical up to it. So the shared prefix ends at the highest index where the
        // entries agree, found by scanning down from the shorter log's end. In the common
        // append-only case that is a single comparison.
        let mut common = old.log.len().min(state.log.len());
        while common > 0 && old.log[common - 1] != state.log[common - 1] {
            common -= 1;
        }
        if common < old.log.len() {
            records.push(Record::Truncate { len: common });
        }
        if common < state.log.len() {
            records.push(Record::Append {
                entries: state.log[common..].to_vec(),
            });
        }
        records
    }
}

/// Reads the state a journal replays to without opening it for writing or repairing it.
/// A missing file is an empty state. Intended for inspection, e.g. from tests.
pub fn read_state(dir: &Path, id: NodeId) -> io::Result<PersistentState> {
    match fs::read(journal_path(dir, id)) {
        Ok(bytes) => Ok(replay(&bytes)?.0),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(PersistentState::default()),
        Err(e) => Err(e),
    }
}

/// Replays journal bytes. Returns the state and the length of the valid prefix: bytes
/// after the last newline are a torn write and ignored, but a complete line that fails to
/// parse is corruption.
fn replay(bytes: &[u8]) -> io::Result<(PersistentState, u64)> {
    let mut state = PersistentState::default();
    let mut valid_len = 0usize;
    for line in bytes.split_inclusive(|&b| b == b'\n') {
        if line.last() != Some(&b'\n') {
            break;
        }
        let record: Record = serde_json::from_slice(line)
            .map_err(|e| invalid_data(format!("corrupt journal record at byte {valid_len}: {e}")))?;
        apply(&mut state, record)?;
        valid_len += line.len();
    }
    Ok((state, valid_len as u64))
}

fn apply(state: &mut PersistentState, record: Record) -> io::Result<()> {
    match record {
        Record::Hard { term, voted_for } => {
            state.current_term = term;
            state.voted_for = voted_for;
        }
        Record::Truncate { len } => {
            if len > state.log.len() {
                return Err(invalid_data(format!(
                    "journal truncates to {len} but log has {}",
                    state.log.len()
                )));
            }
            state.log.truncate(len);
        }
        Record::Append { entries } => {
            for entry in entries {
                if entry.index != state.log.len() as u64 + 1 {
                    return Err(invalid_data(format!(
                        "journal appends index {} after {} entries",
                        entry.index,
                        state.log.len()
                    )));
                }
                state.log.push(entry);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(term: Term, index: u64) -> Entry {
        Entry {
            term,
            index,
            data: format!("cmd-{index}").into_bytes(),
        }
    }

    fn state(term: Term, voted_for: Option<NodeId>, log: &[(Term, u64)]) -> PersistentState {
        PersistentState {
            current_term: term,
            voted_for,
            log: log.iter().map(|&(t, i)| entry(t, i)).collect(),
        }
    }

    #[test]
    fn fresh_directory_is_empty_state() {
        let dir = tempfile::tempdir().unwrap();
        let (_, restored) = Storage::open(&dir.path().join("nested/data"), 1).unwrap();
        assert_eq!(restored, PersistentState::default());
    }

    #[test]
    fn write_and_restore_roundtrip_through_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, _) = Storage::open(dir.path(), 1).unwrap();

        let steps = [
            state(1, Some(1), &[]),
            state(1, Some(1), &[(1, 1), (1, 2), (1, 3)]),
            // Conflict: entries 3.. replaced by a newer leader's.
            state(2, None, &[(1, 1), (1, 2), (2, 3), (2, 4)]),
            state(2, Some(3), &[(1, 1)]),
        ];
        for step in &steps {
            storage.sync(step).unwrap();
            assert_eq!(&read_state(dir.path(), 1).unwrap(), step);
        }
        drop(storage);

        let (mut reopened, restored) = Storage::open(dir.path(), 1).unwrap();
        assert_eq!(&restored, steps.last().unwrap());

        // A reopened journal keeps appending correctly.
        let next = state(3, Some(1), &[(1, 1), (3, 2)]);
        reopened.sync(&next).unwrap();
        assert_eq!(read_state(dir.path(), 1).unwrap(), next);
    }

    #[test]
    fn unchanged_state_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, _) = Storage::open(dir.path(), 1).unwrap();
        let s = state(1, Some(1), &[(1, 1)]);
        storage.sync(&s).unwrap();
        let len = fs::metadata(journal_path(dir.path(), 1)).unwrap().len();
        storage.sync(&s).unwrap();
        assert_eq!(fs::metadata(journal_path(dir.path(), 1)).unwrap().len(), len);
    }

    #[test]
    fn torn_tail_is_dropped_and_journal_stays_usable() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, _) = Storage::open(dir.path(), 1).unwrap();
        let good = state(1, Some(1), &[(1, 1)]);
        storage.sync(&good).unwrap();
        drop(storage);

        let path = journal_path(dir.path(), 1);
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"{\"type\":\"Append\",\"entr")
            .unwrap();

        let (mut storage, restored) = Storage::open(dir.path(), 1).unwrap();
        assert_eq!(restored, good);
        let next = state(1, Some(1), &[(1, 1), (1, 2)]);
        storage.sync(&next).unwrap();
        assert_eq!(read_state(dir.path(), 1).unwrap(), next);
    }

    #[test]
    fn corruption_in_a_complete_record_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            journal_path(dir.path(), 1),
            b"garbage\n{\"type\":\"Hard\",\"term\":1,\"voted_for\":null}\n",
        )
        .unwrap();
        let err = Storage::open(dir.path(), 1).err().expect("must refuse to start");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn inconsistent_log_records_are_an_error() {
        let dir = tempfile::tempdir().unwrap();
        // Appends index 5 to an empty log.
        let record = serde_json::to_string(&Record::Append {
            entries: vec![entry(1, 5)],
        })
        .unwrap();
        fs::write(journal_path(dir.path(), 1), format!("{record}\n")).unwrap();
        assert!(Storage::open(dir.path(), 1).is_err());
    }
}
