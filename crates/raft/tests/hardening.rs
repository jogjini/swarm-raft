//! Regression tests from an adversarial review: an election-timer liveness bug and
//! malformed peer messages that used to panic or corrupt state.

mod common;

use common::Cluster;
use swarm_raft::{Config, Entry, Envelope, Message, NodeId, PersistentState, Raft, Role, Term};

fn config(id: NodeId) -> Config {
    Config::new(id, vec![1, 2, 3])
}

fn deliver(raft: &mut Raft, from: NodeId, msg: Message) -> Vec<Message> {
    raft.step(Envelope {
        from,
        to: raft.id(),
        msg,
    });
    raft.take_ready().messages.into_iter().map(|e| e.msg).collect()
}

/// Elects node 1 as leader of term 1 in a 3-node cluster; its log holds the term-1 no-op at index 1.
fn leader() -> Raft {
    let mut raft = Raft::new(config(1), 0);
    while raft.role() != Role::Candidate {
        raft.tick();
    }
    raft.take_ready();
    deliver(
        &mut raft,
        2,
        Message::RequestVoteResponse {
            term: 1,
            granted: true,
        },
    );
    assert_eq!(raft.role(), Role::Leader);
    raft
}

fn entry(index: u64, term: Term) -> Entry {
    Entry {
        term,
        index,
        data: vec![],
    }
}

// --- Bug 1: Liveness — become_follower resets election timer on rejected RequestVote ---

#[test]
fn rejected_higher_term_request_vote_does_not_reset_election_timer() {
    let state = PersistentState {
        current_term: 1,
        voted_for: None,
        log: vec![entry(1, 1)],
    };
    let mut raft = Raft::restore(
        Config {
            election_timeout_min: 10,
            election_timeout_max: 11,
            ..config(1)
        },
        state,
        0,
    );

    for _ in 0..9 {
        raft.tick();
    }
    assert_eq!(raft.role(), Role::Follower);

    // Peer 2 has a stale empty log, so node 1 must reject its higher-term RequestVote
    // and (per Raft Figure 2) must NOT reset its election timer.
    let reply = deliver(
        &mut raft,
        2,
        Message::RequestVote {
            term: 2,
            last_log_index: 0,
            last_log_term: 0,
        },
    );
    assert_eq!(
        reply,
        [Message::RequestVoteResponse {
            term: 2,
            granted: false,
        }]
    );

    // One more tick reaches the 10-tick election timeout without hearing from a leader or
    // granting a vote, so node 1 must start an election.
    raft.tick();
    assert_eq!(
        raft.role(),
        Role::Candidate,
        "rejected higher-term RequestVote reset the follower's election timer"
    );
}

#[test]
fn stale_node_does_not_livelock_cluster_with_rejected_request_votes() {
    // Nodes 1 and 2 hold committed term-1 entries; node 3 is lagging with an empty log.
    // There is no active leader. Node 3 has a slightly shorter election timeout (e.g. clock
    // skew / heterogeneous config), which is valid in Raft. Because nodes 1 and 2 reset
    // their election timers on every rejected higher-term RequestVote from node 3, neither
    // up-to-date node ever times out to campaign and the cluster permanently livelocks on a
    // 100% reliable, zero-delay network.
    let states = vec![
        PersistentState {
            current_term: 1,
            voted_for: None,
            log: vec![entry(1, 1), entry(2, 1)],
        },
        PersistentState {
            current_term: 1,
            voted_for: None,
            log: vec![entry(1, 1), entry(2, 1)],
        },
        PersistentState {
            current_term: 1,
            voted_for: None,
            log: vec![],
        },
    ];
    let mut c = Cluster::with_states(states, 0, |cfg| {
        (cfg.election_timeout_min, cfg.election_timeout_max) = match cfg.id {
            3 => (10, 12),
            _ => (15, 20),
        };
    });

    let elected = c.run_until(1000, |c| c.stable_leader().is_some());
    assert!(
        elected,
        "cluster livelocked for 1000 ticks (reached term {}) with no leader elected",
        c.raft(1).term()
    );
}

// --- Bug 2: Network-input panic — unvalidated AppendEntriesResponse.match_index ---

#[test]
fn crafted_append_response_match_index_beyond_log_does_not_panic_leader() {
    let mut raft = leader();
    // Valid peer 2 acknowledges an index past the leader's last_index (1).
    deliver(
        &mut raft,
        2,
        Message::AppendEntriesResponse {
            term: 1,
            success: true,
            match_index: 10,
        },
    );
    // The leader's next heartbeat (or proposal) must not panic in Log::slice / send_append.
    for _ in 0..config(1).heartbeat_interval {
        raft.tick();
    }
}

#[test]
fn crafted_append_response_beyond_log_then_rejection_does_not_panic_clamp() {
    let mut raft = leader();
    deliver(
        &mut raft,
        2,
        Message::AppendEntriesResponse {
            term: 1,
            success: true,
            match_index: 10,
        },
    );
    // Immediate rejection triggers match_index.clamp(p.match_index + 1, last_index + 1)
    // with min (11) > max (2), panicking inside Ord::clamp in both debug and release.
    deliver(
        &mut raft,
        2,
        Message::AppendEntriesResponse {
            term: 1,
            success: false,
            match_index: 1,
        },
    );
}

#[test]
fn crafted_append_response_match_index_max_does_not_panic_leader() {
    let mut raft = leader();
    deliver(
        &mut raft,
        2,
        Message::AppendEntriesResponse {
            term: 1,
            success: true,
            match_index: u64::MAX,
        },
    );
}

// --- Bug 3: Network-input corruption & panic — unvalidated AppendEntries.entries indices ---

#[test]
fn crafted_append_entries_non_sequential_index_does_not_corrupt_commit_or_panic() {
    let mut raft = Raft::new(config(1), 0);
    // Index 0 with term 0 matches Log::term(0) == Some(0), so Log::merge skips it without
    // appending or tripping any debug_assert!, yet on_append_entries sets
    // last_new = prev_log_index + entries.len() = 1 and advances commit_index to 1 on an
    // empty log. A second message advancing commit_index to 2 panics in Log::slice in both
    // debug and release builds.
    deliver(
        &mut raft,
        2,
        Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry(0, 0)],
            leader_commit: 1,
        },
    );
    deliver(
        &mut raft,
        2,
        Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry(0, 0), entry(0, 0)],
            leader_commit: 2,
        },
    );
    assert!(raft.commit_index() <= raft.log().len() as u64);
}

#[test]
fn crafted_append_entries_index_zero_nonzero_term_does_not_panic_or_corrupt_log() {
    let mut raft = Raft::new(config(1), 0);
    // Index 0 with a non-zero term conflicts with Log::term(0) == Some(0), causing
    // Log::merge to execute `entry.index as usize - 1` (0usize - 1 underflow panic in debug;
    // wraps to usize::MAX in release and pushes an entry with index 0, corrupting the log).
    deliver(
        &mut raft,
        2,
        Message::AppendEntries {
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry(0, 1)],
            leader_commit: 0,
        },
    );
    assert!(
        raft.log().iter().zip(1..).all(|(e, i)| e.index == i),
        "log index invariant corrupted: {:?}",
        raft.log()
    );
}

// --- Bug 4: max_batch upper boundary — Log::slice overflows start + max ---

#[test]
fn max_batch_usize_max_does_not_panic() {
    let mut c = Cluster::with_states(vec![PersistentState::default(); 2], 1, |cfg| {
        cfg.max_batch = usize::MAX;
    });
    let l = c.elect();
    let idx = c.propose(l, b"hello").unwrap();
    c.commit_everywhere(idx);
}

// --- Bug 5: Network-input panic & term wraparound — term u64::MAX overflows campaign() ---

#[test]
fn crafted_max_term_message_does_not_panic_or_wrap_term() {
    let mut raft = Raft::new(
        Config {
            election_timeout_min: 10,
            election_timeout_max: 11,
            ..config(1)
        },
        0,
    );
    deliver(
        &mut raft,
        2,
        Message::RequestVote {
            term: u64::MAX,
            last_log_index: 0,
            last_log_term: 0,
        },
    );
    let term_before = raft.term();
    for _ in 0..15 {
        raft.tick();
        assert!(
            raft.term() >= term_before,
            "term decreased from {term_before} to {}",
            raft.term()
        );
    }
}
