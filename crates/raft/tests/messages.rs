//! A single node driven by hand-crafted messages, for rules that need exact inputs.

use swarm_raft::{
    Bugs, Config, Entry, Envelope, Message, NodeId, PersistentState, Raft, RaftEvent, Role, Term,
};

fn config(id: NodeId, bugs: Bugs) -> Config {
    Config {
        bugs,
        ..Config::new(id, vec![1, 2, 3])
    }
}

fn entries(terms: &[Term]) -> Vec<Entry> {
    terms
        .iter()
        .zip(1..)
        .map(|(&term, index)| Entry {
            term,
            index,
            data: vec![],
        })
        .collect()
}

/// Node 1 of a 3-node cluster, restored with `log_terms` at `term`.
fn restored(term: Term, log_terms: &[Term], bugs: Bugs) -> Raft {
    let state = PersistentState {
        current_term: term,
        voted_for: None,
        log: entries(log_terms),
    };
    Raft::restore(config(1, bugs), state, 0)
}

/// Delivers `msg` from `from` and returns the messages sent in response.
fn deliver(raft: &mut Raft, from: NodeId, msg: Message) -> Vec<Message> {
    raft.step(Envelope {
        from,
        to: raft.id(),
        msg,
    });
    raft.take_ready().messages.into_iter().map(|e| e.msg).collect()
}

fn request_vote(term: Term, last_log_index: u64, last_log_term: Term) -> Message {
    Message::RequestVote {
        term,
        last_log_index,
        last_log_term,
    }
}

fn vote_granted(raft: &mut Raft, from: NodeId, msg: Message) -> bool {
    match deliver(raft, from, msg).as_slice() {
        [Message::RequestVoteResponse { granted, .. }] => *granted,
        other => panic!("expected one vote response, got {other:?}"),
    }
}

fn append(term: Term, prev: (u64, Term), new: &[(u64, Term)], leader_commit: u64) -> Message {
    Message::AppendEntries {
        term,
        prev_log_index: prev.0,
        prev_log_term: prev.1,
        entries: new
            .iter()
            .map(|&(index, term)| Entry {
                term,
                index,
                data: vec![],
            })
            .collect(),
        leader_commit,
    }
}

fn append_response(raft: &mut Raft, msg: Message) -> (bool, u64) {
    match deliver(raft, 2, msg).as_slice() {
        [Message::AppendEntriesResponse {
            success, match_index, ..
        }] => (*success, *match_index),
        other => panic!("expected one append response, got {other:?}"),
    }
}

fn ticks(raft: &mut Raft, n: u64) {
    for _ in 0..n {
        raft.tick();
    }
}

fn log_terms(raft: &Raft) -> Vec<Term> {
    raft.log().iter().map(|e| e.term).collect()
}

/// Node 1 elected leader of term 1 with node 2's vote; its log holds the term-1 no-op.
fn leader() -> Raft {
    let mut raft = Raft::new(config(1, Bugs::default()), 0);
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

// --- Votes ---

#[test]
fn vote_rejected_for_candidate_with_stale_log() {
    let mut raft = restored(2, &[1, 2], Bugs::default());
    assert!(
        !vote_granted(&mut raft, 2, request_vote(3, 5, 1)),
        "older last term, longer log"
    );
    assert!(
        !vote_granted(&mut raft, 2, request_vote(3, 1, 2)),
        "same last term, shorter log"
    );
    assert_eq!(raft.term(), 3, "a rejected candidate's term is still adopted");
    assert!(vote_granted(&mut raft, 2, request_vote(3, 2, 2)));

    let mut buggy = restored(
        2,
        &[1, 2],
        Bugs {
            skip_log_up_to_date_check: true,
            ..Bugs::default()
        },
    );
    assert!(vote_granted(&mut buggy, 2, request_vote(3, 5, 1)));
}

#[test]
fn vote_granted_at_most_once_per_term() {
    let mut raft = Raft::new(config(1, Bugs::default()), 0);
    assert!(vote_granted(&mut raft, 2, request_vote(1, 0, 0)));
    assert!(!vote_granted(&mut raft, 3, request_vote(1, 0, 0)));
    assert!(
        vote_granted(&mut raft, 2, request_vote(1, 0, 0)),
        "a duplicated request is re-granted"
    );
    assert!(
        vote_granted(&mut raft, 3, request_vote(2, 0, 0)),
        "a new term brings a new vote"
    );
}

#[test]
fn vote_survives_restart_unless_forgotten() {
    for (forget_vote_on_restart, granted) in [(false, false), (true, true)] {
        let bugs = Bugs {
            forget_vote_on_restart,
            ..Bugs::default()
        };
        let mut raft = Raft::new(config(1, bugs), 0);
        assert!(vote_granted(&mut raft, 2, request_vote(1, 0, 0)));
        let mut restarted = Raft::restore(config(1, bugs), raft.persistent_state(), 0);
        assert_eq!(vote_granted(&mut restarted, 3, request_vote(1, 0, 0)), granted);
    }
}

#[test]
fn granted_vote_and_leader_heartbeat_reset_the_election_timer() {
    let mut raft = Raft::new(
        Config {
            election_timeout_min: 10,
            election_timeout_max: 11,
            ..config(1, Bugs::default())
        },
        0,
    );
    ticks(&mut raft, 9);
    assert!(vote_granted(&mut raft, 2, request_vote(1, 0, 0)));
    ticks(&mut raft, 9);
    append_response(&mut raft, append(1, (0, 0), &[], 0));
    ticks(&mut raft, 9);
    assert_eq!(raft.role(), Role::Follower);
    ticks(&mut raft, 1);
    assert_eq!(raft.role(), Role::Candidate);
    assert_eq!(raft.term(), 2);
}

// --- AppendEntries on the follower ---

#[test]
fn stale_duplicated_or_reordered_appends_do_not_truncate() {
    let mut raft = Raft::new(config(1, Bugs::default()), 0);
    let full = append(1, (0, 0), &[(1, 1), (2, 1), (3, 1)], 3);
    assert_eq!(append_response(&mut raft, full.clone()), (true, 3));
    assert_eq!(raft.commit_index(), 3);

    // A delayed prefix only proves a shorter match; the log and commit index stay put.
    assert_eq!(
        append_response(&mut raft, append(1, (0, 0), &[(1, 1)], 1)),
        (true, 1)
    );
    assert_eq!(
        append_response(&mut raft, append(1, (1, 1), &[(2, 1)], 2)),
        (true, 2)
    );
    assert_eq!(append_response(&mut raft, full), (true, 3));
    assert_eq!(log_terms(&raft), [1, 1, 1]);
    assert_eq!(raft.commit_index(), 3);
}

#[test]
fn committed_entries_are_emitted_once_in_order() {
    let mut raft = Raft::new(config(1, Bugs::default()), 0);
    raft.step(Envelope {
        from: 2,
        to: 1,
        msg: append(1, (0, 0), &[(1, 1), (2, 1)], 1),
    });
    raft.step(Envelope {
        from: 2,
        to: 1,
        msg: append(1, (0, 0), &[(1, 1), (2, 1)], 2),
    });
    raft.step(Envelope {
        from: 2,
        to: 1,
        msg: append(1, (0, 0), &[(1, 1), (2, 1)], 2),
    });
    let committed: Vec<u64> = raft.take_ready().committed.iter().map(|e| e.index).collect();
    assert_eq!(committed, [1, 2]);

    let mut restarted = Raft::restore(config(1, Bugs::default()), raft.persistent_state(), 0);
    assert_eq!(restarted.commit_index(), 0);
    restarted.step(Envelope {
        from: 2,
        to: 1,
        msg: append(1, (2, 1), &[], 2),
    });
    assert_eq!(
        restarted.take_ready().committed.len(),
        2,
        "re-emitted after restart"
    );
}

#[test]
fn follower_commit_is_bounded_by_entries_known_to_match() {
    // Entries 2 and 3 are leftovers from term 1; the term-2 leader has only checked index 1.
    let mut raft = restored(1, &[1, 1, 1], Bugs::default());
    assert_eq!(append_response(&mut raft, append(2, (1, 1), &[], 3)), (true, 1));
    assert_eq!(raft.commit_index(), 1);
}

#[test]
fn conflicting_suffix_is_replaced() {
    let mut raft = restored(1, &[1, 1, 1], Bugs::default());
    assert_eq!(
        append_response(&mut raft, append(2, (1, 1), &[(2, 2)], 0)),
        (true, 2)
    );
    assert_eq!(log_terms(&raft), [1, 2]);
}

#[test]
fn rejection_hints_let_the_leader_skip_back_fast() {
    let mut raft = restored(2, &[1, 2, 2, 2], Bugs::default());
    assert_eq!(
        append_response(&mut raft, append(3, (6, 3), &[], 0)),
        (false, 5),
        "log too short"
    );
    assert_eq!(
        append_response(&mut raft, append(3, (4, 3), &[], 0)),
        (false, 2),
        "start of term 2"
    );
    assert_eq!(log_terms(&raft), [1, 2, 2, 2], "a rejection never truncates");
}

#[test]
fn append_from_stale_term_is_rejected_with_current_term() {
    let mut raft = restored(5, &[1], Bugs::default());
    let reply = deliver(&mut raft, 2, append(4, (1, 1), &[(2, 4)], 2));
    assert_eq!(
        reply,
        [Message::AppendEntriesResponse {
            term: 5,
            success: false,
            match_index: 0
        }]
    );
    assert_eq!(log_terms(&raft), [1]);
}

// --- Leader ---

#[test]
fn leader_ignores_stale_and_duplicated_acknowledgements() {
    let mut raft = leader();
    let index = raft.propose(b"x".to_vec()).unwrap();
    raft.take_ready();
    let ack = |match_index| Message::AppendEntriesResponse {
        term: 1,
        success: true,
        match_index,
    };
    deliver(&mut raft, 2, ack(index));
    assert_eq!(raft.commit_index(), index);

    assert!(deliver(&mut raft, 2, ack(index)).is_empty(), "duplicate");
    assert!(deliver(&mut raft, 2, ack(1)).is_empty(), "reordered, older");

    // A delayed rejection rewinds next_index no further than past what node 2 acknowledged.
    let resend = deliver(
        &mut raft,
        2,
        Message::AppendEntriesResponse {
            term: 1,
            success: false,
            match_index: 1,
        },
    );
    assert!(matches!(
        resend.as_slice(),
        [Message::AppendEntries {
            prev_log_index: 2,
            ..
        }]
    ));
    assert_eq!(raft.commit_index(), index);
}

#[test]
fn leader_steps_down_on_higher_term_in_a_response() {
    let mut raft = leader();
    deliver(
        &mut raft,
        3,
        Message::AppendEntriesResponse {
            term: 7,
            success: false,
            match_index: 0,
        },
    );
    assert_eq!(
        (raft.role(), raft.term(), raft.leader()),
        (Role::Follower, 7, None)
    );
    assert_eq!(raft.persistent_state().voted_for, None);
}

#[test]
fn leader_sends_appends_immediately_on_propose() {
    let mut raft = leader();
    raft.take_ready();
    let index = raft.propose(b"x".to_vec()).unwrap();
    let sent = raft.take_ready().messages;
    assert_eq!(sent.len(), 2);
    for env in sent {
        let Message::AppendEntries { entries, .. } = env.msg else {
            panic!("{env:?}")
        };
        assert_eq!(entries.last().map(|e| e.index), Some(index));
    }
}

// --- Misc ---

#[test]
fn followers_report_leader_changes_within_a_term() {
    let mut raft = Raft::new(config(1, Bugs::default()), 0);
    raft.step(Envelope {
        from: 2,
        to: 1,
        msg: request_vote(4, 0, 0),
    });
    raft.step(Envelope {
        from: 2,
        to: 1,
        msg: append(4, (0, 0), &[], 0),
    });
    raft.step(Envelope {
        from: 2,
        to: 1,
        msg: append(4, (0, 0), &[], 0),
    });
    raft.step(Envelope {
        from: 3,
        to: 1,
        msg: append(5, (0, 0), &[], 0),
    });
    assert_eq!(
        raft.take_ready().events,
        [
            RaftEvent::BecameFollower {
                term: 4,
                leader: None
            },
            RaftEvent::BecameFollower {
                term: 4,
                leader: Some(2)
            },
            RaftEvent::BecameFollower {
                term: 5,
                leader: Some(3)
            },
        ]
    );
}

#[test]
fn ignores_misaddressed_and_non_member_messages() {
    let mut raft = Raft::new(config(1, Bugs::default()), 0);
    raft.step(Envelope {
        from: 2,
        to: 9,
        msg: request_vote(1, 0, 0),
    });
    raft.step(Envelope {
        from: 9,
        to: 1,
        msg: request_vote(1, 0, 0),
    });
    raft.step(Envelope {
        from: 1,
        to: 1,
        msg: request_vote(1, 0, 0),
    });
    assert_eq!(raft.take_ready(), Default::default());
    assert_eq!(raft.term(), 0);
}
