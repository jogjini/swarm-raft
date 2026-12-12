//! Whole-cluster scenarios over a reliable network unless stated otherwise.

mod common;

use common::Cluster;
use swarm_raft::{Entry, Envelope, Message, PersistentState, Role};

fn data_of(entries: &[Entry]) -> Vec<&[u8]> {
    entries
        .iter()
        .filter(|e| !e.data.is_empty())
        .map(|e| e.data.as_slice())
        .collect()
}

#[test]
fn single_node_elects_itself_and_commits_alone() {
    let mut c = Cluster::new(1, 7);
    assert_eq!(c.elect(), 1);
    assert_eq!(
        c.raft(1).commit_index(),
        1,
        "the election no-op commits immediately"
    );

    let index = c.propose(1, b"x").unwrap();
    assert_eq!(index, 2);
    assert_eq!(c.raft(1).commit_index(), 2);
    assert_eq!(data_of(&c.nodes[&1].applied), [b"x"]);
}

fn replicates_across(n: u64) {
    for seed in 0..10 {
        let mut c = Cluster::new(n, seed);
        let leader = c.elect();
        for i in 0..n {
            assert_eq!(c.raft(i + 1).leader(), Some(leader));
        }

        let last = (0..20u8)
            .map(|i| c.propose(leader, &[i]).unwrap())
            .last()
            .unwrap();
        c.commit_everywhere(last);
        let expected: Vec<Vec<u8>> = (0..20u8).map(|i| vec![i]).collect();
        for node in c.nodes.values() {
            assert_eq!(data_of(&node.applied), expected);
            assert_eq!(node.log(), c.raft(leader).log());
        }
    }
}

#[test]
fn three_nodes_elect_one_leader_and_replicate() {
    replicates_across(3);
}

#[test]
fn five_nodes_elect_one_leader_and_replicate() {
    replicates_across(5);
}

#[test]
fn followers_reject_proposals_with_leader_hint() {
    let mut c = Cluster::new(3, 1);
    let leader = c.elect();
    let follower = c.ids().into_iter().find(|&id| id != leader).unwrap();
    let err = c.propose(follower, b"x").unwrap_err();
    assert_eq!(err.leader_hint, Some(leader));
}

#[test]
fn crashed_leader_rejoins_and_its_uncommitted_entries_are_overwritten() {
    let mut c = Cluster::new(3, 3);
    let old = c.elect();
    let committed = c.propose(old, b"committed").unwrap();
    c.commit_everywhere(committed);

    // The leader is cut off, accepts proposals it can never replicate, then crashes.
    c.partition(&[old]);
    c.propose(old, b"lost-1").unwrap();
    c.propose(old, b"lost-2").unwrap();
    c.crash(old);
    c.heal();

    let new = c.elect();
    assert_ne!(new, old);
    let index = c.propose(new, b"after").unwrap();
    c.commit_everywhere(index);

    c.restart(old);
    c.commit_everywhere(index);
    let rejoined = c.raft(old);
    assert_eq!(rejoined.role(), Role::Follower);
    assert_eq!(rejoined.leader(), Some(new));
    assert_eq!(rejoined.log(), c.raft(new).log());
    assert_eq!(data_of(&c.nodes[&old].applied), [&b"committed"[..], b"after"]);
    c.check_log_matching();
}

#[test]
fn leader_steps_down_when_partitioned_side_elects_a_newer_leader() {
    let mut c = Cluster::new(5, 11);
    let old = c.elect();
    c.partition(&[old]);
    assert!(c.run_until(1000, |c| c
        .live()
        .any(|r| r.role() == Role::Leader && r.id() != old)));
    assert_eq!(
        c.raft(old).role(),
        Role::Leader,
        "an isolated leader cannot know it was deposed"
    );

    c.heal();
    let new = c.elect();
    assert_ne!(new, old);
    assert!(c.raft(old).term() > 1);
}

/// Figure 8 of the Raft paper. S1 leads term 4 holding an entry from term 2 that it gets
/// onto a majority, while its own term-4 entries never leave it. S5 holds a conflicting
/// term-3 entry and, once S1 crashes, can win term 5 and overwrite index 2 everywhere.
/// Committing index 2 by counting replicas would therefore lose a committed entry.
fn figure8(commit_previous_term: bool) -> Cluster {
    let entry = |index, term| Entry {
        term,
        index,
        data: format!("t{term}").into_bytes(),
    };
    let state = |log: Vec<Entry>| PersistentState {
        current_term: 3,
        voted_for: None,
        log,
    };
    let states = vec![
        state(vec![entry(1, 1), entry(2, 2)]),
        state(vec![entry(1, 1)]),
        state(vec![entry(1, 1)]),
        state(vec![entry(1, 1)]),
        state(vec![entry(1, 1), entry(2, 3)]),
    ];
    let mut c = Cluster::with_states(states, 0, |config| {
        config.bugs.commit_previous_term = commit_previous_term;
        // One entry per message, so index 2 can replicate without the term-4 no-op.
        config.max_batch = 1;
        // S1 campaigns first; S5 is next once S1 is gone.
        (config.election_timeout_min, config.election_timeout_max) = match config.id {
            1 => (5, 6),
            5 => (20, 21),
            _ => (50, 60),
        };
    });
    c.drop_if = |env: &Envelope| matches!(&env.msg, Message::AppendEntries { entries, .. } if entries.iter().any(|e| e.term == 4));

    assert!(c.run_until(100, |c| c.raft(1).role() == Role::Leader));
    assert_eq!(c.raft(1).term(), 4);
    let replicated = |c: &Cluster| (2..=4).all(|id| c.raft(id).log().len() == 2);
    assert!(c.run_until(100, replicated), "index 2 reaches S2..S4");
    let expected = if commit_previous_term { 2 } else { 0 };
    assert_eq!(c.raft(1).commit_index(), expected);

    c.crash(1);
    assert!(c.run_until(100, |c| c.raft(5).role() == Role::Leader));
    c.run(20);
    c
}

#[test]
fn figure8_leader_does_not_commit_previous_term_entry_by_counting_replicas() {
    let c = figure8(false);
    // S5 legitimately replaced the never-committed term-2 entry.
    for id in 2..=5 {
        assert_eq!(c.raft(id).log()[1].term, 3);
        assert_eq!(c.raft(id).commit_index(), 3);
    }
    assert_eq!(c.committed()[1].term, 3);
}

#[test]
#[should_panic(expected = "State Machine Safety")]
fn figure8_bug_commits_previous_term_entry_and_loses_it() {
    figure8(true);
}
