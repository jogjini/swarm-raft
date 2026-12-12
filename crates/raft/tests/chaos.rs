//! Randomized fault injection over a 5-node cluster. The harness checks Election Safety
//! and State Machine Safety on every output; Log Matching is checked here.

mod common;

use common::{Cluster, Net, Rng};
use swarm_raft::Role;

/// Random drops, duplicates, delays, partitions, crashes and proposals for `steps` ticks.
fn chaos(seed: u64, steps: u64) -> Cluster {
    let mut c = Cluster::new(5, seed);
    c.net = Net {
        drop_pct: 10,
        dup_pct: 5,
        max_delay: 4,
    };
    let mut rng = Rng::new(!seed);
    for step in 0..steps {
        match rng.below(100) {
            0 => {
                let side: Vec<_> = c.ids().into_iter().filter(|_| rng.below(2) == 0).collect();
                c.partition(&side);
            }
            1 => c.heal(),
            2 => {
                let id = rng.below(5) + 1;
                if !c.is_down(id) {
                    c.crash(id);
                }
            }
            3..=5 => {
                let id = rng.below(5) + 1;
                if c.is_down(id) {
                    c.restart(id);
                }
            }
            6..=30 => {
                let leader = c.live().find(|r| r.role() == Role::Leader).map(|r| r.id());
                if let Some(leader) = leader {
                    c.propose(leader, format!("{seed}/{step}").as_bytes()).unwrap();
                }
            }
            _ => {}
        }
        c.tick();
        if step % 50 == 0 {
            c.check_log_matching();
        }
    }
    c
}

#[test]
fn random_faults_preserve_safety_and_cluster_recovers() {
    for seed in 0..100 {
        let mut c = chaos(seed, 1500);
        c.check_log_matching();

        // Liveness once faults stop: everyone back, a leader emerges and commits a new entry.
        c.heal();
        c.net = Net::default();
        for id in c.ids() {
            if c.is_down(id) {
                c.restart(id);
            }
        }
        let leader = c.elect();
        let index = c.propose(leader, b"final").unwrap();
        c.commit_everywhere(index);
        c.check_log_matching();
        for node in c.nodes.values() {
            assert_eq!(node.applied, c.committed()[..node.applied.len()], "seed {seed}");
            assert!(node.applied.len() as u64 >= index, "seed {seed}");
        }
    }
}

#[test]
fn same_seed_same_execution() {
    let run = |seed| {
        let c = chaos(seed, 500);
        let states: Vec<_> = c
            .live()
            .map(|r| (r.role(), r.commit_index(), r.persistent_state()))
            .collect();
        (states, c.committed().to_vec())
    };
    assert_eq!(run(3), run(3));
    assert_ne!(run(3), run(4));
}
