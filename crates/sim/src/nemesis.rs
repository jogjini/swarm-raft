//! The nemesis: seeded fault injection.
//!
//! Faults are aimed where Raft is fragile rather than sprinkled uniformly:
//!
//! * **Crashes** hit the leader half the time, since a leader dying mid-replication is what
//!   leaves divergent uncommitted suffixes behind (the raw material of the Figure 8 bug).
//!   Half of all crashes are short *blips* that restart within an election timeout.
//! * **Fresh-leader crashes**: a newly elected leader may be crashed a few ticks into its
//!   term, once it has replicated its log to some followers but not yet committed its
//!   no-op. Chains of such leaders are what Figure 8 of the Raft paper is made of.
//! * **Election blips**: while candidates campaign, voters may crash and come straight
//!   back, so they can face the same term's election again after a restart (the scenario
//!   where forgetting `voted_for` grants a second vote). Each campaigning candidate adds a
//!   chance, so split votes, where a second vote matters most, get the most blips.
//! * **Partitions** isolate the leader alone, strand it with a minority, or split the
//!   cluster at random, then heal after a random duration.
//!
//! At most a minority of nodes is down at once and every crash has a scheduled restart, so
//! the cluster can always make progress again. In the final [`QUIESCENCE_PERCENT`] of the run
//! every node is restarted, the network heals and no new faults are injected, giving
//! in-flight operations a chance to complete and replicas a chance to converge.

use std::collections::BTreeMap;

use swarm_raft::NodeId;

use crate::rng::Rng;

/// Share of the run, at the end, without faults.
pub const QUIESCENCE_PERCENT: u64 = 15;
/// Longest downtime of a blip crash, below the default election timeout.
const BLIP_MAX: u64 = 4;
/// A doomed fresh leader crashes within this many ticks of being seen as leader.
const FRESH_LEADER_WINDOW: u64 = 8;

#[derive(Clone, Debug, PartialEq)]
pub struct FaultConfig {
    pub crashes: bool,
    pub partitions: bool,
    /// Per-tick probability of crashing a node.
    pub crash_rate: f64,
    /// Probability that a newly elected leader is crashed shortly into its term.
    pub fresh_leader_crash_rate: f64,
    /// Per-tick probability, for each live candidate, of a voter blip.
    pub election_crash_rate: f64,
    /// Downtime range of a long crash, in ticks.
    pub min_downtime: u64,
    pub max_downtime: u64,
    /// Per-tick probability of starting a partition when none is active.
    pub partition_rate: f64,
    /// Duration range of a partition, in ticks.
    pub min_partition: u64,
    pub max_partition: u64,
}

impl Default for FaultConfig {
    fn default() -> Self {
        FaultConfig {
            crashes: true,
            partitions: true,
            crash_rate: 0.004,
            fresh_leader_crash_rate: 0.6,
            election_crash_rate: 0.1,
            min_downtime: 10,
            max_downtime: 150,
            partition_rate: 0.004,
            min_partition: 10,
            max_partition: 200,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    Crash(NodeId),
    Restart(NodeId),
    /// Groups are sorted, and listed in order of their smallest node.
    Partition(Vec<Vec<NodeId>>),
    Heal,
}

/// What the nemesis may look at when choosing a target.
#[derive(Clone, Debug, Default)]
pub struct View {
    /// Live nodes, ascending.
    pub up: Vec<NodeId>,
    /// The live leader with the highest term, if any.
    pub leader: Option<NodeId>,
    /// Live candidates, ascending.
    pub candidates: Vec<NodeId>,
}

pub struct Nemesis {
    config: FaultConfig,
    nodes: u64,
    rng: Rng,
    quiesce_at: u64,
    /// Crashed node -> tick of its restart.
    down: BTreeMap<NodeId, u64>,
    heal_at: Option<u64>,
    /// Leader seen at the previous step, to notice elections.
    last_leader: Option<NodeId>,
    /// Fresh leader scheduled to crash, and when.
    doomed: Option<(NodeId, u64)>,
}

impl Nemesis {
    pub fn new(config: FaultConfig, nodes: u64, ticks: u64, rng: Rng) -> Self {
        assert!(config.min_downtime <= config.max_downtime && config.min_partition <= config.max_partition);
        let quiesce_at = ticks - ticks * QUIESCENCE_PERCENT / 100;
        Nemesis {
            config,
            nodes,
            rng,
            quiesce_at,
            down: BTreeMap::new(),
            heal_at: None,
            last_leader: None,
            doomed: None,
        }
    }

    /// The faults to apply at tick `now`, in order.
    pub fn step(&mut self, now: u64, view: &View) -> Vec<Fault> {
        let quiet = now >= self.quiesce_at;
        let mut faults = Vec::new();

        let due: Vec<NodeId> = self
            .down
            .iter()
            .filter(|&(_, &at)| quiet || at <= now)
            .map(|(&n, _)| n)
            .collect();
        for node in due {
            self.down.remove(&node);
            faults.push(Fault::Restart(node));
        }
        if self.heal_at.is_some_and(|at| quiet || at <= now) {
            self.heal_at = None;
            faults.push(Fault::Heal);
        }
        if quiet {
            return faults;
        }

        if self.config.crashes {
            if view.leader != self.last_leader {
                self.last_leader = view.leader;
                if let Some(leader) = view
                    .leader
                    .filter(|_| self.rng.chance(self.config.fresh_leader_crash_rate))
                {
                    // Half die before their first Ready is sent: the no-op exists only in
                    // their own log, which is Figure 8's state (b).
                    let delay = if self.rng.chance(0.5) {
                        0
                    } else {
                        self.rng.range(1, FRESH_LEADER_WINDOW)
                    };
                    self.doomed = Some((leader, now + delay));
                }
            }
            if let Some((leader, _)) = self.doomed.filter(|&(_, at)| at <= now) {
                self.doomed = None;
                if view.leader == Some(leader) {
                    let downtime = self.downtime();
                    faults.extend(self.crash(now, Some(leader), &view.up, downtime));
                }
            }
            if self.rng.chance(self.config.crash_rate) {
                let leader = view.leader.filter(|_| self.rng.chance(0.5));
                let downtime = self.downtime();
                faults.extend(self.crash(now, leader, &view.up, downtime));
            }
            for _ in &view.candidates {
                if self.rng.chance(self.config.election_crash_rate) {
                    let voters: Vec<NodeId> = view
                        .up
                        .iter()
                        .copied()
                        .filter(|n| !view.candidates.contains(n))
                        .collect();
                    let downtime = self.rng.range(1, BLIP_MAX);
                    faults.extend(self.crash(now, None, &voters, downtime));
                }
            }
        }

        if self.config.partitions && self.heal_at.is_none() && self.rng.chance(self.config.partition_rate) {
            let groups = self.split(view.leader);
            self.heal_at = Some(
                now + self
                    .rng
                    .range(self.config.min_partition, self.config.max_partition),
            );
            faults.push(Fault::Partition(groups));
        }
        faults
    }

    /// Half blips that restart within an election timeout, half long outages.
    fn downtime(&mut self) -> u64 {
        if self.rng.chance(0.5) {
            self.rng.range(1, BLIP_MAX)
        } else {
            self.rng.range(self.config.min_downtime, self.config.max_downtime)
        }
    }

    /// Crashes `target`, or a random node of `pool` if there is no target, unless that would
    /// take down a majority.
    fn crash(&mut self, now: u64, target: Option<NodeId>, pool: &[NodeId], downtime: u64) -> Option<Fault> {
        let minority = ((self.nodes - 1) / 2) as usize;
        let pool: Vec<NodeId> = pool
            .iter()
            .copied()
            .filter(|n| !self.down.contains_key(n))
            .collect();
        if self.down.len() >= minority || pool.is_empty() {
            return None;
        }
        let node = target
            .filter(|t| pool.contains(t))
            .unwrap_or_else(|| *self.rng.pick(&pool));
        self.down.insert(node, now + downtime);
        Some(Fault::Crash(node))
    }

    fn split(&mut self, leader: Option<NodeId>) -> Vec<Vec<NodeId>> {
        let mut nodes: Vec<NodeId> = (1..=self.nodes).collect();
        let minority = (self.nodes - 1) / 2;
        let (mut a, mut b): (Vec<NodeId>, Vec<NodeId>) = match (leader, self.rng.below(3)) {
            (Some(leader), 0) => nodes.iter().partition(|&&n| n == leader),
            (Some(leader), 1) if minority >= 1 => {
                // The leader plus up to minority-1 followers: a side that can never commit.
                nodes.retain(|&n| n != leader);
                self.rng.shuffle(&mut nodes);
                let extra = self.rng.below(minority) as usize;
                let mut side = vec![leader];
                side.extend(nodes.drain(..extra));
                (side, nodes)
            }
            _ => {
                self.rng.shuffle(&mut nodes);
                let cut = self.rng.range(1, self.nodes - 1) as usize;
                let rest = nodes.split_off(cut);
                (nodes, rest)
            }
        };
        a.sort_unstable();
        b.sort_unstable();
        let mut groups = vec![a, b];
        groups.sort();
        groups
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(up: &[NodeId], leader: Option<NodeId>) -> View {
        View {
            up: up.to_vec(),
            leader,
            candidates: Vec::new(),
        }
    }

    #[test]
    fn never_crashes_a_majority_and_always_restarts() {
        let config = FaultConfig {
            crash_rate: 1.0,
            ..Default::default()
        };
        let mut nemesis = Nemesis::new(config, 5, 10_000, Rng::new(1));
        let mut down = std::collections::BTreeSet::new();
        let mut crashes = 0;
        for now in 0..10_000 {
            let up: Vec<NodeId> = (1..=5).filter(|n| !down.contains(n)).collect();
            for fault in nemesis.step(now, &view(&up, up.first().copied())) {
                match fault {
                    Fault::Crash(n) => {
                        assert!(down.insert(n), "crashed a node that was already down");
                        crashes += 1;
                    }
                    Fault::Restart(n) => assert!(down.remove(&n)),
                    Fault::Partition(_) | Fault::Heal => {}
                }
                assert!(down.len() <= 2);
            }
        }
        assert!(crashes > 100);
        assert!(down.is_empty(), "everything restarts by quiescence");
    }

    #[test]
    fn quiescence_heals_everything_and_stops_faults() {
        let config = FaultConfig {
            crash_rate: 1.0,
            partition_rate: 1.0,
            ..Default::default()
        };
        let mut nemesis = Nemesis::new(config, 5, 1000, Rng::new(2));
        let mut faults = Vec::new();
        for now in 0..850 {
            faults.extend(nemesis.step(now, &view(&[1, 2, 3, 4, 5], Some(1))));
        }
        assert!(!faults.is_empty());
        let at_quiescence = nemesis.step(850, &view(&[1, 2, 3, 4, 5], Some(1)));
        assert!(at_quiescence
            .iter()
            .all(|f| matches!(f, Fault::Restart(_) | Fault::Heal)));
        assert!(at_quiescence.contains(&Fault::Heal));
        for now in 851..1000 {
            assert!(nemesis.step(now, &view(&[1, 2, 3, 4, 5], Some(1))).is_empty());
        }
    }

    #[test]
    fn partitions_cover_every_node_exactly_once() {
        let mut nemesis = Nemesis::new(FaultConfig::default(), 5, 1000, Rng::new(3));
        let mut isolated_leader = false;
        for i in 0..300 {
            let groups = nemesis.split((i % 2 == 0).then_some(3));
            assert_eq!(groups.len(), 2);
            assert!(groups.iter().all(|g| !g.is_empty()));
            let mut all: Vec<NodeId> = groups.concat();
            all.sort_unstable();
            assert_eq!(all, vec![1, 2, 3, 4, 5]);
            isolated_leader |= groups.contains(&vec![3]);
        }
        assert!(isolated_leader);
    }

    #[test]
    fn same_seed_same_faults() {
        let run = |seed| {
            let mut nemesis = Nemesis::new(FaultConfig::default(), 5, 3000, Rng::new(seed));
            (0..3000)
                .flat_map(|now| nemesis.step(now, &view(&[1, 2, 3, 4, 5], Some(2))))
                .collect::<Vec<_>>()
        };
        assert_eq!(run(4), run(4));
        assert_ne!(run(4), run(5));
    }
}
