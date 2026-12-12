//! End-to-end tests: determinism, the trace contract, a clean bill of health for the real
//! Raft, and each injected bug found within a bounded number of seeds.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::Value;
use swarm_checker::CheckResult;
use swarm_raft::Bugs;
use swarm_sim::{SimConfig, SimReport, Simulation};

fn traced(seed: u64) -> String {
    let report = Simulation::new(SimConfig {
        seed,
        trace: true,
        ..SimConfig::default()
    })
    .run();
    report.trace.expect("tracing on").to_json()
}

/// Runs `seeds` across all cores, returning reports in seed order.
fn run_seeds(seeds: std::ops::Range<u64>, bugs: Bugs) -> Vec<SimReport> {
    let next = Mutex::new(seeds.clone());
    let reports = Mutex::new(Vec::new());
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                while let Some(seed) = next.lock().unwrap().next() {
                    let report = Simulation::new(SimConfig {
                        seed,
                        bugs,
                        ..SimConfig::default()
                    })
                    .run();
                    reports.lock().unwrap().push(report);
                }
            });
        }
    });
    let mut reports = reports.into_inner().unwrap();
    reports.sort_by_key(|r| r.seed);
    reports
}

/// The lowest failing seed below `max`, searched in chunks so the search stops early.
fn first_failure(bugs: Bugs, max: u64) -> Option<SimReport> {
    (0..max).step_by(50).find_map(|start| {
        run_seeds(start..(start + 50).min(max), bugs)
            .into_iter()
            .find(SimReport::failed)
    })
}

#[test]
fn same_seed_same_trace_bytes() {
    let a = traced(7);
    assert_eq!(a, traced(7));
    assert_ne!(a, traced(8));
}

#[test]
fn trace_follows_the_format() {
    // A buggy seed, so the trace also contains a violation.
    let bugs = Bugs {
        forget_vote_on_restart: true,
        ..Bugs::default()
    };
    let failing = first_failure(bugs, 500).expect("forget-vote is found within 500 seeds");
    let config = SimConfig {
        seed: failing.seed,
        bugs,
        trace: true,
        ..SimConfig::default()
    };
    let trace: Value = serde_json::from_str(&Simulation::new(config).run().trace.unwrap().to_json()).unwrap();

    assert_eq!(trace["version"], 1);
    assert_eq!(trace["config"]["nodes"].as_array().unwrap().len(), 5);
    assert_eq!(trace["config"]["bugs"]["forget_vote_on_restart"], true);

    let mut sends: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut last_t = 0;
    let mut violations = Vec::new();
    let mut kinds = BTreeMap::new();
    for event in trace["events"].as_array().unwrap() {
        let t = event["t"].as_u64().unwrap();
        assert!(t >= last_t, "events sorted by t");
        last_t = t;
        let kind = event["kind"].as_str().unwrap();
        *kinds.entry(kind.to_owned()).or_insert(0) += 1;
        let id = event["id"].as_u64();
        match kind {
            "send" => {
                let deliver_at = event["deliver_at"].as_u64().unwrap();
                assert!(deliver_at > t);
                assert!(event["msg"]["type"].is_string());
                assert!(
                    sends.insert(id.unwrap(), (t, deliver_at)).is_none(),
                    "unique message ids"
                );
            }
            "deliver" => assert_eq!(sends[&id.unwrap()].1, t, "delivered at deliver_at"),
            "drop" => {
                let (sent, deliver_at) = sends[&id.unwrap()];
                match event["reason"].as_str().unwrap() {
                    "random" => assert_eq!(t, sent),
                    "partition" | "crashed" => assert_eq!(t, deliver_at),
                    other => panic!("bad drop reason {other}"),
                }
            }
            "violation" => violations.push((t, event["invariant"].clone(), event["detail"].clone())),
            "role" | "log" | "commit" | "crash" | "restart" | "partition" | "heal" | "invoke"
            | "complete" | "timeout" => {}
            other => panic!("unknown event kind {other}"),
        }
        if kind == "send" && event["msg"]["type"] == "AppendEntries" {
            for entry in event["msg"]["entries"].as_array().unwrap() {
                assert!(entry["label"].is_string() && entry.get("data").is_none());
            }
        }
    }
    for kind in [
        "send", "deliver", "drop", "role", "log", "commit", "crash", "restart", "invoke", "complete",
    ] {
        assert!(kinds.contains_key(kind), "trace has {kind} events");
    }

    let reported: Vec<_> = trace["result"]["invariant_violations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| {
            (
                v["t"].as_u64().unwrap(),
                v["invariant"].clone(),
                v["detail"].clone(),
            )
        })
        .collect();
    assert!(!reported.is_empty());
    assert_eq!(reported, violations, "result mirrors the violation events");

    let history = trace["history"].as_array().unwrap();
    assert!(!history.is_empty());
    for (i, op) in history.iter().enumerate() {
        assert_eq!(op["id"].as_u64().unwrap(), i as u64);
        assert_eq!(
            op["ret"].is_null(),
            op["result"].is_null(),
            "indeterminate ops have neither"
        );
    }
}

#[test]
fn correct_raft_passes_hundreds_of_seeds() {
    let reports = run_seeds(0..300, Bugs::default());
    for report in &reports {
        assert!(
            report.violations.is_empty(),
            "seed {}: {:?}",
            report.seed,
            report.violations
        );
        assert_eq!(
            report.linearizability,
            CheckResult::Linearizable,
            "seed {}",
            report.seed
        );
        assert!(
            report.stats.ops_ok > 50,
            "seed {}: the cluster makes progress",
            report.seed
        );
    }
    let crashes: u64 = reports.iter().map(|r| r.stats.crashes).sum();
    let partitions: u64 = reports.iter().map(|r| r.stats.partitions).sum();
    assert!(crashes > 0 && partitions > 0, "faults were actually injected");
}

#[test]
fn finds_figure8_bug() {
    let bugs = Bugs {
        commit_previous_term: true,
        ..Bugs::default()
    };
    let report = first_failure(bugs, 2000).expect("Figure 8 bug found within 2000 seeds");
    assert_eq!(
        report.violations[0].invariant, "state_machine_safety",
        "{:?}",
        report.violations
    );
}

#[test]
fn finds_stale_vote_bug() {
    let bugs = Bugs {
        skip_log_up_to_date_check: true,
        ..Bugs::default()
    };
    let report = first_failure(bugs, 200).expect("stale-vote bug found within 200 seeds");
    // A leader elected with a stale log overwrites committed entries.
    let invariant = report.violations[0].invariant;
    assert!(
        ["log_matching", "state_machine_safety"].contains(&invariant),
        "{:?}",
        report.violations
    );
}

#[test]
fn finds_forget_vote_bug() {
    let bugs = Bugs {
        forget_vote_on_restart: true,
        ..Bugs::default()
    };
    let report = first_failure(bugs, 500).expect("forget-vote bug found within 500 seeds");
    assert_eq!(
        report.violations[0].invariant, "election_safety",
        "{:?}",
        report.violations
    );
}
