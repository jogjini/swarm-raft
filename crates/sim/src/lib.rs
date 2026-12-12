//! Deterministic simulation testing for swarm.
//!
//! One `u64` seed fully determines a run: network delays, losses, duplicates and
//! partitions, node crashes and restarts, every node's election timer and the client
//! workload. The real [`swarm_kv::KvServer`] / [`swarm_raft::Raft`] code runs unmodified
//! (it is sans-IO), so any failure the simulator finds replays bit-for-bit from its seed,
//! and thousands of seeds run in seconds.
//!
//! ```no_run
//! use swarm_sim::{SimConfig, Simulation};
//!
//! let report = Simulation::new(SimConfig { seed: 42, ..SimConfig::default() }).run();
//! assert!(!report.failed(), "{:?}", report.violations);
//! ```
//!
//! Modules: [`rng`] (the only source of randomness), [`network`], [`nemesis`] (faults),
//! [`client`] (workload and retries), [`invariants`], [`trace`] (the JSON trace format of
//! `docs/trace-format.md`) and [`sim`] (the tick loop that ties them together).

pub mod client;
pub mod invariants;
pub mod nemesis;
pub mod network;
pub mod rng;
pub mod sim;
pub mod trace;

pub use invariants::Violation;
pub use nemesis::FaultConfig;
pub use network::NetworkConfig;
pub use sim::{RaftTiming, SimConfig, SimReport, Simulation, Stats};
pub use trace::Trace;
