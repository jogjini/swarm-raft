//! The networked SWARM node: the sans-IO Raft/KV core driven by tokio over TCP.
//!
//! * [`protocol`]: length-prefixed JSON framing shared by peers and clients.
//! * [`node`]: runs one node; [`event_loop`] is the single task that owns the state machine.
//! * [`client`] and [`bench`]: the client library and load generator behind `swarm-cli`.

pub mod bench;
pub mod client;
pub mod cluster;
mod connection;
mod event_loop;
pub mod node;
mod peer;
pub mod protocol;
pub mod storage;
