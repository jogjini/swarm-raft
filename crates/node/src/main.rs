//! `swarm-node`: one member of a SWARM cluster.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use swarm_node::cluster::{parse_cluster, Cluster};
use swarm_node::node::{self, NodeOptions};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// This node's id; must appear in `--cluster`.
    #[arg(long)]
    id: u64,
    /// All members as `id=host:port`, comma separated. The node listens on its own address.
    #[arg(long, value_parser = parse_cluster)]
    cluster: Cluster,
    /// Directory for the node's durable state.
    #[arg(long, default_value = "./data")]
    data_dir: PathBuf,
    /// Length of one logical Raft tick in milliseconds.
    #[arg(long, default_value_t = 10)]
    tick_ms: u64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with_writer(std::io::stderr)
        .init();

    let addr = *args
        .cluster
        .get(&args.id)
        .with_context(|| format!("--id {} is not in --cluster", args.id))?;
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding {addr}"))?;
    let options = NodeOptions {
        id: args.id,
        cluster: args.cluster,
        data_dir: args.data_dir,
        tick: Duration::from_millis(args.tick_ms),
    };
    node::run(options, listener, shutdown_signal()).await
}

/// Resolves on Ctrl-C, or on SIGTERM where available (what `scripts/cluster.sh stop` sends).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutting down");
}
