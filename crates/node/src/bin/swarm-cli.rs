//! `swarm-cli`: command-line client and load generator for a SWARM cluster.

use anyhow::Result;
use clap::{Parser, Subcommand};
use swarm_kv::{Op, OpResult};
use swarm_node::bench::{self, Params};
use swarm_node::client::{Client, Options};
use swarm_node::cluster::{parse_cluster, Cluster};

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// Cluster members, e.g. `127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003` (ids are
    /// positions, or write `id=addr` explicitly).
    #[arg(long, value_parser = parse_cluster)]
    cluster: Cluster,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Get {
        key: String,
    },
    Put {
        key: String,
        value: String,
    },
    Append {
        key: String,
        value: String,
    },
    /// Compare-and-swap; use `-` as EXPECTED to require that the key is absent.
    Cas {
        key: String,
        expected: String,
        new: String,
    },
    /// Measure throughput and latency under concurrent load.
    Bench {
        #[arg(long, default_value_t = 20_000)]
        ops: usize,
        #[arg(long, default_value_t = 64)]
        concurrency: usize,
        /// Fraction of operations that are reads.
        #[arg(long, default_value_t = 0.5)]
        read_ratio: f64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let Args { cluster, command } = Args::parse();
    let op = match command {
        Command::Get { key } => Op::Get { key },
        Command::Put { key, value } => Op::Put { key, value },
        Command::Append { key, value } => Op::Append { key, value },
        Command::Cas { key, expected, new } => Op::Cas {
            key,
            expected: (expected != "-").then_some(expected),
            new,
        },
        Command::Bench {
            ops,
            concurrency,
            read_ratio,
        } => {
            println!(
                "{}",
                bench::run(
                    cluster,
                    Params {
                        ops,
                        concurrency,
                        read_ratio
                    }
                )
                .await?
            );
            return Ok(());
        }
    };

    match Client::new(cluster, Options::default()).execute(op).await? {
        OpResult::Value { value: Some(value) } => println!("{value}"),
        OpResult::Value { value: None } => println!("(nil)"),
        OpResult::Ok => println!("OK"),
        OpResult::Cas { swapped: true } => println!("swapped"),
        OpResult::Cas { swapped: false } => println!("not swapped"),
    }
    Ok(())
}
