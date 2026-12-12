//! Closed-loop load generator: `concurrency` clients, each with one request in flight.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use rand::Rng;
use swarm_kv::Op;

use crate::client::{Client, Options};
use crate::cluster::Cluster;

const KEY_SPACE: u32 = 1000;

pub struct Params {
    pub ops: usize,
    pub concurrency: usize,
    /// Fraction of operations that are reads, in `[0, 1]`.
    pub read_ratio: f64,
}

pub struct Report {
    elapsed: Duration,
    /// Latencies of successful operations, sorted.
    latencies: Vec<Duration>,
    failed: usize,
}

pub async fn run(cluster: Cluster, params: Params) -> Result<Report> {
    let issued = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();

    let workers: Vec<_> = (0..params.concurrency.max(1))
        .map(|_| {
            let issued = Arc::clone(&issued);
            let mut client = Client::new(cluster.clone(), Options::default());
            let (ops, read_ratio) = (params.ops, params.read_ratio);
            tokio::spawn(async move {
                let mut latencies = Vec::new();
                let mut failed = 0;
                while issued.fetch_add(1, Ordering::Relaxed) < ops {
                    let op = random_op(read_ratio);
                    let begun = Instant::now();
                    match client.execute(op).await {
                        Ok(_) => latencies.push(begun.elapsed()),
                        Err(_) => failed += 1,
                    }
                }
                (latencies, failed)
            })
        })
        .collect();

    let mut latencies = Vec::with_capacity(params.ops);
    let mut failed = 0;
    for worker in workers {
        let (worker_latencies, worker_failed) = worker.await?;
        latencies.extend(worker_latencies);
        failed += worker_failed;
    }
    latencies.sort_unstable();
    Ok(Report {
        elapsed: started.elapsed(),
        latencies,
        failed,
    })
}

fn random_op(read_ratio: f64) -> Op {
    let mut rng = rand::thread_rng();
    let key = format!("bench-{}", rng.gen_range(0..KEY_SPACE));
    if rng.gen_bool(read_ratio.clamp(0.0, 1.0)) {
        Op::Get { key }
    } else {
        Op::Put {
            key,
            value: "x".repeat(16),
        }
    }
}

/// Nearest-rank percentile of an ascending slice (`p` in `[0, 100]`).
fn percentile(sorted: &[Duration], p: f64) -> Duration {
    match sorted.len() {
        0 => Duration::ZERO,
        n => sorted[((p / 100.0 * n as f64).ceil() as usize).clamp(1, n) - 1],
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ms = |d: Duration| d.as_secs_f64() * 1000.0;
        let ok = self.latencies.len();
        writeln!(
            f,
            "ops:         {ok} ok, {} failed in {:.2}s",
            self.failed,
            self.elapsed.as_secs_f64()
        )?;
        writeln!(
            f,
            "throughput:  {:.0} ops/s",
            ok as f64 / self.elapsed.as_secs_f64()
        )?;
        write!(
            f,
            "latency ms:  p50 {:.2}  p90 {:.2}  p99 {:.2}  max {:.2}",
            ms(percentile(&self.latencies, 50.0)),
            ms(percentile(&self.latencies, 90.0)),
            ms(percentile(&self.latencies, 99.0)),
            ms(self.latencies.last().copied().unwrap_or_default()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_percentiles() {
        let sorted: Vec<_> = (1..=100).map(Duration::from_millis).collect();
        assert_eq!(percentile(&sorted, 50.0), Duration::from_millis(50));
        assert_eq!(percentile(&sorted, 99.0), Duration::from_millis(99));
        assert_eq!(percentile(&sorted, 100.0), Duration::from_millis(100));
        assert_eq!(percentile(&sorted, 0.0), Duration::from_millis(1));
        assert_eq!(percentile(&[], 50.0), Duration::ZERO);
    }
}
