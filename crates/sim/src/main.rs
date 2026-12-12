//! `swarm-sim`: run, trace and hunt simulation seeds from the command line.

use std::io::{IsTerminal, Write};
use std::ops::Range;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use clap::{Args, Parser, Subcommand, ValueEnum};
use swarm_checker::CheckResult;
use swarm_raft::Bugs;
use swarm_sim::{SimConfig, SimReport, Simulation, Stats};

#[derive(Parser)]
#[command(
    name = "swarm-sim",
    version,
    about = "Deterministic simulation testing for the swarm Raft KV store"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a range of seeds in parallel and report every failure with its repro command.
    Run {
        /// Half-open seed range, e.g. `0..10000`.
        #[arg(long, default_value = "0..1000", value_parser = parse_seeds)]
        seeds: Range<u64>,
        #[command(flatten)]
        sim: SimArgs,
        #[command(flatten)]
        threads: ThreadArgs,
    },
    /// Run one seed with tracing and write its JSON trace (see docs/trace-format.md).
    Trace {
        #[arg(long)]
        seed: u64,
        #[command(flatten)]
        sim: SimArgs,
        #[arg(long)]
        out: PathBuf,
    },
    /// Search seeds from 0 until one fails, then write that seed's trace.
    Hunt {
        #[arg(long, default_value_t = 10_000)]
        max_seeds: u64,
        #[command(flatten)]
        sim: SimArgs,
        #[command(flatten)]
        threads: ThreadArgs,
        #[arg(long)]
        out: PathBuf,
    },
}

#[derive(Args, Clone, Copy)]
struct SimArgs {
    /// Inject a known Raft bug.
    #[arg(long)]
    bug: Option<Bug>,
    /// Ticks per run.
    #[arg(long)]
    ticks: Option<u64>,
}

#[derive(Args)]
struct ThreadArgs {
    /// Worker threads (default: all cores).
    #[arg(long)]
    threads: Option<usize>,
}

#[derive(ValueEnum, Clone, Copy)]
enum Bug {
    /// Commit previous-term entries by counting replicas (Raft paper, Figure 8).
    Figure8,
    /// Grant votes without the log up-to-date check.
    StaleVote,
    /// Forget `voted_for` across restarts.
    ForgetVote,
}

impl SimArgs {
    fn config(self, seed: u64) -> SimConfig {
        let mut config = SimConfig {
            seed,
            ..SimConfig::default()
        };
        config.ticks = self.ticks.unwrap_or(config.ticks);
        config.bugs = match self.bug {
            None => Bugs::default(),
            Some(Bug::Figure8) => Bugs {
                commit_previous_term: true,
                ..Bugs::default()
            },
            Some(Bug::StaleVote) => Bugs {
                skip_log_up_to_date_check: true,
                ..Bugs::default()
            },
            Some(Bug::ForgetVote) => Bugs {
                forget_vote_on_restart: true,
                ..Bugs::default()
            },
        };
        config
    }

    /// The command that replays `seed` with a trace.
    fn repro(self, seed: u64) -> String {
        let mut cmd = format!("swarm-sim trace --seed {seed}");
        if let Some(bug) = self.bug {
            cmd += &format!(
                " --bug {}",
                bug.to_possible_value().expect("no skipped variants").get_name()
            );
        }
        if let Some(ticks) = self.ticks {
            cmd += &format!(" --ticks {ticks}");
        }
        cmd + &format!(" --out seed{seed}.trace.json")
    }
}

impl ThreadArgs {
    fn count(&self) -> usize {
        self.threads
            .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
            .max(1)
    }
}

fn parse_seeds(s: &str) -> Result<Range<u64>, String> {
    let (lo, hi) = s.split_once("..").ok_or("expected START..END")?;
    let lo: u64 = lo.parse().map_err(|e| format!("bad start: {e}"))?;
    let hi: u64 = hi.parse().map_err(|e| format!("bad end: {e}"))?;
    if lo >= hi {
        return Err("empty range".into());
    }
    Ok(lo..hi)
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Run { seeds, sim, threads } => run(seeds, sim, threads.count()),
        Command::Trace { seed, sim, out } => trace(seed, sim, &out),
        Command::Hunt {
            max_seeds,
            sim,
            threads,
            out,
        } => hunt(max_seeds, sim, threads.count(), &out),
    }
}

fn run(seeds: Range<u64>, sim: SimArgs, threads: usize) -> ExitCode {
    let started = Instant::now();
    let reports = sweep(seeds.clone(), sim, threads, false);
    let elapsed = started.elapsed();

    let mut stats = Stats::default();
    for report in &reports {
        stats.add(&report.stats);
    }
    let count = |f: fn(&CheckResult) -> bool| reports.iter().filter(|r| f(&r.linearizability)).count();
    println!(
        "{} seeds ({}..{}) in {:.2}s on {threads} threads: {:.0} seeds/s",
        reports.len(),
        seeds.start,
        seeds.end,
        elapsed.as_secs_f64(),
        reports.len() as f64 / elapsed.as_secs_f64()
    );
    print_stats(&stats);
    println!(
        "linearizability: {} linearizable, {} not linearizable, {} unknown (check timed out)",
        count(|c| matches!(c, CheckResult::Linearizable)),
        count(|c| matches!(c, CheckResult::NotLinearizable { .. })),
        count(|c| matches!(c, CheckResult::Unknown)),
    );

    let failures: Vec<&SimReport> = reports.iter().filter(|r| r.failed()).collect();
    if failures.is_empty() {
        println!("no failures");
        return ExitCode::SUCCESS;
    }
    println!("{} failing seeds:", failures.len());
    for report in failures {
        println!("  seed {}: {}", report.seed, describe_failure(report));
        println!("    {}", sim.repro(report.seed));
    }
    ExitCode::FAILURE
}

fn trace(seed: u64, sim: SimArgs, out: &PathBuf) -> ExitCode {
    let Some(report) = write_trace(seed, sim, out) else {
        return ExitCode::FAILURE;
    };
    if report.failed() {
        println!("FAILED: {}", describe_failure(&report));
        ExitCode::FAILURE
    } else {
        println!(
            "ok: no invariant violations, history linearizable: {:?}",
            report.linearizability
        );
        ExitCode::SUCCESS
    }
}

/// Runs `seed` with tracing and writes the trace to `out`. `None` if the file can't be written.
fn write_trace(seed: u64, sim: SimArgs, out: &PathBuf) -> Option<SimReport> {
    let report = Simulation::new(SimConfig {
        trace: true,
        ..sim.config(seed)
    })
    .run();
    let trace = report.trace.as_ref().expect("tracing was on");
    if let Err(e) = std::fs::write(out, trace.to_json()) {
        eprintln!("cannot write {}: {e}", out.display());
        return None;
    }
    println!(
        "seed {seed}: {} events written to {}",
        trace.events.len(),
        out.display()
    );
    print_stats(&report.stats);
    Some(report)
}

fn hunt(max_seeds: u64, sim: SimArgs, threads: usize, out: &PathBuf) -> ExitCode {
    let started = Instant::now();
    let reports = sweep(0..max_seeds, sim, threads, true);
    let Some(failure) = reports.iter().find(|r| r.failed()) else {
        println!(
            "no failure in {max_seeds} seeds ({:.2}s)",
            started.elapsed().as_secs_f64()
        );
        return ExitCode::FAILURE;
    };
    println!(
        "seed {} fails ({} seeds searched, {:.2}s): {}",
        failure.seed,
        failure.seed + 1,
        started.elapsed().as_secs_f64(),
        describe_failure(failure)
    );
    let Some(report) = write_trace(failure.seed, sim, out) else {
        return ExitCode::FAILURE;
    };
    println!("FAILED: {}", describe_failure(&report));
    println!("replay: {}", sim.repro(failure.seed));
    ExitCode::SUCCESS
}

/// Runs every seed of `seeds` on `threads` workers and returns the reports sorted by seed.
///
/// With `stop_at_first`, workers stop taking new seeds once a failure is found. Seeds are
/// taken in increasing order, so every seed below a failing one has been started and the
/// lowest failing seed in the result is the lowest one overall, however threads interleave.
fn sweep(seeds: Range<u64>, sim: SimArgs, threads: usize, stop_at_first: bool) -> Vec<SimReport> {
    let next = AtomicU64::new(seeds.start);
    let first_failure = AtomicU64::new(u64::MAX);
    let done = AtomicU64::new(0);
    let failures = AtomicU64::new(0);
    let reports = Mutex::new(Vec::new());
    let total = seeds.end - seeds.start;
    let started = Instant::now();

    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds.end || (stop_at_first && seed > first_failure.load(Ordering::Relaxed)) {
                        break;
                    }
                    let report = Simulation::new(sim.config(seed)).run();
                    if report.failed() {
                        failures.fetch_add(1, Ordering::Relaxed);
                        first_failure.fetch_min(seed, Ordering::Relaxed);
                    }
                    reports.lock().expect("no worker panicked").push(report);
                    done.fetch_add(1, Ordering::Relaxed);
                })
            })
            .collect();

        let progress = std::io::stderr().is_terminal();
        while !workers.iter().all(|w| w.is_finished()) {
            std::thread::sleep(Duration::from_millis(100));
            if progress {
                let done = done.load(Ordering::Relaxed);
                let rate = done as f64 / started.elapsed().as_secs_f64();
                let failing = failures.load(Ordering::Relaxed);
                eprint!("\r  {done}/{total} seeds  {rate:.0} seeds/s  {failing} failing ");
                let _ = std::io::stderr().flush();
            }
        }
        if progress {
            eprint!("\r{:60}\r", "");
        }
    });

    let mut reports = reports.into_inner().expect("no worker panicked");
    reports.sort_by_key(|r| r.seed);
    reports
}

fn describe_failure(report: &SimReport) -> String {
    if let Some(v) = report.violations.first() {
        return format!("{} at t={}: {}", v.invariant, v.t, v.detail);
    }
    match &report.linearizability {
        CheckResult::NotLinearizable { partition, .. } => {
            format!(
                "history not linearizable ({} operations on the failing key)",
                partition.len()
            )
        }
        _ => "ok".into(),
    }
}

fn print_stats(s: &Stats) {
    println!(
        "ops: {} ok, {} indeterminate | elections: {} (leaders elected {}) | crashes: {} | partitions: {} | messages: {} sent, {} dropped",
        s.ops_ok, s.ops_indeterminate, s.elections, s.leader_changes, s.crashes, s.partitions, s.messages_sent, s.messages_dropped
    );
}
