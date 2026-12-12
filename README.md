<img src="assets/icon.svg" width="64" height="64" alt="">

# SWARM

**A Raft-replicated key-value store in Rust that tries to break itself, millions of times, and proves when it fails.**

SWARM implements the Raft consensus algorithm as a pure, deterministic state machine, then tests
it the way FoundationDB and TigerBeetle test theirs: a whole 5-node cluster runs inside one process
on simulated time and a simulated network, where a single 64-bit seed decides every message delay,
drop, duplicate, partition, crash and client request. Every run is checked for Raft's safety
properties and for **linearizability** of everything clients observed. Any failure replays
bit-for-bit from its seed, and can be watched step by step in the browser.

**Live demo: [swarm-raft.vercel.app](https://swarm-raft.vercel.app)**, or jump straight to
[the moment a stale vote corrupts the log](https://swarm-raft.vercel.app/#trace=stale-vote.trace.json&t=2124)
and [the Figure 8 bug](https://swarm-raft.vercel.app/#trace=figure8.trace.json&t=1652).

<p align="center"><img src="docs/screenshot.png" alt="The SWARM visualizer replaying a seed where an injected bug corrupts the log and the checker proves clients observed it" width="900"></p>

## Results

10,000 seeds of a 5-node cluster with 3 clients, 3,000 ticks each, on a laptop (10 threads):

| | |
|---|---|
| Wall time | 28 s (≈360 seeds/s) |
| Client operations checked | 2.7 million completed, 66k indeterminate (timed out) |
| Faults injected | 1.5 million crashes, 72k network partitions, 11 million dropped messages |
| Safety violations | **0** |
| Linearizability | **10,000 / 10,000 histories linearizable** |

The simulator is only as good as the bugs it finds, so the Raft core has three switches that each
break one safety rule from the paper. `swarm-sim hunt` searches seeds until one fails:

| Injected bug | Raft rule broken | First failing seed | Caught by |
|---|---|---|---|
| `figure8` | Leaders commit earlier-term entries by counting replicas (§5.4.2, Figure 8) | 562 | state machine safety: two nodes commit different entries at index 94 |
| `stale-vote` | Voters skip the "candidate's log is up to date" check (§5.4.1) | 0 | log matching, then **linearizability**: clients read overwritten data |
| `forget-vote` | `voted_for` is not persisted across restarts (§5.2) | 36 | election safety: two leaders in term 26 |

The two layers catch different things. A stale vote produces client-visible anomalies in 83% of
failing seeds. The Figure 8 bug never does in 20,000 seeds: the entries it corrupts always belong to
requests whose leader crashed before replying, and exactly-once retries hide the damage. Only the
internal invariant check catches it.

## How it works

```mermaid
flowchart LR
    subgraph core["Deterministic core (no I/O, no clocks, no threads)"]
        raft["swarm-raft<br/>Raft state machine"]
        kv["swarm-kv<br/>KV store + client sessions"]
        kv --> raft
    end
    subgraph test["Testing"]
        sim["swarm-sim<br/>seeded network, nemesis,<br/>invariants, traces"]
        checker["swarm-checker<br/>linearizability"]
        web["web/<br/>trace visualizer"]
        sim --> checker
        sim -- "trace.json" --> web
    end
    subgraph prod["Production"]
        node["swarm-node<br/>tokio + TCP + fsync'd journal"]
        cli["swarm-cli<br/>client + benchmark"]
        cli -- TCP --> node
    end
    sim --> kv
    node --> kv
```

**Sans-IO Raft.** `swarm_raft::Raft` never touches a socket or a clock. It takes three inputs
(`tick`, `step(message)`, `propose(command)`) and returns its outputs (messages to send, newly
committed entries) from `take_ready()`. Given the same seed and inputs it produces the same outputs.
That one decision is what makes everything else possible: the simulator and the real TCP server
drive the exact same code.

**Deterministic simulation** (`crates/sim`). Each tick runs in a fixed order: deliver due messages,
tick live nodes, inject faults, let clients act, drain every node's outputs into the network.
The nemesis crashes and restarts nodes (keeping only what Raft persisted), partitions the network,
targets freshly elected leaders and nodes mid-election, and stops in the last 15% of the run so the
cluster must heal. After every node drain the simulator checks:

- **election safety**: at most one leader per term, over the whole run;
- **state machine safety**: no two nodes ever commit different entries at the same index;
- **log matching**: no node rewrites its own committed prefix;
- **convergence**: at the end, live replicas with the same applied index hold identical data.

**Linearizability checking** (`crates/checker`). Clients record when each operation started, when
it returned and what it observed. The checker searches for a total order that respects real time
and is legal for a sequential key-value store (Wing & Gong with Lowe's memoization, as in Porcupine
and Knossos). Histories are split per key (P-compositionality). Operations whose client timed out may
take effect at any point after they started, or never. A 5,000-operation history checks in about 5 ms.

**Exactly-once semantics** (`crates/kv`). Clients tag each request with `(client_id, seq)` and retry
with the same pair after timeouts or leader changes. The replicated state machine remembers the
last applied sequence per client, so a retried command whose first attempt did commit is never
applied twice. Reads also go through the log, so every operation is linearizable.

**Production node** (`crates/node`). A tokio event loop owns the `KvServer` (no locks around Raft),
batches every queued input into one step (group commit), appends state changes to an fsync'd
journal, and only then sends messages: Raft requires votes and log entries to be durable before
anyone learns about them. Torn journal tails are dropped on restart; corruption refuses to start.

## Try it

Requires Rust (stable) and Node 22 for the visualizer.

```sh
# Run 10,000 random fault-injection simulations
cargo run --release -p swarm-sim -- run --seeds 0..10000

# Inject the Figure 8 bug and let the simulator find it
cargo run --release -p swarm-sim -- hunt --bug figure8 --out figure8.trace.json

# Replay any seed in the browser: drop the file onto the page
cd web && npm install && npm run dev

# Run a real 3-node cluster on localhost
scripts/cluster.sh
target/release/swarm-cli --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 put x 42
target/release/swarm-cli --cluster 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 bench --ops 20000 --concurrency 64
scripts/cluster.sh stop
```

The visualizer opens any bundled trace at any moment with `#trace=<file>&t=<tick>`, for example
`#trace=stale-vote.trace.json&t=2124`.

## Performance

A 3-node cluster on one MacBook (release build, 64 concurrent clients, 50% reads):
**≈1,400 ops/s, p50 45 ms, p99 65 ms**, with every write durable before it is acknowledged.

The bottleneck is the disk, not the code. On macOS a real durability barrier (`F_FULLFSYNC`) costs
about 4 ms on its own and about 10 ms when three nodes share one SSD, and a write needs a leader
fsync followed by a follower fsync. With fsync disabled as an experiment, the same cluster does
≈20,000 ops/s at p50 3 ms, so networking, Raft and the state machine account for well under a tenth
of the latency. Group commit is already in place (12–40 requests share each fsync under load).

## Testing

113 Rust tests plus 29 TypeScript tests, all run in CI along with a 500-seed simulation:

- hand-built message scenarios for every Raft rule, including the Figure 8 schedule;
- regression tests from an adversarial review (an election-timer livelock where a stale node kept
  the cluster leaderless, and malformed peer messages that could panic a node);
- seeded chaos tests of the core alone, and end-to-end simulator tests (determinism, healthy seeds,
  each injected bug found within a bounded number of seeds);
- linearizability checker tests, including randomized histories with mutated reads;
- TCP integration tests that kill the leader, restart it from disk and verify catch-up.

## Layout

```
crates/raft      sans-IO Raft: election, replication, commitment, persistence, bug switches
crates/kv        KV state machine, client sessions, KvServer glue
crates/checker   linearizability checker
crates/sim       deterministic simulator and the swarm-sim CLI
crates/node      tokio server, journal, swarm-cli client and benchmark
web/             React + TypeScript trace visualizer
docs/            trace format specification
```

## Scope

Not implemented: snapshots and log compaction, membership changes, pre-vote and check-quorum,
and leader leases for local reads. The journal grows without bound and is replayed in full on start.
The simulator uses `max_batch = 1` so that lagging followers receive old entries one at a time,
which the Figure 8 schedule needs; the TCP node batches 64.

## License

MIT
