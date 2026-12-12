import { describe, expect, it } from "vitest";
import healthyMock from "../../public/traces/healthy.trace.json";
import violationMock from "../../public/traces/stale-vote.trace.json";
import { parseTrace } from "./load";
import {
  arePartitioned,
  createReplayIndex,
  DROP_FADE_TICKS,
  eventsNearTick,
  replayFromZero,
  stateAt,
} from "./replay";
import type { Trace, TraceEvent } from "./types";

function makeTrace(events: TraceEvent[], overrides?: Partial<Trace>): Trace {
  return {
    version: 1,
    seed: 7,
    config: {
      nodes: ["n1", "n2", "n3", "n4", "n5"],
      clients: ["c1", "c2"],
      ticks: 100,
      bugs: {
        commit_previous_term: false,
        skip_log_up_to_date_check: false,
        forget_vote_on_restart: false,
      },
      network: { min_delay: 1, max_delay: 5, drop_rate: 0.0, dup_rate: 0.0 },
      faults: { crashes: true, partitions: true },
    },
    events,
    history: [],
    result: {
      invariant_violations: [],
      linearizability: { verdict: "linearizable" },
    },
    ...overrides,
  };
}

describe("replay engine", () => {
  it("initializes all configured nodes as Followers at term 0", () => {
    const idx = createReplayIndex(makeTrace([]));
    const s = stateAt(idx, 0);
    expect(Object.keys(s.nodes)).toEqual(["n1", "n2", "n3", "n4", "n5"]);
    for (const id of ["n1", "n2", "n3", "n4", "n5"]) {
      expect(s.nodes[id]).toEqual({
        id,
        role: "Follower",
        term: 0,
        leader: null,
        crashed: false,
        log: [],
        commit_index: 0,
      });
    }
    expect(s.inFlight).toEqual([]);
    expect(s.partitions).toBeNull();
    expect(s.inFlightOps).toEqual([]);
  });

  it("tracks role, term, and leader transitions accurately", () => {
    const trace = makeTrace([
      { t: 5, kind: "role", node: "n1", role: "Candidate", term: 1, leader: null },
      { t: 10, kind: "role", node: "n1", role: "Leader", term: 1, leader: "n1" },
      { t: 12, kind: "role", node: "n2", role: "Follower", term: 1, leader: "n1" },
      { t: 30, kind: "role", node: "n1", role: "Follower", term: 2, leader: "n3" },
    ]);
    const idx = createReplayIndex(trace);

    expect(stateAt(idx, 4).nodes.n1?.role).toBe("Follower");
    expect(stateAt(idx, 5).nodes.n1).toMatchObject({
      role: "Candidate",
      term: 1,
      leader: null,
    });
    expect(stateAt(idx, 10).nodes.n1).toMatchObject({
      role: "Leader",
      term: 1,
      leader: "n1",
    });
    expect(stateAt(idx, 12).nodes.n2).toMatchObject({
      role: "Follower",
      term: 1,
      leader: "n1",
    });
    expect(stateAt(idx, 30).nodes.n1).toMatchObject({
      role: "Follower",
      term: 2,
      leader: "n3",
    });
  });

  it("handles log truncate and append semantics", () => {
    const trace = makeTrace([
      {
        t: 5,
        kind: "log",
        node: "n2",
        truncate_after: 0,
        entries: [
          { index: 1, term: 1, label: "noop" },
          { index: 2, term: 1, label: "put x=1" },
          { index: 3, term: 1, label: "put y=2" },
        ],
      },
      // Conflicting entries from index 2 onwards get truncated and replaced
      {
        t: 15,
        kind: "log",
        node: "n2",
        truncate_after: 1,
        entries: [
          { index: 2, term: 2, label: "noop" },
          { index: 3, term: 2, label: "put x=9" },
        ],
      },
      // Pure truncation with empty append
      {
        t: 25,
        kind: "log",
        node: "n2",
        truncate_after: 2,
        entries: [],
      },
      // Full wipe via truncate_after: 0
      {
        t: 35,
        kind: "log",
        node: "n2",
        truncate_after: 0,
        entries: [{ index: 1, term: 3, label: "noop" }],
      },
    ]);
    const idx = createReplayIndex(trace);

    expect(stateAt(idx, 5).nodes.n2?.log).toEqual([
      { index: 1, term: 1, label: "noop" },
      { index: 2, term: 1, label: "put x=1" },
      { index: 3, term: 1, label: "put y=2" },
    ]);
    expect(stateAt(idx, 15).nodes.n2?.log).toEqual([
      { index: 1, term: 1, label: "noop" },
      { index: 2, term: 2, label: "noop" },
      { index: 3, term: 2, label: "put x=9" },
    ]);
    expect(stateAt(idx, 25).nodes.n2?.log).toEqual([
      { index: 1, term: 1, label: "noop" },
      { index: 2, term: 2, label: "noop" },
    ]);
    expect(stateAt(idx, 35).nodes.n2?.log).toEqual([
      { index: 1, term: 3, label: "noop" },
    ]);
  });

  it("tracks commit index, crash volatile reset, and restart persistence", () => {
    const trace = makeTrace([
      { t: 5, kind: "role", node: "n1", role: "Leader", term: 2, leader: "n1" },
      {
        t: 6,
        kind: "log",
        node: "n1",
        truncate_after: 0,
        entries: [
          { index: 1, term: 2, label: "noop" },
          { index: 2, term: 2, label: "put a=1" },
        ],
      },
      { t: 10, kind: "commit", node: "n1", commit_index: 2 },
      { t: 20, kind: "crash", node: "n1" },
      { t: 40, kind: "restart", node: "n1" },
      { t: 45, kind: "commit", node: "n1", commit_index: 2 },
    ]);
    const idx = createReplayIndex(trace);

    expect(stateAt(idx, 10).nodes.n1).toMatchObject({
      role: "Leader",
      term: 2,
      leader: "n1",
      crashed: false,
      commit_index: 2,
    });

    // Crash resets volatile state (role, leader, commit_index) but preserves persistent term & log
    const crashed = stateAt(idx, 20).nodes.n1!;
    expect(crashed.crashed).toBe(true);
    expect(crashed.role).toBe("Follower");
    expect(crashed.leader).toBeNull();
    expect(crashed.commit_index).toBe(0);
    expect(crashed.term).toBe(2);
    expect(crashed.log).toHaveLength(2);

    // Restart clears crashed flag, still Follower with commit_index 0 and persistent log/term
    const restarted = stateAt(idx, 40).nodes.n1!;
    expect(restarted.crashed).toBe(false);
    expect(restarted.role).toBe("Follower");
    expect(restarted.commit_index).toBe(0);
    expect(restarted.term).toBe(2);
    expect(restarted.log).toHaveLength(2);

    expect(stateAt(idx, 45).nodes.n1?.commit_index).toBe(2);
  });

  it("tracks partitions and heal, and checks node vs client connectivity", () => {
    const trace = makeTrace([
      { t: 10, kind: "partition", groups: [["n1", "n2"], ["n3", "n4", "n5"]] },
      { t: 50, kind: "heal" },
    ]);
    const idx = createReplayIndex(trace);

    expect(stateAt(idx, 9).partitions).toBeNull();
    expect(arePartitioned(stateAt(idx, 9).partitions, "n1", "n3")).toBe(false);

    const partitioned = stateAt(idx, 20).partitions;
    expect(partitioned).toEqual([["n1", "n2"], ["n3", "n4", "n5"]]);
    expect(arePartitioned(partitioned, "n1", "n2")).toBe(false);
    expect(arePartitioned(partitioned, "n1", "n3")).toBe(true);
    expect(arePartitioned(partitioned, "c1", "n3")).toBe(false);

    expect(stateAt(idx, 50).partitions).toBeNull();
  });

  it("tracks in-flight, delivered, and dropped messages accurately", () => {
    const trace = makeTrace([
      {
        t: 10,
        kind: "send",
        id: 1,
        from: "n1",
        to: "n2",
        deliver_at: 15,
        msg: { type: "RequestVote", term: 1, last_log_index: 0, last_log_term: 0 },
      },
      {
        t: 11,
        kind: "send",
        id: 2,
        from: "n1",
        to: "n3",
        deliver_at: 16,
        msg: { type: "RequestVote", term: 1, last_log_index: 0, last_log_term: 0 },
      },
      { t: 13, kind: "drop", id: 2, reason: "random" },
      { t: 15, kind: "deliver", id: 1 },
      // Instant drop on send (e.g. partition drop)
      {
        t: 20,
        kind: "send",
        id: 3,
        from: "n1",
        to: "n4",
        deliver_at: 24,
        msg: {
          type: "AppendEntries",
          term: 1,
          prev_log_index: 0,
          prev_log_term: 0,
          entries: [],
          leader_commit: 0,
        },
      },
      { t: 20, kind: "drop", id: 3, reason: "partition" },
    ]);
    const idx = createReplayIndex(trace);

    expect(stateAt(idx, 9).inFlight).toHaveLength(0);
    expect(stateAt(idx, 10).inFlight.map((m) => m.id)).toEqual([1]);
    expect(stateAt(idx, 12).inFlight.map((m) => m.id)).toEqual([1, 2]);

    // At t=13, msg 2 is dropped: removed from inFlight, present in recentDrops
    const s13 = stateAt(idx, 13);
    expect(s13.inFlight.map((m) => m.id)).toEqual([1]);
    expect(s13.recentDrops).toHaveLength(1);
    expect(s13.recentDrops[0]).toMatchObject({ id: 2, droppedAt: 13, reason: "random" });

    // At t=15, msg 1 is delivered
    const s15 = stateAt(idx, 15);
    expect(s15.inFlight).toHaveLength(0);
    expect(s15.recentDrops.map((d) => d.id)).toEqual([2]);

    // After fade window, drop #2 expires
    const sExpired = stateAt(idx, 13 + DROP_FADE_TICKS);
    expect(sExpired.recentDrops).toHaveLength(0);

    // Same-tick send + drop is not in inFlight, but shows in recentDrops
    const s20 = stateAt(idx, 20);
    expect(s20.inFlight).toHaveLength(0);
    expect(s20.recentDrops.map((d) => d.id)).toEqual([3]);
  });

  it("tracks client operations in flight across invoke, complete, and timeout", () => {
    const trace = makeTrace([
      { t: 5, kind: "invoke", op: 1, client: "c1", request: { op: "put", key: "x", value: "1" } },
      { t: 8, kind: "invoke", op: 2, client: "c2", request: { op: "get", key: "x" } },
      { t: 12, kind: "complete", op: 1, result: { result: "ok" } },
      { t: 20, kind: "timeout", op: 2 },
    ]);
    const idx = createReplayIndex(trace);

    expect(stateAt(idx, 4).inFlightOps).toEqual([]);
    expect(stateAt(idx, 9).inFlightOps.map((o) => o.op)).toEqual([1, 2]);
    expect(stateAt(idx, 12).inFlightOps.map((o) => o.op)).toEqual([2]);
    expect(stateAt(idx, 20).inFlightOps).toEqual([]);
  });

  it("produces identical state via keyframe scrubbing as full replay from 0", () => {
    const events: TraceEvent[] = [];
    let msgId = 1;
    let opId = 1;

    // Build a dense 80-tick scenario exercising every event kind across many keyframes
    for (let t = 1; t <= 80; t++) {
      if (t === 3) {
        events.push({ t, kind: "role", node: "n1", role: "Candidate", term: 1, leader: null });
      }
      if (t === 6) {
        events.push({ t, kind: "role", node: "n1", role: "Leader", term: 1, leader: "n1" });
        events.push({
          t,
          kind: "log",
          node: "n1",
          truncate_after: 0,
          entries: [{ index: 1, term: 1, label: "noop" }],
        });
      }
      if (t % 4 === 0) {
        const id = msgId++;
        const to = `n${(t % 4) + 2}`;
        events.push({
          t,
          kind: "send",
          id,
          from: "n1",
          to,
          deliver_at: t + 3,
          msg: {
            type: "AppendEntries",
            term: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: [],
            leader_commit: Math.min(3, Math.floor(t / 15)),
          },
        });
        if (t % 12 === 0) {
          events.push({ t: t + 1, kind: "drop", id, reason: "random" });
        } else {
          events.push({ t: t + 3, kind: "deliver", id });
        }
      }
      if (t === 15) {
        events.push({
          t,
          kind: "invoke",
          op: opId,
          client: "c1",
          request: { op: "put", key: "k", value: "v1" },
        });
        events.push({
          t,
          kind: "log",
          node: "n1",
          truncate_after: 1,
          entries: [{ index: 2, term: 1, label: "put k=v1" }],
        });
      }
      if (t === 22) {
        events.push({ t, kind: "commit", node: "n1", commit_index: 2 });
        events.push({ t, kind: "complete", op: opId++, result: { result: "ok" } });
      }
      if (t === 30) {
        events.push({ t, kind: "partition", groups: [["n1", "n2"], ["n3", "n4", "n5"]] });
      }
      if (t === 40) {
        events.push({ t, kind: "crash", node: "n1" });
        events.push({ t, kind: "role", node: "n3", role: "Leader", term: 2, leader: "n3" });
      }
      if (t === 55) {
        events.push({ t, kind: "heal" });
        events.push({ t, kind: "restart", node: "n1" });
      }
      if (t === 62) {
        events.push({
          t,
          kind: "log",
          node: "n1",
          truncate_after: 1,
          entries: [{ index: 2, term: 2, label: "put k=v2" }],
        });
        events.push({ t, kind: "commit", node: "n1", commit_index: 2 });
      }
      if (t === 70) {
        events.push({ t, kind: "invoke", op: opId, client: "c2", request: { op: "get", key: "k" } });
      }
      if (t === 75) {
        events.push({ t, kind: "timeout", op: opId++ });
      }
    }

    // Ensure sorted by t
    events.sort((a, b) => a.t - b.t);
    const trace = makeTrace(events);

    // Test with very frequent keyframes (3 and 7) so every scrub crosses boundaries
    for (const interval of [3, 7, 25]) {
      const idx = createReplayIndex(trace, interval);
      expect(idx.keyframes.length).toBeGreaterThan(2);

      // Scrub forward, backward, and jump randomly
      const probeTicks = [
        0, 1, 5, 6, 12, 13, 15, 22, 30, 39, 40, 41, 55, 62, 70, 75, 80, 95,
        62, 13, 40, 0, 79, 25,
      ];
      for (const tick of probeTicks) {
        const fromKeyframe = stateAt(idx, tick);
        const fromZero = replayFromZero(trace, tick);
        expect(fromKeyframe).toEqual(fromZero);
      }
    }
  });

  it("extracts timeline markers and deduplicates violations", () => {
    const trace = makeTrace(
      [
        { t: 10, kind: "role", node: "n1", role: "Leader", term: 1, leader: "n1" },
        { t: 25, kind: "partition", groups: [["n1"], ["n2", "n3", "n4", "n5"]] },
        { t: 30, kind: "violation", invariant: "election_safety", detail: "two leaders" },
        { t: 40, kind: "crash", node: "n1" },
        { t: 50, kind: "heal" },
        { t: 60, kind: "restart", node: "n1" },
      ],
      {
        result: {
          invariant_violations: [
            { t: 30, invariant: "election_safety", detail: "two leaders" },
            { t: 45, invariant: "log_matching", detail: "diverged at idx 4" },
          ],
          linearizability: { verdict: "linearizable" },
        },
      },
    );
    const idx = createReplayIndex(trace);
    expect(idx.markers.map((m) => [m.t, m.kind])).toEqual([
      [10, "election"],
      [25, "partition"],
      [30, "violation"],
      [40, "crash"],
      [45, "violation"],
      [50, "heal"],
      [60, "restart"],
    ]);
  });

  it("queries nearby events efficiently with eventsNearTick", () => {
    const events: TraceEvent[] = Array.from({ length: 50 }, (_, i) => ({
      t: i * 2,
      kind: "heal" as const,
    }));
    const trace = makeTrace(events);
    const near = eventsNearTick(trace, 20, 4, 20);
    expect(near.map((e) => e.event.t)).toEqual([16, 18, 20, 22, 24]);
  });

  it("replays bundled simulator traces with exact keyframe parity", () => {
    for (const raw of [healthyMock, violationMock]) {
      const trace = parseTrace(raw);
      const idx = createReplayIndex(trace, 50);
      const step = Math.max(1, Math.floor(trace.config.ticks / 25));
      for (let t = 0; t <= trace.config.ticks; t += step) {
        expect(stateAt(idx, t)).toEqual(replayFromZero(trace, t));
      }
      expect(stateAt(idx, trace.config.ticks)).toEqual(
        replayFromZero(trace, trace.config.ticks),
      );
    }
  });
});
