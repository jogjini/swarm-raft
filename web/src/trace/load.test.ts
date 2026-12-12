import { describe, expect, it } from "vitest";
import { parseTrace, TraceLoadError } from "./load";
import type { Trace } from "./types";

function baseTrace(): Trace {
  return {
    version: 1,
    seed: 42,
    config: {
      nodes: ["n1", "n2", "n3"],
      clients: ["c1"],
      ticks: 100,
      bugs: {
        commit_previous_term: false,
        skip_log_up_to_date_check: false,
        forget_vote_on_restart: false,
      },
      network: { min_delay: 1, max_delay: 5, drop_rate: 0.02, dup_rate: 0.01 },
      faults: { crashes: true, partitions: true },
    },
    events: [],
    history: [],
    result: {
      invariant_violations: [],
      linearizability: { verdict: "linearizable" },
    },
  };
}

describe("parseTrace", () => {
  it("parses a valid JSON string trace", () => {
    const trace = baseTrace();
    const parsed = parseTrace(JSON.stringify(trace));
    expect(parsed.version).toBe(1);
    expect(parsed.seed).toBe(42);
    expect(parsed.config.nodes).toEqual(["n1", "n2", "n3"]);
  });

  it("rejects wrong or missing trace version with a clear error", () => {
    const wrong = { ...baseTrace(), version: 2 };
    expect(() => parseTrace(wrong)).toThrow(TraceLoadError);
    expect(() => parseTrace(wrong)).toThrow(/Unsupported trace version: 2/);

    const missing = { ...baseTrace() } as Record<string, unknown>;
    delete missing.version;
    expect(() => parseTrace(missing)).toThrow(/Unsupported trace version: missing/);
  });

  it("rejects invalid JSON syntax", () => {
    expect(() => parseTrace("{not valid json")).toThrow(TraceLoadError);
    expect(() => parseTrace("{not valid json")).toThrow(/Failed to parse trace JSON/);
  });

  it("rejects unsorted events", () => {
    const trace = baseTrace();
    trace.events = [
      { t: 10, kind: "heal" },
      { t: 5, kind: "heal" },
    ];
    expect(() => parseTrace(trace)).toThrow(/events must be sorted/);
  });

  it("validates not_linearizable structure", () => {
    const bad = {
      ...baseTrace(),
      result: {
        invariant_violations: [],
        linearizability: { verdict: "not_linearizable" },
      },
    };
    expect(() => parseTrace(bad)).toThrow(/partition.*longest_prefix/);

    const good = {
      ...baseTrace(),
      result: {
        invariant_violations: [],
        linearizability: {
          verdict: "not_linearizable",
          partition: [1, 2],
          longest_prefix: [1],
        },
      },
    };
    expect(parseTrace(good).result.linearizability.verdict).toBe("not_linearizable");
  });
});
