import { describe, expect, it } from "vitest";
import type { HistoryOp } from "../trace/types";
import {
  computeTickMarks,
  computeTimeWindow,
  opEndTick,
  packWindowOps,
  projectOpToWindow,
  summarizeLinearizabilityViolation,
} from "./historyWindow";

function makeOp(
  id: number,
  client: string,
  call: number,
  ret: number | null,
  key = "x",
): HistoryOp {
  return {
    id,
    client,
    op: { op: "get", key },
    call,
    ret,
    result: ret !== null ? { result: "value", value: "v" } : null,
  };
}

describe("historyWindow", () => {
  it("centers time window on current tick and clamps cleanly at trace bounds", () => {
    expect(computeTimeWindow(2124, 3000, 75)).toEqual({
      start: 2049,
      end: 2199,
      span: 150,
      isFull: false,
    });

    // Near start: preserves full span instead of shrinking
    expect(computeTimeWindow(20, 3000, 75)).toEqual({
      start: 0,
      end: 150,
      span: 150,
      isFull: false,
    });

    // Near end: preserves full span
    expect(computeTimeWindow(2980, 3000, 75)).toEqual({
      start: 2850,
      end: 3000,
      span: 150,
      isFull: false,
    });

    // All mode
    expect(computeTimeWindow(500, 3000, null)).toEqual({
      start: 0,
      end: 3000,
      span: 3000,
      isFull: true,
    });

    // Short trace smaller than 2*halfWindow collapses to full
    expect(computeTimeWindow(30, 80, 75)).toEqual({
      start: 0,
      end: 80,
      span: 80,
      isFull: true,
    });
  });

  it("generates nice round tick marks inside the window", () => {
    const marks = computeTickMarks({ start: 2049, end: 2199, span: 150, isFull: false });
    expect(marks).toEqual([2050, 2075, 2100, 2125, 2150, 2175]);

    const allMarks = computeTickMarks({ start: 0, end: 3000, span: 3000, isFull: true });
    expect(allMarks).toEqual([0, 500, 1000, 1500, 2000, 2500, 3000]);
  });

  it("uses timeout ticks for indeterminate ops and falls back to totalTicks", () => {
    const timedOut = makeOp(1, "c1", 300, null);
    const completed = makeOp(2, "c1", 400, 412);
    const timeoutByOp = new Map<number, number>([[1, 550]]);

    expect(opEndTick(timedOut, 3000, timeoutByOp)).toBe(550);
    expect(opEndTick(timedOut, 3000)).toBe(3000);
    expect(opEndTick(completed, 3000, timeoutByOp)).toBe(412);
  });

  it("projects and clips operations against the active window", () => {
    const win = computeTimeWindow(2124, 3000, 75); // 2049..2199

    // Outside left
    expect(projectOpToWindow(makeOp(1, "c1", 100, 200), 200, win)).toBeNull();
    // Outside right
    expect(projectOpToWindow(makeOp(2, "c1", 2300, 2310), 2310, win)).toBeNull();

    // Clipped on left
    const leftClip = projectOpToWindow(makeOp(3, "c1", 2005, 2069), 2069, win);
    expect(leftClip).not.toBeNull();
    expect(leftClip!.leftPct).toBe(0);
    expect(leftClip!.clippedLeft).toBe(true);
    expect(leftClip!.clippedRight).toBe(false);
    expect(leftClip!.widthPct).toBeCloseTo((20 / 150) * 100, 4);

    // Fully inside
    const inside = projectOpToWindow(makeOp(4, "c1", 2099, 2114), 2114, win);
    expect(inside).not.toBeNull();
    expect(inside!.clippedLeft).toBe(false);
    expect(inside!.clippedRight).toBe(false);
    expect(inside!.leftPct).toBeCloseTo((50 / 150) * 100, 4);
    expect(inside!.widthPct).toBeCloseTo((15 / 150) * 100, 4);
  });

  it("packs only ops overlapping the window onto sub-rows", () => {
    const win = computeTimeWindow(1000, 3000, 75); // 925..1075
    const timeoutByOp = new Map<number, number>([[1, 550]]);
    const ops = [
      makeOp(1, "c1", 300, null), // timed out at 550 -> outside window
      makeOp(2, "c1", 940, 960),
      makeOp(3, "c1", 950, 980), // overlaps #2 -> row 1
      makeOp(4, "c1", 990, 1010), // fits on row 0
    ];

    const packed = packWindowOps(ops, 3000, win, timeoutByOp);
    expect(packed.items.map((x) => [x.op.id, x.row])).toEqual([
      [2, 0],
      [3, 1],
      [4, 0],
    ]);
    expect(packed.rowCount).toBe(2);
  });

  it("summarizes a linearizability violation using partition keys without inventing facts", () => {
    const ops = [
      makeOp(1, "c1", 10, 20, "x"),
      makeOp(2, "c2", 15, 25, "x"),
      makeOp(3, "c3", 30, 40, "x"),
    ];
    const opById = new Map(ops.map((o) => [o.id, o]));
    const summary = summarizeLinearizabilityViolation(
      {
        verdict: "not_linearizable",
        partition: [1, 2, 3],
        longest_prefix: [1, 2],
      },
      opById,
    );

    expect(summary.keys).toEqual(["x"]);
    expect(summary.partitionCount).toBe(3);
    expect(summary.prefixCount).toBe(2);
    expect(summary.sentence).toBe(
      "Not linearizable: no valid order exists for the 3 operations on key x; the search got stuck after 2 operations.",
    );
  });
});
