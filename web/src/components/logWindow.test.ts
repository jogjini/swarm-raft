import { describe, expect, it } from "vitest";
import type { NodeState } from "../trace/replay";
import type { TraceLogEntry } from "../trace/types";
import {
  computeLogBounds,
  computeLogWindow,
  entryAtLogIndex,
  formatLogRange,
  scrollLeftForLogIndex,
} from "./logWindow";

function makeNode(id: string, lastIndex: number): NodeState {
  const log: TraceLogEntry[] = [];
  for (let i = 1; i <= lastIndex; i++) {
    log.push({ index: i, term: 1, label: `op-${i}` });
  }
  return {
    id,
    role: "Follower",
    term: 1,
    leader: null,
    crashed: false,
    log,
    commit_index: 0,
  };
}

describe("logWindow", () => {
  it("computes maxIndex and per-node last indices across nodes", () => {
    const nodes: Record<string, NodeState> = {
      n1: makeNode("n1", 95),
      n2: makeNode("n2", 78),
      n3: makeNode("n3", 0),
      n4: makeNode("n4", 102),
    };
    const bounds = computeLogBounds(["n1", "n2", "n3", "n4"], nodes);
    expect(bounds.maxIndex).toBe(102);
    expect(bounds.nodeLastIndex).toEqual({ n1: 95, n2: 78, n3: 0, n4: 102 });
  });

  it("handles empty logs cleanly", () => {
    const win = computeLogWindow({ maxIndex: 0, scrollLeft: 100, viewportWidth: 1000 });
    expect(win.totalWidth).toBe(0);
    expect(win.visibleStart).toBe(0);
    expect(win.visibleEnd).toBe(0);
    expect(formatLogRange(win.visibleStart, win.visibleEnd, 0)).toBe("empty");
  });

  it("aligns tail window to maxIndex when scrolled to maxScrollLeft", () => {
    // 257 entries, stride 64 (60 + 4), totalWidth = 257*64 - 4 = 16444
    const win = computeLogWindow({
      maxIndex: 257,
      scrollLeft: 999999,
      viewportWidth: 1200,
      cellWidth: 60,
      cellGap: 4,
      overscan: 4,
    });
    expect(win.totalWidth).toBe(16444);
    expect(win.maxScrollLeft).toBe(15244);
    expect(win.scrollLeft).toBe(15244);
    expect(win.visibleEnd).toBe(257);
    expect(win.visibleStart).toBe(240);
    expect(win.renderStart).toBe(236);
    expect(win.renderEnd).toBe(257);
    expect(win.offsetLeft).toBe(235 * 64);
    expect(formatLogRange(win.visibleStart, win.visibleEnd, 257)).toBe("entries 240–257");
  });

  it("shows 'of max' when manually scrolled away from tail", () => {
    const win = computeLogWindow({
      maxIndex: 257,
      scrollLeft: 640,
      viewportWidth: 640,
      cellWidth: 60,
      cellGap: 4,
      overscan: 2,
    });
    expect(win.visibleStart).toBe(11);
    expect(win.visibleEnd).toBe(20);
    expect(formatLogRange(win.visibleStart, win.visibleEnd, 257)).toBe("entries 11–20 of 257");
  });

  it("fits short logs without horizontal overflow", () => {
    const win = computeLogWindow({
      maxIndex: 8,
      scrollLeft: 0,
      viewportWidth: 1200,
      cellWidth: 60,
      cellGap: 4,
    });
    expect(win.maxScrollLeft).toBe(0);
    expect(win.visibleStart).toBe(1);
    expect(win.visibleEnd).toBe(8);
    expect(win.renderStart).toBe(1);
    expect(win.renderEnd).toBe(8);
    expect(win.offsetLeft).toBe(0);
  });

  it("finds entries in both contiguous and sparse logs", () => {
    const contiguous = makeNode("n1", 10).log;
    expect(entryAtLogIndex(contiguous, 1)?.index).toBe(1);
    expect(entryAtLogIndex(contiguous, 10)?.index).toBe(10);
    expect(entryAtLogIndex(contiguous, 11)).toBeUndefined();

    const sparse: TraceLogEntry[] = [
      { index: 5, term: 2, label: "a" },
      { index: 8, term: 3, label: "b" },
      { index: 12, term: 4, label: "c" },
    ];
    expect(entryAtLogIndex(sparse, 8)?.label).toBe("b");
    expect(entryAtLogIndex(sparse, 7)).toBeUndefined();
  });

  it("computes bounded scroll target for a lagging node index", () => {
    const target = scrollLeftForLogIndex(78, 1000, 5000, 64);
    expect(target).toBeGreaterThan(0);
    expect(target).toBeLessThanOrEqual(5000);
    expect(scrollLeftForLogIndex(2, 1000, 5000, 64)).toBe(0);
  });
});
