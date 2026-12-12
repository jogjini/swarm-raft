import type { HistoryOp, LinearizabilityResult } from "../trace/types";

export interface HistoryZoomPreset {
  readonly id: string;
  readonly label: string;
  readonly halfWindow: number | null;
}

export const HISTORY_ZOOM_PRESETS: readonly HistoryZoomPreset[] = [
  { id: "30", label: "±30", halfWindow: 30 },
  { id: "60", label: "±60", halfWindow: 60 },
  { id: "150", label: "±150", halfWindow: 150 },
  { id: "400", label: "±400", halfWindow: 400 },
  { id: "all", label: "All", halfWindow: null },
];

export const DEFAULT_HISTORY_HALF_WINDOW: number | null = 60;

export interface TimeWindow {
  start: number;
  end: number;
  span: number;
  isFull: boolean;
}

export interface OpProjection {
  leftPct: number;
  widthPct: number;
  clippedLeft: boolean;
  clippedRight: boolean;
}

export interface PackedWindowOp {
  op: HistoryOp;
  endTick: number;
  row: number;
  projection: OpProjection;
}

export interface ViolationSummary {
  partitionCount: number;
  prefixCount: number;
  keys: string[];
  sentence: string;
}

export function computeTimeWindow(
  centerTick: number,
  totalTicks: number,
  halfWindow: number | null,
): TimeWindow {
  const safeTotal = Math.max(1, totalTicks);
  if (halfWindow === null || halfWindow <= 0 || halfWindow * 2 >= safeTotal) {
    return { start: 0, end: safeTotal, span: safeTotal, isFull: true };
  }

  const span = halfWindow * 2;
  let start = centerTick - halfWindow;
  let end = centerTick + halfWindow;

  if (start < 0) {
    start = 0;
    end = span;
  } else if (end > safeTotal) {
    end = safeTotal;
    start = safeTotal - span;
  }

  return { start, end, span, isFull: false };
}

const NICE_STEPS = [5, 10, 20, 25, 50, 100, 200, 250, 500, 1000, 2000] as const;

export function computeTickMarks(window: TimeWindow, targetCount = 6): number[] {
  if (window.span <= 0) return [];
  const rawStep = window.span / Math.max(2, targetCount);
  let step: number = NICE_STEPS[NICE_STEPS.length - 1]!;
  for (const candidate of NICE_STEPS) {
    if (candidate >= rawStep) {
      step = candidate;
      break;
    }
  }

  const marks: number[] = [];
  const first = Math.ceil(window.start / step) * step;
  for (let t = first; t <= window.end + 1e-6; t += step) {
    marks.push(Math.round(t));
  }
  return marks;
}

export function opEndTick(
  op: HistoryOp,
  totalTicks: number,
  timeoutByOp?: ReadonlyMap<number, number>,
): number {
  if (op.ret !== null) return Math.max(op.call, op.ret);
  const timeout = timeoutByOp?.get(op.id);
  if (timeout !== undefined) return Math.max(op.call, timeout);
  return Math.max(op.call, totalTicks);
}

export function projectOpToWindow(
  op: HistoryOp,
  endTick: number,
  window: TimeWindow,
): OpProjection | null {
  if (endTick < window.start || op.call > window.end) {
    return null;
  }

  const visStart = Math.max(op.call, window.start);
  const visEnd = Math.min(endTick, window.end);
  const leftPct = Math.max(0, Math.min(100, ((visStart - window.start) / window.span) * 100));
  const rawWidthPct = ((visEnd - visStart) / window.span) * 100;
  const widthPct = Math.max(0.6, Math.min(100 - leftPct, rawWidthPct));

  return {
    leftPct,
    widthPct,
    clippedLeft: op.call < window.start,
    clippedRight: endTick > window.end,
  };
}

/** Filter ops to those overlapping the visible window and pack concurrent ops onto sub-rows. */
export function packWindowOps(
  ops: readonly HistoryOp[],
  totalTicks: number,
  window: TimeWindow,
  timeoutByOp?: ReadonlyMap<number, number>,
): { items: PackedWindowOp[]; rowCount: number } {
  const visible: { op: HistoryOp; endTick: number; projection: OpProjection }[] = [];

  for (const op of ops) {
    const endTick = opEndTick(op, totalTicks, timeoutByOp);
    const projection = projectOpToWindow(op, endTick, window);
    if (projection) {
      visible.push({ op, endTick, projection });
    }
  }

  visible.sort((a, b) => a.op.call - b.op.call || a.op.id - b.op.id);

  const rowEnds: number[] = [];
  const items: PackedWindowOp[] = [];

  for (const entry of visible) {
    let placed = -1;
    for (let r = 0; r < rowEnds.length; r++) {
      if (rowEnds[r]! <= entry.op.call) {
        placed = r;
        rowEnds[r] = entry.endTick;
        break;
      }
    }
    if (placed === -1) {
      placed = rowEnds.length;
      rowEnds.push(entry.endTick);
    }
    items.push({ ...entry, row: placed });
  }

  return { items, rowCount: Math.max(1, rowEnds.length) };
}

export function summarizeLinearizabilityViolation(
  lin: Extract<LinearizabilityResult, { verdict: "not_linearizable" }>,
  opById: ReadonlyMap<number, HistoryOp>,
): ViolationSummary {
  const seen = new Set<string>();
  const keys: string[] = [];
  for (const id of lin.partition) {
    const key = opById.get(id)?.op.key;
    if (key !== undefined && !seen.has(key)) {
      seen.add(key);
      keys.push(key);
    }
  }

  const partitionCount = lin.partition.length;
  const prefixCount = lin.longest_prefix.length;
  const opWord = partitionCount === 1 ? "operation" : "operations";
  const prefixWord = prefixCount === 1 ? "operation" : "operations";

  let keyClause = "";
  if (keys.length === 1) {
    keyClause = ` on key ${keys[0]}`;
  } else if (keys.length > 1) {
    keyClause = ` on keys ${keys.join(", ")}`;
  }

  const scopeClause =
    partitionCount > 0
      ? ` for the ${partitionCount} ${opWord}${keyClause}`
      : "";

  const sentence = `Not linearizable: no valid order exists${scopeClause}; the search got stuck after ${prefixCount} ${prefixWord}.`;

  return { partitionCount, prefixCount, keys, sentence };
}
