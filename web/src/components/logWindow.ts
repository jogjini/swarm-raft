import type { NodeState } from "../trace/replay";
import type { TraceLogEntry } from "../trace/types";

export const LOG_CELL_WIDTH = 60;
export const LOG_CELL_GAP = 4;
export const LOG_CELL_STRIDE = LOG_CELL_WIDTH + LOG_CELL_GAP;
export const LOG_DEFAULT_OVERSCAN = 6;

export interface LogBounds {
  maxIndex: number;
  nodeLastIndex: Record<string, number>;
}

export interface LogWindowInput {
  maxIndex: number;
  scrollLeft: number;
  viewportWidth: number;
  cellWidth?: number;
  cellGap?: number;
  overscan?: number;
}

export interface LogWindow {
  totalWidth: number;
  maxScrollLeft: number;
  scrollLeft: number;
  visibleStart: number;
  visibleEnd: number;
  renderStart: number;
  renderEnd: number;
  offsetLeft: number;
}

export function computeLogBounds(
  nodeIds: readonly string[],
  nodes: Readonly<Record<string, NodeState>>,
): LogBounds {
  let maxIndex = 0;
  const nodeLastIndex: Record<string, number> = {};

  for (const id of nodeIds) {
    const node = nodes[id];
    const log = node?.log;
    const last = log && log.length > 0 ? log[log.length - 1]!.index : 0;
    nodeLastIndex[id] = last;
    if (last > maxIndex) {
      maxIndex = last;
    }
  }

  return { maxIndex, nodeLastIndex };
}

/** O(1) lookup for contiguous 1-based Raft logs, with binary-search fallback. */
export function entryAtLogIndex(
  log: readonly TraceLogEntry[],
  index: number,
): TraceLogEntry | undefined {
  if (index <= 0 || log.length === 0) return undefined;
  const direct = log[index - 1];
  if (direct && direct.index === index) return direct;

  let lo = 0;
  let hi = log.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const entry = log[mid]!;
    if (entry.index === index) return entry;
    if (entry.index < index) lo = mid + 1;
    else hi = mid - 1;
  }
  return undefined;
}

export function computeLogWindow({
  maxIndex,
  scrollLeft,
  viewportWidth,
  cellWidth = LOG_CELL_WIDTH,
  cellGap = LOG_CELL_GAP,
  overscan = LOG_DEFAULT_OVERSCAN,
}: LogWindowInput): LogWindow {
  if (maxIndex <= 0) {
    return {
      totalWidth: 0,
      maxScrollLeft: 0,
      scrollLeft: 0,
      visibleStart: 0,
      visibleEnd: 0,
      renderStart: 0,
      renderEnd: 0,
      offsetLeft: 0,
    };
  }

  const stride = cellWidth + cellGap;
  const totalWidth = maxIndex * stride - cellGap;
  const safeViewport = Math.max(cellWidth, viewportWidth);
  const maxScrollLeft = Math.max(0, totalWidth - safeViewport);
  const clampedScroll = Math.max(0, Math.min(scrollLeft, maxScrollLeft));

  const visibleStart = Math.max(
    1,
    Math.min(maxIndex, Math.ceil(Math.max(0, clampedScroll - 6) / stride) + 1),
  );
  const visibleEnd = Math.max(
    visibleStart,
    Math.min(
      maxIndex,
      Math.floor((clampedScroll + safeViewport + cellGap + 6) / stride),
    ),
  );

  const renderStart = Math.max(1, visibleStart - overscan);
  const renderEnd = Math.min(maxIndex, visibleEnd + overscan);
  const offsetLeft = (renderStart - 1) * stride;

  return {
    totalWidth,
    maxScrollLeft,
    scrollLeft: clampedScroll,
    visibleStart,
    visibleEnd,
    renderStart,
    renderEnd,
    offsetLeft,
  };
}

export function scrollLeftForLogIndex(
  index: number,
  viewportWidth: number,
  maxScrollLeft: number,
  cellStride: number = LOG_CELL_STRIDE,
): number {
  if (index <= 0 || maxScrollLeft <= 0) return 0;
  const cellRight = index * cellStride;
  const target = cellRight - viewportWidth * 0.75;
  return Math.max(0, Math.min(maxScrollLeft, Math.round(target)));
}

export function formatLogRange(
  visibleStart: number,
  visibleEnd: number,
  maxIndex: number,
): string {
  if (maxIndex <= 0 || visibleStart <= 0 || visibleEnd < visibleStart) {
    return "empty";
  }
  if (visibleStart === visibleEnd) {
    return maxIndex > visibleEnd
      ? `entry ${visibleStart} of ${maxIndex}`
      : `entry ${visibleStart}`;
  }
  if (visibleEnd < maxIndex) {
    return `entries ${visibleStart}–${visibleEnd} of ${maxIndex}`;
  }
  return `entries ${visibleStart}–${visibleEnd}`;
}
