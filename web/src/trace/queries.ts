import type { Trace, TraceEvent } from "./types";

export type TimelineMarkerKind =
  | "election"
  | "crash"
  | "restart"
  | "partition"
  | "heal"
  | "violation";

export interface TimelineMarker {
  t: number;
  kind: TimelineMarkerKind;
  label: string;
  detail?: string;
  node?: string;
}

export interface IndexedEvent {
  index: number;
  event: TraceEvent;
}

/** Upper bound: index of last event with event.t <= targetTick, or -1 if none. */
export function lastEventIndexAtOrBefore(
  events: readonly TraceEvent[],
  targetTick: number,
): number {
  let lo = 0;
  let hi = events.length - 1;
  let ans = -1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (events[mid]!.t <= targetTick) {
      ans = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return ans;
}

/** Lower bound: index of first event with event.t >= targetTick, or events.length. */
export function firstEventIndexAtOrAfter(
  events: readonly TraceEvent[],
  targetTick: number,
): number {
  let lo = 0;
  let hi = events.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (events[mid]!.t < targetTick) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

export function extractMarkers(trace: Trace): TimelineMarker[] {
  const markers: TimelineMarker[] = [];
  const seenViolations = new Set<string>();

  for (const event of trace.events) {
    switch (event.kind) {
      case "role":
        if (event.role === "Leader") {
          markers.push({
            t: event.t,
            kind: "election",
            label: `${event.node} elected (t${event.term})`,
            node: event.node,
          });
        }
        break;
      case "crash":
        markers.push({ t: event.t, kind: "crash", label: `${event.node} crashed`, node: event.node });
        break;
      case "restart":
        markers.push({ t: event.t, kind: "restart", label: `${event.node} restarted`, node: event.node });
        break;
      case "partition":
        markers.push({
          t: event.t,
          kind: "partition",
          label: `Partition ${event.groups.map((g) => g.join(",")).join(" | ")}`,
        });
        break;
      case "heal":
        markers.push({ t: event.t, kind: "heal", label: "Network healed" });
        break;
      case "violation": {
        const key = `${event.t}|${event.invariant}|${event.detail}`;
        seenViolations.add(key);
        markers.push({
          t: event.t,
          kind: "violation",
          label: event.invariant,
          detail: event.detail,
        });
        break;
      }
      default:
        break;
    }
  }

  for (const v of trace.result.invariant_violations) {
    const key = `${v.t}|${v.invariant}|${v.detail}`;
    if (!seenViolations.has(key)) {
      seenViolations.add(key);
      markers.push({ t: v.t, kind: "violation", label: v.invariant, detail: v.detail });
    }
  }

  markers.sort((a, b) => a.t - b.t);
  return markers;
}

/** Return events in `[t - radius, t + radius]`, capped around tick `t`. */
export function eventsNearTick(
  trace: Trace,
  t: number,
  radius: number = 12,
  limit: number = 120,
): IndexedEvent[] {
  const start = firstEventIndexAtOrAfter(trace.events, Math.max(0, t - radius));
  const end = lastEventIndexAtOrBefore(trace.events, t + radius);
  if (end < start) return [];

  const total = end - start + 1;
  if (total <= limit) {
    const out: IndexedEvent[] = [];
    for (let i = start; i <= end; i++) {
      out.push({ index: i, event: trace.events[i]! });
    }
    return out;
  }

  const center = firstEventIndexAtOrAfter(trace.events, t);
  const half = Math.floor(limit / 2);
  let sliceStart = Math.max(start, center - half);
  const sliceEnd = Math.min(end, sliceStart + limit - 1);
  sliceStart = Math.max(start, sliceEnd - limit + 1);

  const out: IndexedEvent[] = [];
  for (let i = sliceStart; i <= sliceEnd; i++) {
    out.push({ index: i, event: trace.events[i]! });
  }
  return out;
}

/** Check if two nodes are currently separated by an active partition. */
export function arePartitioned(
  partitions: readonly (readonly string[])[] | null,
  a: string,
  b: string,
): boolean {
  if (!partitions || partitions.length <= 1) return false;
  let groupA = -1;
  let groupB = -1;
  for (let i = 0; i < partitions.length; i++) {
    const g = partitions[i]!;
    if (g.includes(a)) groupA = i;
    if (g.includes(b)) groupB = i;
  }
  if (groupA === -1 || groupB === -1) return false;
  return groupA !== groupB;
}
