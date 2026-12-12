import {
  arePartitioned,
  eventsNearTick,
  extractMarkers,
  firstEventIndexAtOrAfter,
  lastEventIndexAtOrBefore,
  type IndexedEvent,
  type TimelineMarker,
  type TimelineMarkerKind,
} from "./queries";
import type {
  DropReason,
  Op,
  Role,
  SendEvent,
  Trace,
  TraceEvent,
  TraceLogEntry,
  TraceMessage,
} from "./types";

export {
  arePartitioned,
  eventsNearTick,
  firstEventIndexAtOrAfter,
  lastEventIndexAtOrBefore,
  type IndexedEvent,
  type TimelineMarker,
  type TimelineMarkerKind,
};

export const DEFAULT_KEYFRAME_INTERVAL = 200;
/** Ticks a dropped message remains visible in recentDrops for fade-out animation. */
export const DROP_FADE_TICKS = 4;

export interface NodeState {
  id: string;
  role: Role;
  term: number;
  leader: string | null;
  crashed: boolean;
  log: TraceLogEntry[];
  commit_index: number;
}

export interface InFlightMessage {
  id: number;
  from: string;
  to: string;
  sentAt: number;
  deliverAt: number;
  msg: TraceMessage;
}

export interface DroppedMessage {
  id: number;
  from: string;
  to: string;
  sentAt: number;
  deliverAt: number;
  droppedAt: number;
  reason: DropReason;
  msg: TraceMessage;
}

export interface InFlightOp {
  op: number;
  client: string;
  request: Op;
  invokedAt: number;
}

export interface ClusterState {
  t: number;
  nodes: Record<string, NodeState>;
  inFlight: InFlightMessage[];
  recentDrops: DroppedMessage[];
  partitions: string[][] | null;
  inFlightOps: InFlightOp[];
  appliedEventIndex: number;
}

interface MutableState {
  nodes: Record<string, NodeState>;
  inFlight: Map<number, InFlightMessage>;
  recentDrops: DroppedMessage[];
  partitions: string[][] | null;
  inFlightOps: Map<number, InFlightOp>;
}

interface Keyframe {
  eventIndex: number;
  t: number;
  snapshot: MutableState;
}

export interface ReplayIndex {
  readonly trace: Trace;
  readonly keyframeInterval: number;
  readonly keyframes: readonly Keyframe[];
  readonly markers: readonly TimelineMarker[];
  readonly sendById: ReadonlyMap<number, SendEvent>;
  readonly timeoutByOp: ReadonlyMap<number, number>;
}

function createInitialState(nodeIds: readonly string[]): MutableState {
  const nodes: Record<string, NodeState> = {};
  for (const id of nodeIds) {
    nodes[id] = {
      id,
      role: "Follower",
      term: 0,
      leader: null,
      crashed: false,
      log: [],
      commit_index: 0,
    };
  }
  return {
    nodes,
    inFlight: new Map(),
    recentDrops: [],
    partitions: null,
    inFlightOps: new Map(),
  };
}

function cloneMutableState(state: MutableState): MutableState {
  const nodes: Record<string, NodeState> = {};
  for (const [id, node] of Object.entries(state.nodes)) {
    nodes[id] = { ...node, log: node.log.slice() };
  }
  return {
    nodes,
    inFlight: new Map(state.inFlight),
    recentDrops: state.recentDrops.slice(),
    partitions: state.partitions ? state.partitions.map((g) => g.slice()) : null,
    inFlightOps: new Map(state.inFlightOps),
  };
}

function ensureNode(state: MutableState, nodeId: string): NodeState {
  let node = state.nodes[nodeId];
  if (!node) {
    node = {
      id: nodeId,
      role: "Follower",
      term: 0,
      leader: null,
      crashed: false,
      log: [],
      commit_index: 0,
    };
    state.nodes[nodeId] = node;
  }
  return node;
}

function applyEvent(state: MutableState, event: TraceEvent): void {
  if (state.recentDrops.length > 0) {
    const cutoff = event.t - DROP_FADE_TICKS;
    let keepFrom = 0;
    while (
      keepFrom < state.recentDrops.length &&
      state.recentDrops[keepFrom]!.droppedAt <= cutoff
    ) {
      keepFrom++;
    }
    if (keepFrom > 0) {
      state.recentDrops = state.recentDrops.slice(keepFrom);
    }
  }

  switch (event.kind) {
    case "send":
      state.inFlight.set(event.id, {
        id: event.id,
        from: event.from,
        to: event.to,
        sentAt: event.t,
        deliverAt: event.deliver_at,
        msg: event.msg,
      });
      break;
    case "deliver":
      state.inFlight.delete(event.id);
      break;
    case "drop": {
      const existing = state.inFlight.get(event.id);
      if (existing) {
        state.inFlight.delete(event.id);
        state.recentDrops.push({
          ...existing,
          droppedAt: event.t,
          reason: event.reason,
        });
      }
      break;
    }
    case "role": {
      const node = ensureNode(state, event.node);
      node.role = event.role;
      node.term = event.term;
      node.leader = event.leader;
      break;
    }
    case "log": {
      const node = ensureNode(state, event.node);
      const kept = node.log.filter((e) => e.index <= event.truncate_after);
      for (const entry of event.entries) kept.push(entry);
      node.log = kept;
      break;
    }
    case "commit":
      ensureNode(state, event.node).commit_index = event.commit_index;
      break;
    case "crash": {
      const node = ensureNode(state, event.node);
      // Volatile state resets on crash; persistent term & log survive.
      node.crashed = true;
      node.role = "Follower";
      node.leader = null;
      node.commit_index = 0;
      break;
    }
    case "restart": {
      const node = ensureNode(state, event.node);
      node.crashed = false;
      node.role = "Follower";
      node.leader = null;
      node.commit_index = 0;
      break;
    }
    case "partition":
      state.partitions = event.groups.map((g) => g.slice());
      break;
    case "heal":
      state.partitions = null;
      break;
    case "invoke":
      state.inFlightOps.set(event.op, {
        op: event.op,
        client: event.client,
        request: event.request,
        invokedAt: event.t,
      });
      break;
    case "complete":
    case "timeout":
      state.inFlightOps.delete(event.op);
      break;
    case "violation":
      break;
  }
}

export function createReplayIndex(
  trace: Trace,
  keyframeInterval: number = DEFAULT_KEYFRAME_INTERVAL,
): ReplayIndex {
  const interval = Math.max(1, Math.floor(keyframeInterval));
  const keyframes: Keyframe[] = [];
  const sendById = new Map<number, SendEvent>();
  const timeoutByOp = new Map<number, number>();
  const state = createInitialState(trace.config.nodes);

  keyframes.push({ eventIndex: -1, t: 0, snapshot: cloneMutableState(state) });

  for (let i = 0; i < trace.events.length; i++) {
    const event = trace.events[i]!;
    if (event.kind === "send") sendById.set(event.id, event);
    else if (event.kind === "timeout") timeoutByOp.set(event.op, event.t);
    applyEvent(state, event);
    if ((i + 1) % interval === 0) {
      keyframes.push({ eventIndex: i, t: event.t, snapshot: cloneMutableState(state) });
    }
  }

  return {
    trace,
    keyframeInterval: interval,
    keyframes,
    markers: extractMarkers(trace),
    sendById,
    timeoutByOp,
  };
}

function finalizeState(
  mutable: MutableState,
  t: number,
  appliedEventIndex: number,
): ClusterState {
  const cutoff = t - DROP_FADE_TICKS;
  return {
    t,
    nodes: mutable.nodes,
    inFlight: Array.from(mutable.inFlight.values()),
    recentDrops: mutable.recentDrops.filter((d) => d.droppedAt > cutoff && d.droppedAt <= t),
    partitions: mutable.partitions,
    inFlightOps: Array.from(mutable.inFlightOps.values()),
    appliedEventIndex,
  };
}

export function stateAt(index: ReplayIndex, t: number): ClusterState {
  const clampedT = Math.max(0, Math.min(t, index.trace.config.ticks));
  const targetEventIndex = lastEventIndexAtOrBefore(index.trace.events, clampedT);

  let lo = 0;
  let hi = index.keyframes.length - 1;
  let kfIdx = 0;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (index.keyframes[mid]!.eventIndex <= targetEventIndex) {
      kfIdx = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }

  const kf = index.keyframes[kfIdx]!;
  const working = cloneMutableState(kf.snapshot);
  for (let i = kf.eventIndex + 1; i <= targetEventIndex; i++) {
    applyEvent(working, index.trace.events[i]!);
  }
  return finalizeState(working, clampedT, targetEventIndex);
}

/** Direct full replay from tick 0 without keyframes (used to verify keyframe parity). */
export function replayFromZero(trace: Trace, t: number): ClusterState {
  const clampedT = Math.max(0, Math.min(t, trace.config.ticks));
  const targetEventIndex = lastEventIndexAtOrBefore(trace.events, clampedT);
  const working = createInitialState(trace.config.nodes);
  for (let i = 0; i <= targetEventIndex; i++) {
    applyEvent(working, trace.events[i]!);
  }
  return finalizeState(working, clampedT, targetEventIndex);
}
