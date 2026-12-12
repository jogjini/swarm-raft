import { useMemo } from "react";
import { formatOp, messageCategory } from "../trace/format";
import {
  arePartitioned,
  DROP_FADE_TICKS,
  type ClusterState,
  type InFlightMessage,
} from "../trace/replay";
import type { Role } from "../trace/types";
import { expandedHullPath, pointOnCurve, type Point } from "./geometry";

interface ClusterViewProps {
  nodeIds: readonly string[];
  clientIds: readonly string[];
  state: ClusterState;
  displayTick: number;
  selectedMessageId: number | null;
  onSelectMessage: (msg: InFlightMessage) => void;
}

const SVG_W = 680;
const SVG_H = 420;
const RING_CX = 258;
const RING_CY = 210;
const RING_R = 136;
const NODE_R = 30;
const CLIENT_X = 588;

const PARTITION_STYLES = [
  { fill: "rgba(56, 189, 248, 0.08)", stroke: "rgba(56, 189, 248, 0.55)" },
  { fill: "rgba(244, 63, 94, 0.09)", stroke: "rgba(244, 63, 94, 0.55)" },
  { fill: "rgba(167, 139, 250, 0.09)", stroke: "rgba(167, 139, 250, 0.55)" },
  { fill: "rgba(251, 191, 36, 0.08)", stroke: "rgba(251, 191, 36, 0.5)" },
] as const;

function roleColor(role: Role, crashed: boolean): string {
  if (crashed) return "#475569";
  if (role === "Leader") return "#f59e0b";
  if (role === "Candidate") return "#38bdf8";
  return "#64748b";
}

function categoryColor(cat: "vote" | "append" | "client"): string {
  if (cat === "vote") return "#a78bfa";
  if (cat === "append") return "#38bdf8";
  return "#34d399";
}

export function ClusterView({
  nodeIds,
  clientIds,
  state,
  displayTick,
  selectedMessageId,
  onSelectMessage,
}: ClusterViewProps) {
  const positions = useMemo(() => {
    const map = new Map<string, Point>();
    nodeIds.forEach((id, i) => {
      const angle = -Math.PI / 2 + (i * 2 * Math.PI) / nodeIds.length;
      map.set(id, {
        x: RING_CX + RING_R * Math.cos(angle),
        y: RING_CY + RING_R * Math.sin(angle),
      });
    });

    const count = clientIds.length;
    clientIds.forEach((id, i) => {
      const y =
        count === 1 ? RING_CY : 92 + (i * (SVG_H - 184)) / Math.max(1, count - 1);
      map.set(id, { x: CLIENT_X, y });
    });
    return map;
  }, [nodeIds, clientIds]);

  const activeOpByClient = useMemo(() => {
    const map = new Map<string, string>();
    for (const op of state.inFlightOps) {
      map.set(op.client, formatOp(op.request));
    }
    return map;
  }, [state.inFlightOps]);

  const aliveLeaders = nodeIds
    .map((id) => state.nodes[id])
    .filter((n): n is NonNullable<typeof n> => Boolean(n && n.role === "Leader" && !n.crashed));

  const seenLeaderTerms = new Set<number>();
  let hasSameTermSplitBrain = false;
  for (const ldr of aliveLeaders) {
    if (seenLeaderTerms.has(ldr.term)) hasSameTermSplitBrain = true;
    seenLeaderTerms.add(ldr.term);
  }
  const crashedCount = nodeIds.filter((id) => state.nodes[id]?.crashed).length;

  return (
    <section className="panel" aria-label="Cluster topology">
      <div className="panel-header">
        <h2 className="panel-title">
          Cluster Topology
          <span className="panel-subtitle mono">{state.inFlight.length} in-flight</span>
        </h2>
        <div className="cluster-legend">
          <span className="legend-item">
            <span className="legend-dot" style={{ background: "#f59e0b" }} /> Leader
          </span>
          <span className="legend-item">
            <span className="legend-dot" style={{ background: "#38bdf8" }} /> Candidate
          </span>
          <span className="legend-item">
            <span className="legend-dot" style={{ background: "#a78bfa" }} /> Vote
          </span>
          <span className="legend-item">
            <span className="legend-dot" style={{ background: "#38bdf8" }} /> Append
          </span>
          <span className="legend-item">
            <span className="legend-dot" style={{ background: "#34d399" }} /> Client
          </span>
          <span className="legend-item" style={{ color: "#fb7185" }}>
            ✕ Drop
          </span>
        </div>
      </div>

      <div className="cluster-canvas-wrap">
        <svg
          className="cluster-svg"
          viewBox={`0 0 ${SVG_W} ${SVG_H}`}
          role="img"
          aria-label="Raft nodes and animated message traffic"
        >
          <defs>
            <filter id="glow-amber" x="-40%" y="-40%" width="180%" height="180%">
              <feGaussianBlur stdDeviation="4" result="blur" />
              <feMerge>
                <feMergeNode in="blur" />
                <feMergeNode in="SourceGraphic" />
              </feMerge>
            </filter>
          </defs>

          {clientIds.length > 0 && (
            <g>
              <rect
                x={518}
                y={28}
                width={142}
                height={SVG_H - 56}
                rx={10}
                fill="rgba(15, 23, 36, 0.55)"
                stroke="rgba(45, 64, 94, 0.55)"
                strokeDasharray="4 4"
              />
              <text
                x={589}
                y={48}
                textAnchor="middle"
                fill="#64748b"
                fontSize="10"
                fontWeight="600"
                letterSpacing="0.12em"
              >
                CLIENTS
              </text>
            </g>
          )}

          {state.partitions &&
            state.partitions.map((group, gIdx) => {
              const pts = group
                .map((id) => positions.get(id))
                .filter((p): p is Point => p !== undefined);
              const d = expandedHullPath(pts, 46);
              if (!d) return null;
              const style = PARTITION_STYLES[gIdx % PARTITION_STYLES.length]!;
              return (
                <path
                  key={`part-${gIdx}`}
                  d={d}
                  fill={style.fill}
                  stroke={style.stroke}
                  strokeWidth={1.6}
                  strokeDasharray="6 4"
                  strokeLinejoin="round"
                />
              );
            })}

          {nodeIds.map((a, i) =>
            nodeIds.slice(i + 1).map((b) => {
              const pa = positions.get(a);
              const pb = positions.get(b);
              if (!pa || !pb) return null;
              const cut = arePartitioned(state.partitions, a, b);
              const mx = (pa.x + pb.x) / 2;
              const my = (pa.y + pb.y) / 2;
              return (
                <g key={`link-${a}-${b}`}>
                  <line
                    x1={pa.x}
                    y1={pa.y}
                    x2={pb.x}
                    y2={pb.y}
                    stroke={cut ? "rgba(244, 63, 94, 0.36)" : "rgba(148, 163, 184, 0.14)"}
                    strokeWidth={cut ? 1.3 : 1}
                    strokeDasharray={cut ? "4 5" : undefined}
                  />
                  {cut && (
                    <g transform={`translate(${mx}, ${my})`} opacity={0.7}>
                      <line x1={-3.5} y1={-3.5} x2={3.5} y2={3.5} stroke="#f43f5e" strokeWidth={1.3} />
                      <line x1={3.5} y1={-3.5} x2={-3.5} y2={3.5} stroke="#f43f5e" strokeWidth={1.3} />
                    </g>
                  )}
                </g>
              );
            }),
          )}

          {state.recentDrops.map((drop) => {
            const fromPt = positions.get(drop.from);
            const toPt = positions.get(drop.to);
            if (!fromPt || !toPt) return null;
            const span = Math.max(1, drop.deliverAt - drop.sentAt);
            const dropFrac =
              drop.droppedAt <= drop.sentAt
                ? 0.36
                : Math.max(0.28, Math.min(0.84, (drop.droppedAt - drop.sentAt) / span));
            const pt = pointOnCurve(fromPt, toPt, dropFrac);
            const age = Math.max(0, displayTick - drop.droppedAt);
            const opacity = Math.max(0.12, 1 - age / DROP_FADE_TICKS);
            return (
              <g key={`drop-${drop.id}`} transform={`translate(${pt.x}, ${pt.y})`} opacity={opacity}>
                <circle r={7.5} fill="rgba(244, 63, 94, 0.18)" stroke="#f43f5e" strokeWidth={1.1} />
                <line x1={-3.5} y1={-3.5} x2={3.5} y2={3.5} stroke="#fb7185" strokeWidth={1.8} />
                <line x1={3.5} y1={-3.5} x2={-3.5} y2={3.5} stroke="#fb7185" strokeWidth={1.8} />
              </g>
            );
          })}

          {state.inFlight.map((m) => {
            const fromPt = positions.get(m.from);
            const toPt = positions.get(m.to);
            if (!fromPt || !toPt) return null;
            const span = Math.max(1, m.deliverAt - m.sentAt);
            const progress = Math.max(0.08, Math.min(0.92, (displayTick - m.sentAt) / span));
            const pt = pointOnCurve(fromPt, toPt, progress);
            const tailPt = pointOnCurve(fromPt, toPt, Math.max(0.02, progress - 0.11));
            const color = categoryColor(messageCategory(m.msg));
            const isHeartbeat = m.msg.type === "AppendEntries" && m.msg.entries.length === 0;
            const isSelected = selectedMessageId === m.id;
            const radius = isSelected ? 7 : isHeartbeat ? 4 : 5.5;

            return (
              <g
                key={`msg-${m.id}`}
                style={{ cursor: "pointer" }}
                onClick={() => onSelectMessage(m)}
              >
                <line
                  x1={tailPt.x}
                  y1={tailPt.y}
                  x2={pt.x}
                  y2={pt.y}
                  stroke={color}
                  strokeWidth={isHeartbeat ? 1.5 : 2.2}
                  strokeLinecap="round"
                  opacity={0.45}
                />
                {isSelected && (
                  <circle cx={pt.x} cy={pt.y} r={11} fill="none" stroke="#ffffff" strokeWidth={1.5} />
                )}
                <circle
                  cx={pt.x}
                  cy={pt.y}
                  r={radius}
                  fill={color}
                  stroke="#080c12"
                  strokeWidth={1.3}
                />
              </g>
            );
          })}

          {nodeIds.map((id) => {
            const pt = positions.get(id);
            const node = state.nodes[id];
            if (!pt || !node) return null;
            const stroke = roleColor(node.role, node.crashed);
            const isLeader = node.role === "Leader" && !node.crashed;
            const isCandidate = node.role === "Candidate" && !node.crashed;

            return (
              <g key={`node-${id}`} transform={`translate(${pt.x}, ${pt.y})`}>
                {isLeader && (
                  <circle
                    r={NODE_R + 7}
                    fill="rgba(245, 158, 11, 0.12)"
                    stroke="rgba(245, 158, 11, 0.45)"
                    strokeWidth={1.4}
                    filter="url(#glow-amber)"
                  />
                )}
                {isCandidate && (
                  <circle
                    r={NODE_R + 6}
                    fill="none"
                    stroke="rgba(56, 189, 248, 0.55)"
                    strokeWidth={1.4}
                    strokeDasharray="5 4"
                  />
                )}
                <circle
                  r={NODE_R}
                  fill={node.crashed ? "#0b1019" : "#111a29"}
                  stroke={stroke}
                  strokeWidth={isLeader ? 2.6 : 2}
                  strokeDasharray={node.crashed ? "4 3" : undefined}
                />
                {node.crashed && (
                  <g opacity={0.85}>
                    <line x1={-19} y1={-19} x2={19} y2={19} stroke="#ef4444" strokeWidth={2.2} />
                    <line x1={19} y1={-19} x2={-19} y2={19} stroke="#ef4444" strokeWidth={2.2} />
                  </g>
                )}
                <text
                  y={-4}
                  textAnchor="middle"
                  fill={node.crashed ? "#64748b" : "#f1f5f9"}
                  fontSize="13.5"
                  fontWeight="700"
                  fontFamily="var(--font-mono)"
                  textDecoration={node.crashed ? "line-through" : undefined}
                >
                  {node.id}
                </text>
                <text
                  y={12}
                  textAnchor="middle"
                  fill={node.crashed ? "#64748b" : "#94a3b8"}
                  fontSize="10"
                  fontFamily="var(--font-mono)"
                >
                  t{node.term} · c{node.commit_index}
                </text>
                <g transform={`translate(0, ${NODE_R + 13})`}>
                  <rect
                    x={-31}
                    y={-9}
                    width={62}
                    height={16}
                    rx={4}
                    fill={
                      node.crashed
                        ? "rgba(239, 68, 68, 0.18)"
                        : isLeader
                          ? "rgba(245, 158, 11, 0.2)"
                          : isCandidate
                            ? "rgba(56, 189, 248, 0.18)"
                            : "rgba(30, 43, 64, 0.9)"
                    }
                    stroke={
                      node.crashed
                        ? "rgba(239, 68, 68, 0.55)"
                        : isLeader
                          ? "rgba(245, 158, 11, 0.6)"
                          : isCandidate
                            ? "rgba(56, 189, 248, 0.55)"
                            : "#26364f"
                    }
                    strokeWidth={1}
                  />
                  <text
                    y={2.5}
                    textAnchor="middle"
                    fill={
                      node.crashed
                        ? "#fca5a5"
                        : isLeader
                          ? "#fcd34d"
                          : isCandidate
                            ? "#7dd3fc"
                            : "#94a3b8"
                    }
                    fontSize="9"
                    fontWeight="700"
                    letterSpacing="0.06em"
                  >
                    {node.crashed ? "CRASHED" : node.role.toUpperCase()}
                  </text>
                </g>
              </g>
            );
          })}

          {clientIds.map((cid) => {
            const pt = positions.get(cid);
            if (!pt) return null;
            const activeLabel = activeOpByClient.get(cid);
            return (
              <g key={`client-${cid}`} transform={`translate(${pt.x}, ${pt.y})`}>
                <rect
                  x={-52}
                  y={-21}
                  width={104}
                  height={42}
                  rx={7}
                  fill={activeLabel ? "rgba(16, 185, 129, 0.12)" : "#111927"}
                  stroke={activeLabel ? "#34d399" : "#26364f"}
                  strokeWidth={activeLabel ? 1.6 : 1.2}
                />
                <text
                  y={activeLabel ? -3 : 4}
                  textAnchor="middle"
                  fill="#34d399"
                  fontSize="12"
                  fontWeight="700"
                  fontFamily="var(--font-mono)"
                >
                  {cid}
                </text>
                {activeLabel && (
                  <text
                    y={13}
                    textAnchor="middle"
                    fill="#cbd5e1"
                    fontSize="9.5"
                    fontFamily="var(--font-mono)"
                  >
                    {activeLabel.length > 14 ? activeLabel.slice(0, 13) + "…" : activeLabel}
                  </text>
                )}
              </g>
            );
          })}
        </svg>
      </div>

      <div className="cluster-status-strip mono">
        <span>
          Leader:{" "}
          <strong style={{ color: hasSameTermSplitBrain ? "#fb7185" : "#fcd34d" }}>
            {aliveLeaders.length === 0
              ? "none"
              : aliveLeaders.map((l) => `${l.id}(t${l.term})`).join(", ")}
          </strong>
          {hasSameTermSplitBrain && (
            <strong style={{ color: "#fb7185" }}> — SAME-TERM SPLIT BRAIN</strong>
          )}
          {" · "}
          Alive: {nodeIds.length - crashedCount}/{nodeIds.length}
        </span>
        {state.partitions ? (
          <span className="partition-pill">
            PARTITIONED: {state.partitions.map((g) => `[${g.join(",")}]`).join(" ∥ ")}
          </span>
        ) : (
          <span style={{ color: "#64748b" }}>Network connected</span>
        )}
      </div>
    </section>
  );
}
