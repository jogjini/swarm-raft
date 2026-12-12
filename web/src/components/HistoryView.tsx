import { useMemo, useState } from "react";
import { formatHistoryOp, formatOp, formatOpResult } from "../trace/format";
import type { HistoryOp, InvariantViolation, LinearizabilityResult } from "../trace/types";

interface HistoryViewProps {
  clientIds: readonly string[];
  history: readonly HistoryOp[];
  ticks: number;
  displayTick: number;
  linearizability: LinearizabilityResult;
  invariantViolations: readonly InvariantViolation[];
  onSeek: (tick: number) => void;
}

const ZOOM_LEVELS = [1, 2, 4] as const;

interface PackedOp {
  op: HistoryOp;
  row: number;
}

/** Pack overlapping ops (e.g. indeterminate ops extending to ticks) onto separate sub-rows. */
function packClientOps(ops: readonly HistoryOp[], ticks: number): {
  items: PackedOp[];
  rowCount: number;
} {
  const sorted = [...ops].sort((a, b) => a.call - b.call || a.id - b.id);
  const rowEnds: number[] = [];
  const items: PackedOp[] = [];

  for (const op of sorted) {
    const end = op.ret ?? ticks;
    let placed = -1;
    for (let r = 0; r < rowEnds.length; r++) {
      if (rowEnds[r]! <= op.call) {
        placed = r;
        rowEnds[r] = end;
        break;
      }
    }
    if (placed === -1) {
      placed = rowEnds.length;
      rowEnds.push(end);
    }
    items.push({ op, row: placed });
  }
  return { items, rowCount: Math.max(1, rowEnds.length) };
}

export function HistoryView({
  clientIds,
  history,
  ticks,
  displayTick,
  linearizability,
  invariantViolations,
  onSeek,
}: HistoryViewProps) {
  const [hoveredOpId, setHoveredOpId] = useState<number | null>(null);
  const [pinPrefix, setPinPrefix] = useState(false);
  const [zoom, setZoom] = useState<number>(1);

  const isViolation = linearizability.verdict === "not_linearizable";
  const partitionSet = useMemo(
    () =>
      new Set(
        linearizability.verdict === "not_linearizable" ? linearizability.partition : [],
      ),
    [linearizability],
  );

  const prefixOrderMap = useMemo(() => {
    const map = new Map<number, number>();
    if (linearizability.verdict === "not_linearizable") {
      linearizability.longest_prefix.forEach((id, i) => {
        map.set(id, i + 1);
      });
    }
    return map;
  }, [linearizability]);

  const opById = useMemo(() => {
    const map = new Map<number, HistoryOp>();
    for (const op of history) map.set(op.id, op);
    return map;
  }, [history]);

  const packedByClient = useMemo(() => {
    const grouped = new Map<string, HistoryOp[]>();
    for (const c of clientIds) grouped.set(c, []);
    for (const op of history) {
      const arr = grouped.get(op.client) ?? [];
      arr.push(op);
      grouped.set(op.client, arr);
    }
    const packed = new Map<string, { items: PackedOp[]; rowCount: number }>();
    for (const [cid, ops] of grouped) {
      packed.set(cid, packClientOps(ops, ticks));
    }
    return packed;
  }, [clientIds, history, ticks]);

  const showPrefix =
    isViolation &&
    (pinPrefix ||
      (hoveredOpId !== null &&
        (partitionSet.has(hoveredOpId) || prefixOrderMap.has(hoveredOpId))));

  const activeOp = hoveredOpId !== null ? opById.get(hoveredOpId) ?? null : null;
  const safeTicks = Math.max(1, ticks);
  const playheadPct = Math.max(0, Math.min(100, (displayTick / safeTicks) * 100));

  return (
    <section className="panel" aria-label="Client operation history">
      <div className="panel-header">
        <h2 className="panel-title">
          Client History
          <span className="panel-subtitle mono">
            {history.length} ops · click any bar to jump to invocation
          </span>
        </h2>
        <div className="transport-group">
          <div className="speed-group mono" role="group" aria-label="History zoom">
            {ZOOM_LEVELS.map((z) => (
              <button
                key={z}
                type="button"
                className={`speed-btn${zoom === z ? " active" : ""}`}
                onClick={() => setZoom(z)}
              >
                {z}×
              </button>
            ))}
          </div>
          {isViolation && (
            <button
              type="button"
              className={`btn${pinPrefix ? " btn-primary" : ""}`}
              onClick={() => setPinPrefix((v) => !v)}
            >
              {pinPrefix ? "Hide" : "Highlight"} longest_prefix (
              {linearizability.longest_prefix.length})
            </button>
          )}
        </div>
      </div>

      {isViolation && (
        <div className="violation-banner">
          <div className="violation-banner-top">
            <span className="violation-title">
              ✗ Linearizability Violation — no valid sequential ordering exists for ops{" "}
              <span className="mono">
                [{linearizability.partition.map((id) => `#${id}`).join(", ")}]
              </span>
            </span>
            <span className="panel-subtitle">
              Hover highlighted ops or click chips below to inspect the longest linearizable prefix
            </span>
          </div>
          <div className="prefix-chain mono">
            <span>longest_prefix:</span>
            {linearizability.longest_prefix.map((id, i) => {
              const op = opById.get(id);
              const inPart = partitionSet.has(id);
              return (
                <button
                  key={`pfx-${id}`}
                  type="button"
                  className={`prefix-chip${inPart ? " in-partition" : ""}`}
                  onMouseEnter={() => setHoveredOpId(id)}
                  onMouseLeave={() => setHoveredOpId(null)}
                  onClick={() => op && onSeek(op.call)}
                >
                  {i + 1}. #{id} {op ? formatOp(op.op) : ""}
                </button>
              );
            })}
          </div>
        </div>
      )}

      <div className="history-body">
        {clientIds.length === 0 ? (
          <div className="empty-state">No clients configured in this trace.</div>
        ) : (
          <div className="history-scroll">
            <div className="history-lanes" style={{ minWidth: `${zoom * 100}%` }}>
              {clientIds.map((cid) => {
                const { items, rowCount } = packedByClient.get(cid) ?? {
                  items: [],
                  rowCount: 1,
                };
                const trackHeight = rowCount * 24 + 4;
                return (
                  <div key={cid} className="history-lane">
                    <span className="history-client-label mono">{cid}</span>
                    <div className="history-track" style={{ height: trackHeight }}>
                      {invariantViolations.map((v, vi) => (
                        <div
                          key={`vline-${vi}`}
                          className="history-violation-line"
                          style={{ left: `${(v.t / safeTicks) * 100}%` }}
                          title={`t=${v.t} ${v.invariant}: ${v.detail}`}
                        />
                      ))}

                      {items.map(({ op: h, row }) => {
                        const leftPct = (h.call / safeTicks) * 100;
                        const endTick = h.ret ?? ticks;
                        const widthPct = Math.max(0.8, ((endTick - h.call) / safeTicks) * 100);
                        const indeterminate = h.ret === null;
                        const inPartition = partitionSet.has(h.id);
                        const prefixRank = prefixOrderMap.get(h.id);
                        const label = formatHistoryOp(h);

                        const classes = ["history-op", "mono"];
                        if (indeterminate) classes.push("indeterminate");
                        if (inPartition) classes.push("partition-bad");
                        if (showPrefix && prefixRank !== undefined) {
                          classes.push("prefix-highlight");
                        }

                        return (
                          <button
                            key={h.id}
                            type="button"
                            className={classes.join(" ")}
                            style={{
                              left: `${leftPct}%`,
                              width: `${widthPct}%`,
                              top: 3 + row * 24,
                            }}
                            title={`#${h.id} (${h.client}) [${h.call}..${
                              h.ret ?? "∞"
                            }] ${label}`}
                            onMouseEnter={() => setHoveredOpId(h.id)}
                            onMouseLeave={() => setHoveredOpId(null)}
                            onClick={() => onSeek(h.call)}
                          >
                            {showPrefix && prefixRank !== undefined && (
                              <span className="prefix-step-tag">{prefixRank}</span>
                            )}
                            <span>{label}</span>
                          </button>
                        );
                      })}

                      <div
                        className="history-playhead"
                        style={{ left: `${playheadPct}%` }}
                      />
                    </div>
                  </div>
                );
              })}
            </div>
          </div>
        )}

        <div className="history-detail-bar mono">
          {activeOp ? (
            <>
              <span>
                <strong style={{ color: "#e6edf7" }}>#{activeOp.id}</strong> ({activeOp.client}){" "}
                <span style={{ color: "#7dd3fc" }}>{formatOp(activeOp.op)}</span> →{" "}
                <strong style={{ color: activeOp.result ? "#34d399" : "#fbbf24" }}>
                  {activeOp.result ? formatOpResult(activeOp.result) : "indeterminate"}
                </strong>
              </span>
              <span>
                call t={activeOp.call} ·{" "}
                {activeOp.ret !== null
                  ? `ret t=${activeOp.ret} (${activeOp.ret - activeOp.call}t)`
                  : "timed out / indeterminate"}
                {partitionSet.has(activeOp.id) && (
                  <strong style={{ color: "#fb7185", marginLeft: 8 }}>
                    [in failing partition]
                  </strong>
                )}
                {prefixOrderMap.has(activeOp.id) && (
                  <strong style={{ color: "#38bdf8", marginLeft: 8 }}>
                    [longest_prefix #{prefixOrderMap.get(activeOp.id)}]
                  </strong>
                )}
              </span>
            </>
          ) : (
            <span>
              Hover an operation to inspect details ·{" "}
              {invariantViolations.length > 0
                ? `${invariantViolations.length} invariant violation(s) marked in red`
                : "No invariant violations recorded"}
            </span>
          )}
        </div>
      </div>
    </section>
  );
}
