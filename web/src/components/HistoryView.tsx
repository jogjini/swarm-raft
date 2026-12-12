import { useEffect, useMemo, useState } from "react";
import { formatHistoryOp, formatOp, formatOpResult } from "../trace/format";
import type { HistoryOp, InvariantViolation, LinearizabilityResult } from "../trace/types";
import {
  computeTickMarks,
  computeTimeWindow,
  DEFAULT_HISTORY_HALF_WINDOW,
  HISTORY_ZOOM_PRESETS,
  packWindowOps,
  summarizeLinearizabilityViolation,
  type PackedWindowOp,
} from "./historyWindow";

interface HistoryViewProps {
  clientIds: readonly string[];
  history: readonly HistoryOp[];
  ticks: number;
  displayTick: number;
  linearizability: LinearizabilityResult;
  invariantViolations: readonly InvariantViolation[];
  timeoutByOp?: ReadonlyMap<number, number>;
  onSeek: (tick: number) => void;
}

export function HistoryView({
  clientIds,
  history,
  ticks,
  displayTick,
  linearizability,
  invariantViolations,
  timeoutByOp,
  onSeek,
}: HistoryViewProps) {
  const [hoveredOpId, setHoveredOpId] = useState<number | null>(null);
  const [pinPrefix, setPinPrefix] = useState(false);
  const [detailsOpen, setDetailsOpen] = useState(false);
  const [halfWindow, setHalfWindow] = useState<number | null>(DEFAULT_HISTORY_HALF_WINDOW);

  useEffect(() => {
    setDetailsOpen(false);
  }, [linearizability]);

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

  const violationSummary = useMemo(
    () =>
      linearizability.verdict === "not_linearizable"
        ? summarizeLinearizabilityViolation(linearizability, opById)
        : null,
    [linearizability, opById],
  );

  const timeWindow = useMemo(
    () => computeTimeWindow(displayTick, ticks, halfWindow),
    [displayTick, ticks, halfWindow],
  );

  const tickMarks = useMemo(() => computeTickMarks(timeWindow, 6), [timeWindow]);

  const opsByClient = useMemo(() => {
    const grouped = new Map<string, HistoryOp[]>();
    for (const c of clientIds) grouped.set(c, []);
    for (const op of history) {
      const arr = grouped.get(op.client) ?? [];
      arr.push(op);
      grouped.set(op.client, arr);
    }
    return grouped;
  }, [clientIds, history]);

  const { packedByClient, visibleOpCount } = useMemo(() => {
    const packed = new Map<string, { items: PackedWindowOp[]; rowCount: number }>();
    let count = 0;
    for (const [cid, ops] of opsByClient) {
      const res = packWindowOps(ops, ticks, timeWindow, timeoutByOp);
      packed.set(cid, res);
      count += res.items.length;
    }
    return { packedByClient: packed, visibleOpCount: count };
  }, [opsByClient, ticks, timeWindow, timeoutByOp]);

  const visibleViolations = useMemo(
    () =>
      invariantViolations.filter(
        (v) => v.t >= timeWindow.start && v.t <= timeWindow.end,
      ),
    [invariantViolations, timeWindow],
  );

  const showPrefix =
    isViolation &&
    (pinPrefix ||
      (hoveredOpId !== null &&
        (partitionSet.has(hoveredOpId) || prefixOrderMap.has(hoveredOpId))));

  const activeOp = hoveredOpId !== null ? opById.get(hoveredOpId) ?? null : null;
  const activeOpTimeout = activeOp ? timeoutByOp?.get(activeOp.id) : undefined;
  const playheadPct = Math.max(
    0,
    Math.min(100, ((displayTick - timeWindow.start) / timeWindow.span) * 100),
  );

  return (
    <section className="panel" aria-label="Client operation history">
      <div className="panel-header">
        <h2 className="panel-title">
          Client History
          <span className="panel-subtitle mono">
            t={Math.round(timeWindow.start)}–{Math.round(timeWindow.end)} ·{" "}
            {timeWindow.isFull
              ? `${history.length} ops`
              : `${visibleOpCount}/${history.length} ops`}{" "}
            · click any bar to seek
          </span>
        </h2>
        <div className="transport-group">
          <div className="speed-group mono" role="group" aria-label="History window zoom">
            {HISTORY_ZOOM_PRESETS.map((preset) => (
              <button
                key={preset.id}
                type="button"
                className={`speed-btn${halfWindow === preset.halfWindow ? " active" : ""}`}
                onClick={() => setHalfWindow(preset.halfWindow)}
                title={
                  preset.halfWindow === null
                    ? "Show full simulation run"
                    : `Show ±${preset.halfWindow} ticks around playhead`
                }
              >
                {preset.label}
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

      {isViolation && violationSummary && (
        <div className="violation-banner">
          <div className="violation-banner-top">
            <span className="violation-title">
              ✗ Not linearizable: no valid order exists
              {violationSummary.partitionCount > 0 && (
                <>
                  {" "}
                  for the {violationSummary.partitionCount}{" "}
                  {violationSummary.partitionCount === 1 ? "operation" : "operations"}
                  {violationSummary.keys.length > 0 && (
                    <>
                      {" "}
                      on {violationSummary.keys.length === 1 ? "key" : "keys"}{" "}
                      {violationSummary.keys.map((k, idx) => (
                        <span key={k}>
                          {idx > 0 ? ", " : ""}
                          <code className="violation-key mono">{k}</code>
                        </span>
                      ))}
                    </>
                  )}
                </>
              )}
              ; the search got stuck after {violationSummary.prefixCount}{" "}
              {violationSummary.prefixCount === 1 ? "operation" : "operations"}.
            </span>

            <button
              type="button"
              className="btn violation-details-btn"
              aria-expanded={detailsOpen}
              onClick={() => setDetailsOpen((open) => !open)}
            >
              {detailsOpen ? "Hide details" : "Show details"}
            </button>
          </div>

          {detailsOpen && (
            <div className="violation-details">
              <div className="violation-partition-list mono">
                <span className="violation-details-label">
                  partition ({linearizability.partition.length}):
                </span>{" "}
                {linearizability.partition.map((id) => `#${id}`).join(", ")}
              </div>
              <div className="prefix-chain mono">
                <span className="violation-details-label">
                  longest_prefix ({linearizability.longest_prefix.length}):
                </span>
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
        </div>
      )}

      <div className="history-body">
        {clientIds.length === 0 ? (
          <div className="empty-state">No clients configured in this trace.</div>
        ) : (
          <div className="history-lanes">
            <div className="history-axis-row">
              <span className="history-axis-spacer mono">tick</span>
              <div className="history-axis-track mono" aria-hidden="true">
                {tickMarks.map((mark) => {
                  const pct = ((mark - timeWindow.start) / timeWindow.span) * 100;
                  if (pct < 2 || pct > 98) return null;
                  return (
                    <span
                      key={mark}
                      className="history-axis-label"
                      style={{ left: `${pct}%` }}
                    >
                      {mark}
                    </span>
                  );
                })}
              </div>
            </div>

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
                    {tickMarks.map((mark) => {
                      const pct = ((mark - timeWindow.start) / timeWindow.span) * 100;
                      return (
                        <div
                          key={`grid-${mark}`}
                          className="history-gridline"
                          style={{ left: `${pct}%` }}
                        />
                      );
                    })}

                    {visibleViolations.map((v, vi) => (
                      <div
                        key={`vline-${vi}`}
                        className="history-violation-line"
                        style={{
                          left: `${((v.t - timeWindow.start) / timeWindow.span) * 100}%`,
                        }}
                        title={`t=${v.t} ${v.invariant}: ${v.detail}`}
                      />
                    ))}

                    {items.map(({ op: h, row, projection }) => {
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
                      if (projection.clippedLeft) classes.push("clipped-left");
                      if (projection.clippedRight) classes.push("clipped-right");

                      const endDesc =
                        h.ret !== null
                          ? String(h.ret)
                          : timeoutByOp?.has(h.id)
                            ? `${timeoutByOp.get(h.id)} timeout`
                            : "∞";

                      return (
                        <button
                          key={h.id}
                          type="button"
                          className={classes.join(" ")}
                          style={{
                            left: `${projection.leftPct}%`,
                            width: `${projection.widthPct}%`,
                            top: 3 + row * 24,
                          }}
                          title={`#${h.id} (${h.client}) [${h.call}..${endDesc}] ${label}`}
                          onMouseEnter={() => setHoveredOpId(h.id)}
                          onMouseLeave={() => setHoveredOpId(null)}
                          onClick={() => onSeek(h.call)}
                        >
                          {showPrefix && prefixRank !== undefined && (
                            <span className="prefix-step-tag">{prefixRank}</span>
                          )}
                          <span className="history-op-label">{label}</span>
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
                  : activeOpTimeout !== undefined
                    ? `timed out t=${activeOpTimeout} (indeterminate)`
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
