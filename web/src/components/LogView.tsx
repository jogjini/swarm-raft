import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { termColor } from "../trace/format";
import type { ClusterState } from "../trace/replay";
import type { TraceLogEntry } from "../trace/types";
import {
  computeLogBounds,
  computeLogWindow,
  entryAtLogIndex,
  formatLogRange,
  LOG_CELL_GAP,
  LOG_CELL_STRIDE,
  LOG_CELL_WIDTH,
  scrollLeftForLogIndex,
} from "./logWindow";

interface LogViewProps {
  nodeIds: readonly string[];
  state: ClusterState;
}

interface HoveredEntry {
  nodeId: string;
  entry: TraceLogEntry;
  committed: boolean;
}

const FALLBACK_VIEWPORT_WIDTH = 1200;

export function LogView({ nodeIds, state }: LogViewProps) {
  const [hovered, setHovered] = useState<HoveredEntry | null>(null);
  const [followTail, setFollowTail] = useState(true);
  const [scrollLeft, setScrollLeft] = useState(0);
  const [viewportWidth, setViewportWidth] = useState(FALLBACK_VIEWPORT_WIDTH);

  const scrollRef = useRef<HTMLDivElement | null>(null);
  const expectedScrollRef = useRef<number | null>(null);

  // Reset to following the tail whenever a different trace's node list is loaded.
  useEffect(() => {
    setFollowTail(true);
  }, [nodeIds]);

  const { maxIndex, nodeLastIndex } = useMemo(
    () => computeLogBounds(nodeIds, state.nodes),
    [nodeIds, state.nodes],
  );

  // Measure horizontal scroll viewport width before paint and on resize.
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const measure = () => {
      if (el.clientWidth > 0) {
        setViewportWidth(el.clientWidth);
      }
    };
    measure();

    if (typeof ResizeObserver !== "undefined") {
      const ro = new ResizeObserver(measure);
      ro.observe(el);
      return () => ro.disconnect();
    }
    window.addEventListener("resize", measure);
    return () => window.removeEventListener("resize", measure);
  }, []);

  // When following the tail, pin effective scroll position to the right edge deterministically.
  const requestedScroll = followTail ? Number.MAX_SAFE_INTEGER : scrollLeft;
  const logWindow = useMemo(
    () =>
      computeLogWindow({
        maxIndex,
        scrollLeft: requestedScroll,
        viewportWidth,
        cellWidth: LOG_CELL_WIDTH,
        cellGap: LOG_CELL_GAP,
      }),
    [maxIndex, requestedScroll, viewportWidth],
  );

  // Sync DOM scrollLeft when auto-following the tail or when maxScrollLeft shrinks.
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const target = followTail
      ? logWindow.maxScrollLeft
      : Math.min(el.scrollLeft, logWindow.maxScrollLeft);
    if (Math.abs(el.scrollLeft - target) >= 1) {
      expectedScrollRef.current = target;
      el.scrollLeft = target;
      setScrollLeft(target);
    }
  }, [followTail, logWindow.maxScrollLeft, viewportWidth, maxIndex]);

  const handleScroll = useCallback(() => {
    const el = scrollRef.current;
    if (!el) return;
    const current = el.scrollLeft;
    if (
      expectedScrollRef.current !== null &&
      Math.abs(current - expectedScrollRef.current) <= 2
    ) {
      expectedScrollRef.current = null;
      setScrollLeft(current);
      return;
    }
    expectedScrollRef.current = null;
    setScrollLeft(current);
    const atTail =
      logWindow.maxScrollLeft <= 0 || logWindow.maxScrollLeft - current <= 8;
    setFollowTail(atTail);
  }, [logWindow.maxScrollLeft]);

  const jumpToTail = useCallback(() => {
    setFollowTail(true);
    const el = scrollRef.current;
    if (el) {
      expectedScrollRef.current = logWindow.maxScrollLeft;
      el.scrollLeft = logWindow.maxScrollLeft;
      setScrollLeft(logWindow.maxScrollLeft);
    }
  }, [logWindow.maxScrollLeft]);

  const jumpToIndex = useCallback(
    (index: number) => {
      const target = scrollLeftForLogIndex(
        index,
        viewportWidth,
        logWindow.maxScrollLeft,
        LOG_CELL_STRIDE,
      );
      setFollowTail(logWindow.maxScrollLeft - target <= 8);
      setScrollLeft(target);
      const el = scrollRef.current;
      if (el) {
        expectedScrollRef.current = target;
        el.scrollLeft = target;
      }
    },
    [viewportWidth, logWindow.maxScrollLeft],
  );

  const visibleIndices = useMemo(() => {
    const list: number[] = [];
    if (logWindow.renderStart > 0 && logWindow.renderEnd >= logWindow.renderStart) {
      for (let i = logWindow.renderStart; i <= logWindow.renderEnd; i++) {
        list.push(i);
      }
    }
    return list;
  }, [logWindow.renderStart, logWindow.renderEnd]);

  const rangeLabel = formatLogRange(
    logWindow.visibleStart,
    logWindow.visibleEnd,
    maxIndex,
  );

  return (
    <section className="panel" aria-label="Replicated logs">
      <div className="panel-header">
        <h2 className="panel-title">
          Replicated Logs
          <span className="log-range-badge mono">{rangeLabel}</span>
          <span className="panel-subtitle">
            solid = committed · dashed = uncommitted · colored by term
          </span>
        </h2>
        <div className="log-header-right">
          {!followTail && maxIndex > 0 && (
            <button
              type="button"
              className="btn log-follow-btn"
              onClick={jumpToTail}
              title="Resume following the latest log entries"
            >
              Follow tail →
            </button>
          )}
          <div className="log-hover-bar mono">
            {hovered ? (
              <>
                <strong style={{ color: "#e6edf7" }}>{hovered.nodeId}</strong>
                <span>idx {hovered.entry.index}</span>
                <span style={{ color: termColor(hovered.entry.term) }}>
                  term {hovered.entry.term}
                </span>
                <span style={{ color: "#7dd3fc" }}>{hovered.entry.label}</span>
                <span
                  style={{
                    color: hovered.committed ? "#34d399" : "#fbbf24",
                  }}
                >
                  {hovered.committed ? "committed" : "uncommitted"}
                </span>
              </>
            ) : (
              <span style={{ color: "#64748b" }}>
                Hover a log entry to inspect command
              </span>
            )}
          </div>
        </div>
      </div>

      <div className="log-grid-wrap">
        <div className="log-meta-col">
          {nodeIds.map((id) => {
            const node = state.nodes[id];
            if (!node) return null;
            const dotColor = node.crashed
              ? "#ef4444"
              : node.role === "Leader"
                ? "#f59e0b"
                : node.role === "Candidate"
                  ? "#38bdf8"
                  : "#64748b";
            return (
              <div key={id} className="log-node-meta mono">
                <span className="role-dot" style={{ background: dotColor }} />
                <strong
                  style={{
                    color: node.crashed ? "#64748b" : "#e6edf7",
                    textDecoration: node.crashed ? "line-through" : undefined,
                  }}
                >
                  {node.id}
                </strong>
                <span className="log-ci-tag" title="Commit index">
                  ci:{node.commit_index}
                </span>
              </div>
            );
          })}
        </div>

        <div className="log-scroll-wrap">
          <div
            ref={scrollRef}
            className="log-scroll"
            onScroll={handleScroll}
            aria-label="Aligned node logs"
          >
            <div
              className="log-track-canvas"
              style={{ width: Math.max(logWindow.totalWidth, 1) }}
            >
              {nodeIds.map((id) => {
                const node = state.nodes[id];
                if (!node) return null;
                const lastIdx = nodeLastIndex[id] ?? 0;

                if (maxIndex === 0) {
                  return (
                    <div key={id} className="log-track-row">
                      <span className="log-empty">empty</span>
                    </div>
                  );
                }

                const isLagging = lastIdx > 0 && lastIdx < logWindow.visibleStart;
                const isEmptyNode = lastIdx === 0;
                const overlayLeft = logWindow.scrollLeft + (logWindow.scrollLeft > 4 ? 14 : 4);

                return (
                  <div key={id} className="log-track-row">
                    <div
                      className="log-cells"
                      style={{ transform: `translateX(${logWindow.offsetLeft}px)` }}
                    >
                      {visibleIndices.map((idx) => {
                        const entry = entryAtLogIndex(node.log, idx);
                        if (!entry) {
                          return (
                            <div
                              key={`${id}-gap-${idx}`}
                              className="log-cell-gap"
                              style={{ width: LOG_CELL_WIDTH }}
                              aria-hidden="true"
                            />
                          );
                        }

                        const committed = entry.index <= node.commit_index;
                        const color = termColor(entry.term);
                        return (
                          <div
                            key={`${id}-${entry.index}-${entry.term}`}
                            className={`log-cell mono${committed ? "" : " uncommitted"}`}
                            style={{
                              width: LOG_CELL_WIDTH,
                              backgroundColor: committed ? `${color}2b` : `${color}14`,
                              borderColor: committed ? color : `${color}99`,
                              borderLeftWidth: committed ? "3px" : "1px",
                            }}
                            title={`#${entry.index} (term ${entry.term}): ${entry.label} [${
                              committed ? "committed" : "uncommitted"
                            }]`}
                            onMouseEnter={() =>
                              setHovered({ nodeId: id, entry, committed })
                            }
                            onMouseLeave={() => setHovered(null)}
                          >
                            <span className="log-cell-idx">{entry.index}</span>
                            <span className="log-cell-term">t{entry.term}</span>
                          </div>
                        );
                      })}
                    </div>

                    {isLagging && (
                      <button
                        type="button"
                        className="log-lag-chip mono"
                        style={{ left: overlayLeft }}
                        onClick={() => jumpToIndex(lastIdx)}
                        title={`Scroll left to ${id}'s last log entry (#${lastIdx})`}
                      >
                        ← last #{lastIdx}
                      </button>
                    )}

                    {isEmptyNode && (
                      <span
                        className="log-empty-overlay mono"
                        style={{ left: overlayLeft }}
                      >
                        empty
                      </span>
                    )}
                  </div>
                );
              })}
            </div>
          </div>
          {logWindow.scrollLeft > 4 && (
            <div className="log-scroll-fade log-scroll-fade-left" aria-hidden="true" />
          )}
          {logWindow.maxScrollLeft - logWindow.scrollLeft > 4 && (
            <div className="log-scroll-fade log-scroll-fade-right" aria-hidden="true" />
          )}
        </div>
      </div>
    </section>
  );
}
