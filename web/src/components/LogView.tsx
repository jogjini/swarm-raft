import { useState } from "react";
import { termColor } from "../trace/format";
import type { ClusterState } from "../trace/replay";
import type { TraceLogEntry } from "../trace/types";

interface LogViewProps {
  nodeIds: readonly string[];
  state: ClusterState;
}

interface HoveredEntry {
  nodeId: string;
  entry: TraceLogEntry;
  committed: boolean;
}

export function LogView({ nodeIds, state }: LogViewProps) {
  const [hovered, setHovered] = useState<HoveredEntry | null>(null);

  return (
    <section className="panel" aria-label="Replicated logs">
      <div className="panel-header">
        <h2 className="panel-title">
          Replicated Logs
          <span className="panel-subtitle">
            solid = committed · dashed = uncommitted · colored by term
          </span>
        </h2>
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
            <span style={{ color: "#64748b" }}>Hover a log entry to inspect command</span>
          )}
        </div>
      </div>

      <div className="log-rows">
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
            <div key={id} className="log-row">
              <div className="log-node-meta mono">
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

              <div className="log-cells">
                {node.log.length === 0 ? (
                  <span className="log-empty">empty</span>
                ) : (
                  node.log.map((entry) => {
                    const committed = entry.index <= node.commit_index;
                    const color = termColor(entry.term);
                    return (
                      <div
                        key={`${id}-${entry.index}-${entry.term}`}
                        className={`log-cell mono${committed ? "" : " uncommitted"}`}
                        style={{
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
                  })
                )}
              </div>
            </div>
          );
        })}
      </div>
    </section>
  );
}
