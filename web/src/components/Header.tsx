import type { Trace } from "../trace/types";

interface HeaderProps {
  trace: Trace | null;
  traceTitle: string;
  onOpenLoader: () => void;
  onJumpToFirstViolation: () => void;
}

export function Header({
  trace,
  traceTitle,
  onOpenLoader,
  onJumpToFirstViolation,
}: HeaderProps) {
  const enabledBugs = trace
    ? Object.entries(trace.config.bugs)
        .filter(([, enabled]) => enabled)
        .map(([name]) => name)
    : [];

  const verdict = trace?.result.linearizability.verdict;
  const invCount = trace?.result.invariant_violations.length ?? 0;
  const hasViolation = verdict === "not_linearizable" || invCount > 0;

  return (
    <header className="app-header">
      <div className="brand-group">
        <div className="brand-logo" aria-hidden="true">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none">
            <polygon
              points="12,2.5 20.5,7.5 20.5,16.5 12,21.5 3.5,16.5 3.5,7.5"
              stroke="#38bdf8"
              strokeWidth="1.8"
              fill="rgba(56,189,248,0.12)"
            />
            <circle cx="12" cy="7.5" r="2.2" fill="#f59e0b" />
            <circle cx="7.8" cy="14.8" r="1.8" fill="#38bdf8" />
            <circle cx="16.2" cy="14.8" r="1.8" fill="#34d399" />
            <path
              d="M12 9.7L8.8 13.4M12 9.7L15.2 13.4M9.6 14.8H14.4"
              stroke="#94a3b8"
              strokeWidth="1.2"
            />
          </svg>
        </div>
        <h1 className="brand-title">SWARM</h1>
        <span className="brand-sub">{traceTitle || "Raft Simulation Visualizer"}</span>
      </div>

      {trace && (
        <div className="header-meta">
          <span className="meta-pill mono">
            seed <strong>{trace.seed}</strong>
          </span>
          <span className="meta-pill mono">
            <strong>{trace.config.nodes.length}</strong> nodes ·{" "}
            <strong>{trace.config.clients.length}</strong> clients ·{" "}
            <strong>{trace.config.ticks}</strong> ticks
          </span>
          <span className="meta-pill mono">
            delay {trace.config.network.min_delay}–{trace.config.network.max_delay}t · drop{" "}
            {(trace.config.network.drop_rate * 100).toFixed(0)}%
          </span>
          {enabledBugs.map((bug) => (
            <span key={bug} className="meta-pill bug-pill mono" title="Injected Raft bug">
              bug:{bug}
            </span>
          ))}
        </div>
      )}

      <div className="header-actions">
        {trace && verdict === "linearizable" && invCount === 0 && (
          <span className="verdict-badge ok" title="Linearizability & safety checks passed">
            ✓ Linearizable
          </span>
        )}
        {trace && hasViolation && (
          <button
            type="button"
            className="verdict-badge violation"
            onClick={onJumpToFirstViolation}
            title="Jump to first safety violation"
          >
            ✗ {verdict === "not_linearizable" ? "Not Linearizable" : "Invariant Violation"}
            {invCount > 0 ? ` (${invCount})` : ""}
          </button>
        )}
        {trace && verdict === "unknown" && invCount === 0 && (
          <span className="verdict-badge unknown">? Verdict Unknown</span>
        )}
        <button type="button" className="btn btn-primary" onClick={onOpenLoader}>
          Load Trace
        </button>
      </div>
    </header>
  );
}
