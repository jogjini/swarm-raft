import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { ClusterView } from "./components/ClusterView";
import { EventInspector } from "./components/EventInspector";
import { Header } from "./components/Header";
import { HistoryView } from "./components/HistoryView";
import { LogView } from "./components/LogView";
import { Timeline } from "./components/Timeline";
import { TraceLoader } from "./components/TraceLoader";
import { parseTrace } from "./trace/load";
import {
  createReplayIndex,
  stateAt,
  type InFlightMessage,
  type ReplayIndex,
} from "./trace/replay";
import type { TraceCatalogEntry } from "./trace/types";

const BASE_TICKS_PER_SEC = 12;

export function App() {
  const [catalog, setCatalog] = useState<TraceCatalogEntry[]>([]);
  const [activeFile, setActiveFile] = useState<string | null>(null);
  const [traceTitle, setTraceTitle] = useState<string>("");
  const [replayIndex, setReplayIndex] = useState<ReplayIndex | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loaderOpen, setLoaderOpen] = useState(false);
  const [windowDragging, setWindowDragging] = useState(false);

  const [displayTick, setDisplayTick] = useState(0);
  const [playing, setPlaying] = useState(false);
  const [speed, setSpeed] = useState(1);
  const [selectedEventIndex, setSelectedEventIndex] = useState<number | null>(null);
  const [selectedMessageId, setSelectedMessageId] = useState<number | null>(null);

  const dragDepthRef = useRef(0);

  const loadRawTrace = useCallback((raw: string, title: string, fileKey: string | null, startTick = 0) => {
    try {
      const parsed = parseTrace(raw);
      const index = createReplayIndex(parsed);
      setReplayIndex(index);
      setTraceTitle(title);
      setActiveFile(fileKey);
      setError(null);
      setPlaying(false);
      setDisplayTick(Math.max(0, startTick));
      setSelectedEventIndex(null);
      setSelectedMessageId(null);
      setLoaderOpen(false);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }, []);

  const loadCatalogEntry = useCallback(
    async (entry: TraceCatalogEntry, startTick = 0) => {
      try {
        const res = await fetch(`./traces/${entry.file}`);
        if (!res.ok) {
          throw new Error(`Failed to fetch ${entry.file} (HTTP ${res.status})`);
        }
        const text = await res.text();
        loadRawTrace(text, entry.title, entry.file, startTick);
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      }
    },
    [loadRawTrace],
  );

  const loadFile = useCallback(
    async (file: File) => {
      try {
        const text = await file.text();
        loadRawTrace(text, file.name, null);
      } catch (err) {
        setError(err instanceof Error ? err.message : String(err));
      }
    },
    [loadRawTrace],
  );

  // Fetch bundled demo catalog and open the trace named in `#trace=<file>&t=<tick>`, else the first.
  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        const res = await fetch("./traces/index.json");
        if (!res.ok) return;
        const list = (await res.json()) as TraceCatalogEntry[];
        if (cancelled || !Array.isArray(list)) return;
        setCatalog(list);
        const params = new URLSearchParams(window.location.hash.slice(1));
        const entry = list.find((e) => e.file === params.get("trace")) ?? list[0];
        if (entry) {
          void loadCatalogEntry(entry, Number(params.get("t")) || 0);
        }
      } catch {
        // Bundled traces are optional; user can still drag-and-drop any trace.
      }
    })();
    return () => {
      cancelled = true;
    };
  }, [loadCatalogEntry]);

  const maxTick = replayIndex?.trace.config.ticks ?? 0;
  const tick = Math.min(maxTick, Math.floor(displayTick));

  // Smooth RAF playback loop.
  useEffect(() => {
    if (!playing || !replayIndex) return;
    let rafId = 0;
    let lastTime = performance.now();

    const frame = (now: number) => {
      const dtSec = Math.min(0.1, (now - lastTime) / 1000);
      lastTime = now;
      setDisplayTick((prev) => {
        const next = prev + dtSec * BASE_TICKS_PER_SEC * speed;
        if (next >= maxTick) {
          setPlaying(false);
          return maxTick;
        }
        return next;
      });
      rafId = requestAnimationFrame(frame);
    };

    rafId = requestAnimationFrame(frame);
    return () => cancelAnimationFrame(rafId);
  }, [playing, speed, maxTick, replayIndex]);

  const seek = useCallback(
    (target: number) => {
      setPlaying(false);
      setDisplayTick(Math.max(0, Math.min(maxTick, Math.round(target))));
    },
    [maxTick],
  );

  const step = useCallback(
    (delta: number) => {
      setPlaying(false);
      setDisplayTick((prev) => Math.max(0, Math.min(maxTick, Math.floor(prev) + delta)));
    },
    [maxTick],
  );

  const togglePlay = useCallback(() => {
    if (!replayIndex) return;
    setPlaying((wasPlaying) => {
      if (!wasPlaying && Math.floor(displayTick) >= maxTick) {
        setDisplayTick(0);
      }
      return !wasPlaying;
    });
  }, [replayIndex, displayTick, maxTick]);

  // Global keyboard shortcuts (Space, ArrowLeft, ArrowRight, Escape).
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape" && loaderOpen) {
        setLoaderOpen(false);
        return;
      }
      if (loaderOpen) return;
      const target = e.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === "INPUT" ||
          target.tagName === "TEXTAREA" ||
          target.tagName === "SELECT")
      ) {
        return;
      }
      if (e.code === "Space") {
        e.preventDefault();
        togglePlay();
      } else if (e.key === "ArrowLeft") {
        e.preventDefault();
        step(e.shiftKey ? -10 : -1);
      } else if (e.key === "ArrowRight") {
        e.preventDefault();
        step(e.shiftKey ? 10 : 1);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [loaderOpen, togglePlay, step]);

  // Global drag-and-drop for .trace.json files.
  useEffect(() => {
    const onDragEnter = (e: DragEvent) => {
      if (!e.dataTransfer?.types.includes("Files")) return;
      e.preventDefault();
      dragDepthRef.current++;
      setWindowDragging(true);
    };
    const onDragOver = (e: DragEvent) => {
      if (!e.dataTransfer?.types.includes("Files")) return;
      e.preventDefault();
    };
    const onDragLeave = (e: DragEvent) => {
      if (!e.dataTransfer?.types.includes("Files")) return;
      dragDepthRef.current = Math.max(0, dragDepthRef.current - 1);
      if (dragDepthRef.current === 0) setWindowDragging(false);
    };
    const onDrop = (e: DragEvent) => {
      e.preventDefault();
      dragDepthRef.current = 0;
      setWindowDragging(false);
      const file = e.dataTransfer?.files[0];
      if (file) void loadFile(file);
    };
    window.addEventListener("dragenter", onDragEnter);
    window.addEventListener("dragover", onDragOver);
    window.addEventListener("dragleave", onDragLeave);
    window.addEventListener("drop", onDrop);
    return () => {
      window.removeEventListener("dragenter", onDragEnter);
      window.removeEventListener("dragover", onDragOver);
      window.removeEventListener("dragleave", onDragLeave);
      window.removeEventListener("drop", onDrop);
    };
  }, [loadFile]);

  const clusterState = useMemo(
    () => (replayIndex ? stateAt(replayIndex, tick) : null),
    [replayIndex, tick],
  );

  const handleJumpToFirstViolation = useCallback(() => {
    if (!replayIndex) return;
    const violationMarker = replayIndex.markers.find((m) => m.kind === "violation");
    if (violationMarker) {
      seek(violationMarker.t);
      return;
    }
    const lin = replayIndex.trace.result.linearizability;
    if (lin.verdict === "not_linearizable" && lin.partition.length > 0) {
      const firstId = lin.partition[0]!;
      const op = replayIndex.trace.history.find((h) => h.id === firstId);
      if (op) seek(op.call);
    }
  }, [replayIndex, seek]);

  const handleSelectMessage = useCallback((msg: InFlightMessage) => {
    setSelectedMessageId(msg.id);
    setSelectedEventIndex(null);
  }, []);

  return (
    <div className="app-shell">
      <Header
        trace={replayIndex?.trace ?? null}
        traceTitle={traceTitle}
        onOpenLoader={() => setLoaderOpen(true)}
        onJumpToFirstViolation={handleJumpToFirstViolation}
      />

      {error && !loaderOpen && (
        <div className="error-banner" role="alert">
          <span>{error}</span>
          <button type="button" className="btn" onClick={() => setError(null)}>
            Dismiss
          </button>
        </div>
      )}

      {replayIndex && clusterState ? (
        <>
          <main className="workspace">
            <div className="primary-grid">
              <ClusterView
                nodeIds={replayIndex.trace.config.nodes}
                clientIds={replayIndex.trace.config.clients}
                state={clusterState}
                displayTick={displayTick}
                selectedMessageId={selectedMessageId}
                onSelectMessage={handleSelectMessage}
              />

              <EventInspector
                index={replayIndex}
                tick={tick}
                selectedEventIndex={selectedEventIndex}
                selectedMessageId={selectedMessageId}
                onSelectEvent={setSelectedEventIndex}
                onClearMessageSelection={() => setSelectedMessageId(null)}
                onSeek={seek}
              />
            </div>

            <LogView nodeIds={replayIndex.trace.config.nodes} state={clusterState} />

            <HistoryView
              clientIds={replayIndex.trace.config.clients}
              history={replayIndex.trace.history}
              ticks={replayIndex.trace.config.ticks}
              displayTick={displayTick}
              linearizability={replayIndex.trace.result.linearizability}
              invariantViolations={replayIndex.trace.result.invariant_violations}
              timeoutByOp={replayIndex.timeoutByOp}
              onSeek={seek}
            />
          </main>

          <Timeline
            tick={tick}
            maxTick={maxTick}
            playing={playing}
            speed={speed}
            markers={replayIndex.markers}
            onTogglePlay={togglePlay}
            onStep={step}
            onSeek={seek}
            onSpeedChange={setSpeed}
          />
        </>
      ) : (
        <main className="workspace">
          <div className="panel">
            <div className="empty-state">
              <p style={{ marginBottom: 12 }}>
                Drop a <code className="mono">.trace.json</code> file anywhere or load a bundled demo trace.
              </p>
              <button
                type="button"
                className="btn btn-primary"
                onClick={() => setLoaderOpen(true)}
              >
                Open Trace Loader
              </button>
            </div>
          </div>
        </main>
      )}

      <TraceLoader
        open={loaderOpen}
        catalog={catalog}
        activeFile={activeFile}
        error={error}
        onClose={() => setLoaderOpen(false)}
        onSelectCatalog={(entry) => void loadCatalogEntry(entry)}
        onLoadFile={(file) => void loadFile(file)}
      />

      {windowDragging && (
        <div className="drop-overlay">
          <div className="drop-overlay-card">
            <h2>Drop trace file to replay</h2>
            <p className="mono">.trace.json (SWARM Trace Format v1)</p>
          </div>
        </div>
      )}
    </div>
  );
}
