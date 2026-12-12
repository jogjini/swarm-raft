import type { TimelineMarker } from "../trace/replay";

const SPEEDS = [0.25, 0.5, 1, 2, 4, 8, 16] as const;

interface TimelineProps {
  tick: number;
  maxTick: number;
  playing: boolean;
  speed: number;
  markers: readonly TimelineMarker[];
  onTogglePlay: () => void;
  onStep: (delta: number) => void;
  onSeek: (tick: number) => void;
  onSpeedChange: (speed: number) => void;
}

export function Timeline({
  tick,
  maxTick,
  playing,
  speed,
  markers,
  onTogglePlay,
  onStep,
  onSeek,
  onSpeedChange,
}: TimelineProps) {
  const safeMax = Math.max(1, maxTick);

  const prevMarker = () => {
    for (let i = markers.length - 1; i >= 0; i--) {
      if (markers[i]!.t < tick) {
        onSeek(markers[i]!.t);
        return;
      }
    }
    onSeek(0);
  };

  const nextMarker = () => {
    for (const m of markers) {
      if (m.t > tick) {
        onSeek(m.t);
        return;
      }
    }
    onSeek(maxTick);
  };

  return (
    <footer className="timeline-bar" aria-label="Playback timeline">
      <div className="timeline-controls">
        <div className="transport-group">
          <button
            type="button"
            className="btn btn-icon"
            onClick={prevMarker}
            title="Jump to previous event marker"
          >
            ⏮
          </button>
          <button
            type="button"
            className="btn btn-icon"
            onClick={() => onStep(-1)}
            disabled={tick <= 0}
            title="Step back 1 tick (←)"
          >
            ◀
          </button>
          <button
            type="button"
            className="btn btn-primary"
            style={{ minWidth: 78 }}
            onClick={onTogglePlay}
            title="Play / Pause (Space)"
          >
            {playing ? "❚❚ Pause" : "▶ Play"}
          </button>
          <button
            type="button"
            className="btn btn-icon"
            onClick={() => onStep(1)}
            disabled={tick >= maxTick}
            title="Step forward 1 tick (→)"
          >
            ▶
          </button>
          <button
            type="button"
            className="btn btn-icon"
            onClick={nextMarker}
            title="Jump to next event marker"
          >
            ⏭
          </button>

          <div className="speed-group mono" role="group" aria-label="Playback speed">
            {SPEEDS.map((s) => (
              <button
                key={s}
                type="button"
                className={`speed-btn${speed === s ? " active" : ""}`}
                onClick={() => onSpeedChange(s)}
              >
                {s}×
              </button>
            ))}
          </div>
        </div>

        <div className="tick-readout mono">
          t = <strong>{tick}</strong> / {maxTick}
        </div>

        <div className="kbd-hints">
          <span>
            <span className="kbd">Space</span> play
          </span>
          <span>
            <span className="kbd">←</span>
            <span className="kbd">→</span> step
          </span>
          <span>
            <span className="kbd">Shift+←/→</span> ±10t
          </span>
        </div>
      </div>

      <div className="scrubber-wrap">
        <div className="marker-rail" aria-label="Timeline event markers">
          {markers.map((m, i) => (
            <button
              key={`${m.t}-${m.kind}-${i}`}
              type="button"
              className={`marker-pin ${m.kind}`}
              style={{ left: `${(m.t / safeMax) * 100}%` }}
              title={`t=${m.t} · ${m.label}${m.detail ? ` — ${m.detail}` : ""}`}
              onClick={() => onSeek(m.t)}
              aria-label={`Jump to tick ${m.t}: ${m.label}`}
            />
          ))}
        </div>

        <input
          type="range"
          className="scrubber-input"
          min={0}
          max={maxTick}
          value={tick}
          aria-label="Simulation tick scrubber"
          onChange={(e) => onSeek(Number(e.target.value))}
        />
      </div>
    </footer>
  );
}
