# SWARM Web Visualizer

Interactive trace visualizer for [SWARM](../README.md), a deterministic Raft key-value store simulator. Replays JSON traces exported by `swarm-sim` in the browser so you can inspect leader elections, log replication, network partitions, crashes, and linearizability violations tick by tick.

## Running locally

```bash
cd web
npm install
npm run dev
```

Open the URL printed by Vite (default `http://localhost:5173`).

### Other commands

| Command | Description |
| --- | --- |
| `npm run typecheck` | Run TypeScript strict type-checking (`tsc --noEmit`) |
| `npm test` | Run Vitest unit tests for the trace parser and replay engine |
| `npm run build` | Build static bundle into `dist/` (uses `base: './'` for subpath hosting) |
| `npm run mock-traces` | Regenerate sample traces in `public/traces/` |

## Loading a trace

1. **Bundled demos**: Click **Load Trace** in the top-right header to switch between traces registered in `public/traces/index.json`.
2. **Drag & drop**: Drag any `.trace.json` file (produced by `swarm-sim trace --seed <N> --out run.trace.json`) anywhere onto the browser window.
3. **File picker**: Open **Load Trace** and click **Choose File…**.

## Keyboard shortcuts

- `Space` — Play / Pause
- `←` / `→` — Step back / forward 1 tick
- `Shift + ←` / `Shift + →` — Step back / forward 10 ticks
- Click any marker pin on the timeline to jump directly to elections, crashes, partitions, or safety violations.
