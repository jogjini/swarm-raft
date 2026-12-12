import type { Trace } from "./types";

export const SUPPORTED_TRACE_VERSION = 1;

export class TraceLoadError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TraceLoadError";
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function assertStringArray(value: unknown, field: string): string[] {
  if (!Array.isArray(value) || !value.every((v) => typeof v === "string")) {
    throw new TraceLoadError(`Invalid trace: "${field}" must be an array of strings.`);
  }
  return value;
}

function assertFiniteNumber(value: unknown, field: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new TraceLoadError(`Invalid trace: "${field}" must be a finite number.`);
  }
  return value;
}

export function parseTrace(input: string | unknown): Trace {
  let raw: unknown = input;
  if (typeof input === "string") {
    try {
      raw = JSON.parse(input);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new TraceLoadError(`Failed to parse trace JSON: ${msg}`);
    }
  }

  if (!isRecord(raw)) {
    throw new TraceLoadError("Invalid trace: top-level JSON value must be an object.");
  }

  if (raw.version !== SUPPORTED_TRACE_VERSION) {
    const actual = raw.version === undefined ? "missing" : JSON.stringify(raw.version);
    throw new TraceLoadError(
      `Unsupported trace version: ${actual} (expected version ${SUPPORTED_TRACE_VERSION}).`,
    );
  }

  assertFiniteNumber(raw.seed, "seed");

  if (!isRecord(raw.config)) {
    throw new TraceLoadError('Invalid trace: missing "config" object.');
  }
  const config = raw.config;
  const nodes = assertStringArray(config.nodes, "config.nodes");
  if (nodes.length === 0) {
    throw new TraceLoadError('Invalid trace: "config.nodes" cannot be empty.');
  }
  assertStringArray(config.clients, "config.clients");
  const ticks = assertFiniteNumber(config.ticks, "config.ticks");
  if (ticks < 0) {
    throw new TraceLoadError('Invalid trace: "config.ticks" must be non-negative.');
  }

  if (!isRecord(config.bugs)) {
    throw new TraceLoadError('Invalid trace: missing "config.bugs" object.');
  }
  if (!isRecord(config.network)) {
    throw new TraceLoadError('Invalid trace: missing "config.network" object.');
  }
  if (!isRecord(config.faults)) {
    throw new TraceLoadError('Invalid trace: missing "config.faults" object.');
  }

  if (!Array.isArray(raw.events)) {
    throw new TraceLoadError('Invalid trace: "events" must be an array.');
  }
  let prevTick = -Infinity;
  for (let i = 0; i < raw.events.length; i++) {
    const ev = raw.events[i];
    if (!isRecord(ev) || typeof ev.t !== "number" || typeof ev.kind !== "string") {
      throw new TraceLoadError(
        `Invalid trace: event at index ${i} must be an object with numeric "t" and string "kind".`,
      );
    }
    if (ev.t < prevTick) {
      throw new TraceLoadError(
        `Invalid trace: events must be sorted by tick (event ${i} has t=${ev.t} < ${prevTick}).`,
      );
    }
    prevTick = ev.t;
  }

  if (!Array.isArray(raw.history)) {
    throw new TraceLoadError('Invalid trace: "history" must be an array.');
  }

  if (!isRecord(raw.result)) {
    throw new TraceLoadError('Invalid trace: missing "result" object.');
  }
  if (!Array.isArray(raw.result.invariant_violations)) {
    throw new TraceLoadError(
      'Invalid trace: "result.invariant_violations" must be an array.',
    );
  }
  if (!isRecord(raw.result.linearizability)) {
    throw new TraceLoadError('Invalid trace: missing "result.linearizability" object.');
  }
  const verdict = raw.result.linearizability.verdict;
  if (
    verdict !== "linearizable" &&
    verdict !== "not_linearizable" &&
    verdict !== "unknown"
  ) {
    throw new TraceLoadError(
      `Invalid trace: unknown linearizability verdict ${JSON.stringify(verdict)}.`,
    );
  }
  if (verdict === "not_linearizable") {
    if (
      !Array.isArray(raw.result.linearizability.partition) ||
      !Array.isArray(raw.result.linearizability.longest_prefix)
    ) {
      throw new TraceLoadError(
        'Invalid trace: "not_linearizable" result must include "partition" and "longest_prefix" arrays.',
      );
    }
  }

  return raw as unknown as Trace;
}
