import type {
  ClientError,
  HistoryOp,
  Op,
  OpResult,
  TraceEvent,
  TraceMessage,
} from "./types";

export type MessageCategory = "vote" | "append" | "client";

export function messageCategory(msg: TraceMessage): MessageCategory {
  switch (msg.type) {
    case "RequestVote":
    case "RequestVoteResponse":
      return "vote";
    case "AppendEntries":
    case "AppendEntriesResponse":
      return "append";
    case "ClientRequest":
    case "ClientResponse":
      return "client";
  }
}

export function formatOp(op: Op): string {
  switch (op.op) {
    case "get":
      return `get ${op.key}`;
    case "put":
      return `put ${op.key}=${op.value}`;
    case "append":
      return `append ${op.key}+=${op.value}`;
    case "cas": {
      const exp = op.expected === null ? "∅" : op.expected;
      return `cas ${op.key} ${exp}→${op.new}`;
    }
  }
}

export function formatOpResult(result: OpResult): string {
  switch (result.result) {
    case "value":
      return result.value === null ? "∅" : result.value;
    case "ok":
      return "ok";
    case "cas":
      return result.swapped ? "swapped" : "miss";
  }
}

export function formatClientError(err: ClientError): string {
  switch (err.error) {
    case "NotLeader":
      return err.leader_hint !== null
        ? `NotLeader(hint: n${err.leader_hint})`
        : "NotLeader";
    case "Retry":
      return "Retry";
  }
}

export function formatHistoryOp(h: HistoryOp): string {
  const req = formatOp(h.op);
  if (h.result === null) {
    return `${req} → ?`;
  }
  return `${req} → ${formatOpResult(h.result)}`;
}

export function formatMessageShort(msg: TraceMessage): string {
  switch (msg.type) {
    case "RequestVote":
      return `RV t${msg.term} (last ${msg.last_log_index}@t${msg.last_log_term})`;
    case "RequestVoteResponse":
      return `RV→ ${msg.granted ? "granted" : "denied"} t${msg.term}`;
    case "AppendEntries": {
      const count = msg.entries.length;
      return count === 0
        ? `HB t${msg.term} ci=${msg.leader_commit}`
        : `AE t${msg.term} +${count} @${msg.prev_log_index} ci=${msg.leader_commit}`;
    }
    case "AppendEntriesResponse":
      return `AE→ ${msg.success ? "ok" : "rej"} m=${msg.match_index} t${msg.term}`;
    case "ClientRequest":
      return `Req#${msg.seq} ${formatOp(msg.op)}`;
    case "ClientResponse":
      if ("Ok" in msg.result) {
        return `Res#${msg.seq} ${formatOpResult(msg.result.Ok)}`;
      }
      return `Res#${msg.seq} Err(${formatClientError(msg.result.Err)})`;
  }
}

export function formatEventSummary(event: TraceEvent): string {
  switch (event.kind) {
    case "send":
      return `${event.from} → ${event.to} ${formatMessageShort(event.msg)}`;
    case "deliver":
      return `delivered msg #${event.id}`;
    case "drop":
      return `dropped msg #${event.id} (${event.reason})`;
    case "role":
      return `${event.node} → ${event.role} (t${event.term}${
        event.leader ? `, ldr=${event.leader}` : ""
      })`;
    case "log": {
      const labels = event.entries.map((e) => `${e.index}:${e.label}`).join(", ");
      return `${event.node} log [>${event.truncate_after} cut] +${event.entries.length}${
        labels ? ` (${labels})` : ""
      }`;
    }
    case "commit":
      return `${event.node} commit → ${event.commit_index}`;
    case "crash":
      return `${event.node} crashed`;
    case "restart":
      return `${event.node} restarted`;
    case "partition":
      return `partition ${event.groups.map((g) => `[${g.join(",")}]`).join(" | ")}`;
    case "heal":
      return "network healed";
    case "invoke":
      return `${event.client} invoke #${event.op}: ${formatOp(event.request)}`;
    case "complete":
      return `op #${event.op} → ${formatOpResult(event.result)}`;
    case "timeout":
      return `op #${event.op} timed out`;
    case "violation":
      return `VIOLATION ${event.invariant}: ${event.detail}`;
  }
}

const TERM_PALETTE = [
  "#38bdf8", // sky
  "#a78bfa", // violet
  "#34d399", // emerald
  "#fbbf24", // amber
  "#f472b6", // pink
  "#2dd4bf", // teal
  "#fb923c", // orange
  "#818cf8", // indigo
] as const;

export function termColor(term: number): string {
  if (term <= 0) return "#475569";
  return TERM_PALETTE[(term - 1) % TERM_PALETTE.length]!;
}
