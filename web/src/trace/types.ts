export type Role = "Follower" | "Candidate" | "Leader";

export type DropReason = "random" | "partition" | "crashed";

export interface BugsConfig {
  commit_previous_term: boolean;
  skip_log_up_to_date_check: boolean;
  forget_vote_on_restart: boolean;
}

export interface NetworkConfig {
  min_delay: number;
  max_delay: number;
  drop_rate: number;
  dup_rate: number;
}

export interface FaultsConfig {
  crashes: boolean;
  partitions: boolean;
}

export interface TraceConfig {
  nodes: string[];
  clients: string[];
  ticks: number;
  bugs: BugsConfig;
  network: NetworkConfig;
  faults: FaultsConfig;
}

export interface TraceLogEntry {
  index: number;
  term: number;
  label: string;
}

export type Op =
  | { op: "get"; key: string }
  | { op: "put"; key: string; value: string }
  | { op: "append"; key: string; value: string }
  | { op: "cas"; key: string; expected: string | null; new: string };

export type OpResult =
  | { result: "value"; value: string | null }
  | { result: "ok" }
  | { result: "cas"; swapped: boolean };

export type ClientError =
  | { error: "NotLeader"; leader_hint: number | null }
  | { error: "Retry" };

export type ClientResponseResult =
  | { Ok: OpResult }
  | { Err: ClientError };

export type RaftMessage =
  | {
      type: "RequestVote";
      term: number;
      last_log_index: number;
      last_log_term: number;
    }
  | {
      type: "RequestVoteResponse";
      term: number;
      granted: boolean;
    }
  | {
      type: "AppendEntries";
      term: number;
      prev_log_index: number;
      prev_log_term: number;
      entries: TraceLogEntry[];
      leader_commit: number;
    }
  | {
      type: "AppendEntriesResponse";
      term: number;
      success: boolean;
      match_index: number;
    };

export type ClientMessage =
  | {
      type: "ClientRequest";
      client_id: number;
      seq: number;
      op: Op;
    }
  | {
      type: "ClientResponse";
      client_id: number;
      seq: number;
      result: ClientResponseResult;
    };

export type TraceMessage = RaftMessage | ClientMessage;

export interface SendEvent {
  t: number;
  kind: "send";
  id: number;
  from: string;
  to: string;
  deliver_at: number;
  msg: TraceMessage;
}

export interface DeliverEvent {
  t: number;
  kind: "deliver";
  id: number;
}

export interface DropEvent {
  t: number;
  kind: "drop";
  id: number;
  reason: DropReason;
}

export interface RoleEvent {
  t: number;
  kind: "role";
  node: string;
  role: Role;
  term: number;
  leader: string | null;
}

export interface LogEvent {
  t: number;
  kind: "log";
  node: string;
  truncate_after: number;
  entries: TraceLogEntry[];
}

export interface CommitEvent {
  t: number;
  kind: "commit";
  node: string;
  commit_index: number;
}

export interface CrashEvent {
  t: number;
  kind: "crash";
  node: string;
}

export interface RestartEvent {
  t: number;
  kind: "restart";
  node: string;
}

export interface PartitionEvent {
  t: number;
  kind: "partition";
  groups: string[][];
}

export interface HealEvent {
  t: number;
  kind: "heal";
}

export interface InvokeEvent {
  t: number;
  kind: "invoke";
  op: number;
  client: string;
  request: Op;
}

export interface CompleteEvent {
  t: number;
  kind: "complete";
  op: number;
  result: OpResult;
}

export interface TimeoutEvent {
  t: number;
  kind: "timeout";
  op: number;
}

export interface ViolationEvent {
  t: number;
  kind: "violation";
  invariant: string;
  detail: string;
}

export type TraceEvent =
  | SendEvent
  | DeliverEvent
  | DropEvent
  | RoleEvent
  | LogEvent
  | CommitEvent
  | CrashEvent
  | RestartEvent
  | PartitionEvent
  | HealEvent
  | InvokeEvent
  | CompleteEvent
  | TimeoutEvent
  | ViolationEvent;

export interface HistoryOp {
  id: number;
  client: string;
  op: Op;
  call: number;
  ret: number | null;
  result: OpResult | null;
}

export interface InvariantViolation {
  t: number;
  invariant: string;
  detail: string;
}

export type LinearizabilityResult =
  | { verdict: "linearizable" }
  | { verdict: "not_linearizable"; partition: number[]; longest_prefix: number[] }
  | { verdict: "unknown" };

export interface TraceResult {
  invariant_violations: InvariantViolation[];
  linearizability: LinearizabilityResult;
}

export interface Trace {
  version: 1;
  seed: number;
  config: TraceConfig;
  events: TraceEvent[];
  history: HistoryOp[];
  result: TraceResult;
}

export interface TraceCatalogEntry {
  file: string;
  title: string;
  description: string;
}
