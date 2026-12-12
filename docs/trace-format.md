# Trace format (v1)

`swarm-sim trace --seed <N> --out run.trace.json` writes one JSON object describing a whole
deterministic simulation run. The web visualizer (`web/`) replays it. This file is the contract
between the two; change both together.

Times are simulator ticks (`t`, integers from 0). Endpoints are strings: nodes are `"n1".."nN"`,
clients `"c1".."cM"`.

```jsonc
{
  "version": 1,
  "seed": 42,
  "config": {
    "nodes": ["n1", "n2", "n3", "n4", "n5"],
    "clients": ["c1", "c2", "c3"],
    "ticks": 3000,
    "bugs": { "commit_previous_term": false, "skip_log_up_to_date_check": false, "forget_vote_on_restart": false },
    "network": { "min_delay": 1, "max_delay": 5, "drop_rate": 0.02, "dup_rate": 0.01 },
    "faults": { "crashes": true, "partitions": true }
  },
  "events": [ /* Event, sorted by t, in the exact order they happened */ ],
  "history": [ /* HistoryOp */ ],
  "result": {
    "invariant_violations": [ { "t": 1234, "invariant": "election_safety", "detail": "n1 and n3 both leader in term 7" } ],
    "linearizability": { "verdict": "linearizable" }
    // or { "verdict": "not_linearizable", "partition": [op ids], "longest_prefix": [op ids] }
    // or { "verdict": "unknown" }
  }
}
```

## Events

Every event has `"t"` and `"kind"`.

| kind | fields | meaning |
|---|---|---|
| `send` | `id` (unique msg id), `from`, `to`, `deliver_at`, `msg` | message put on the wire |
| `deliver` | `id` | message arrived at `to` |
| `drop` | `id`, `reason`: `"random"` \| `"partition"` \| `"crashed"` | message lost |
| `role` | `node`, `role`: `"Follower"` \| `"Candidate"` \| `"Leader"`, `term`, `leader` (string or null) | node changed role/term |
| `log` | `node`, `truncate_after` (index; entries above it are removed), `entries`: `[{ "index", "term", "label" }]` | node's log changed: truncate then append. `label` is short text, e.g. `"put x=3"`, `"noop"` |
| `commit` | `node`, `commit_index` | node's commit index advanced |
| `crash` | `node` | node crashed (volatile state lost, in-flight messages to it dropped on arrival) |
| `restart` | `node` | node restarted from persistent state |
| `partition` | `groups`: `[["n1","n2"],["n3","n4","n5"]]` | network split; nodes only reach nodes in their group (clients reach everyone) |
| `heal` | | all partitions removed |
| `invoke` | `op` (op id), `client`, `request` (Op object) | client started an operation |
| `complete` | `op`, `result` (OpResult object) | client got a definite answer |
| `timeout` | `op` | client gave up; outcome indeterminate |
| `violation` | `invariant`, `detail` | a safety invariant broke at this tick |

### Clarifications

- `crash` and `restart` imply a volatile reset: the replayer sets the node to Follower, `leader` null and
  `commit_index` 0, keeping `term` and `log`. The simulator does not emit extra `role`/`commit` events for it.
- Every copy of a duplicated message is its own `send` with a fresh unique `id`.
- `drop` with reason `"random"` is emitted at send time (`t` equals the `send` event's `t`); `"partition"` and
  `"crashed"` drops are emitted at arrival (`t` equals `deliver_at`).
- `result.invariant_violations` mirrors the `violation` events; consumers should not count both.
- Message payloads carry numeric ids (`client_id`, `leader_hint`); endpoint `n3` is node id 3, `c2` is client id 2.

### `msg` payloads

Raft messages, exactly the `swarm_raft::Message` JSON (tagged by `"type"`):
`RequestVote`, `RequestVoteResponse`, `AppendEntries`, `AppendEntriesResponse`.
In traces, `AppendEntries.entries` keeps `term` and `index` but `data` is replaced by `label`.

Client traffic:
`{ "type": "ClientRequest", "client_id", "seq", "op": Op }` and
`{ "type": "ClientResponse", "client_id", "seq", "result": { "Ok": OpResult } | { "Err": ClientError } }`.

`Op` / `OpResult` / `ClientError` are the `swarm_kv` serde JSON, e.g.
`{"op":"put","key":"x","value":"3"}`, `{"result":"value","value":"3"}`, `{"error":"NotLeader","leader_hint":2}`.

## HistoryOp

```jsonc
{ "id": 7, "client": "c2", "op": { "op": "cas", "key": "x", "expected": "1", "new": "2" },
  "call": 120, "ret": 141, "result": { "result": "cas", "swapped": true } }
// indeterminate: "ret": null, "result": null
```
