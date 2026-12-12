#!/usr/bin/env node
// Generates deterministic mock traces conforming to docs/trace-format.md.
// Plain Node with zero external dependencies.

import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = dirname(fileURLToPath(import.meta.url));
const OUT_DIR = join(__dirname, "..", "public", "traces");

function createRng(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function formatOpLabel(op) {
  switch (op.op) {
    case "get":
      return `get ${op.key}`;
    case "put":
      return `put ${op.key}=${op.value}`;
    case "append":
      return `append ${op.key}+=${op.value}`;
    case "cas":
      return `cas ${op.key} ${op.expected ?? "∅"}→${op.new}`;
  }
}

function createBuilder({ seed, nodes, clients, ticks, bugs, network, faults }) {
  const rng = createRng(seed);
  const events = [];
  const history = [];
  const kv = new Map();
  const nodeLogs = Object.fromEntries(nodes.map((n) => [n, []]));
  const nodeCommits = Object.fromEntries(nodes.map((n) => [n, 0]));
  const nodeCrashed = Object.fromEntries(nodes.map((n) => [n, false]));
  const nodeTerm = Object.fromEntries(nodes.map((n) => [n, 0]));
  let partitions = null;
  let nextMsgId = 1;
  let nextOpId = 1;
  const clientSeq = Object.fromEntries(clients.map((c) => [c, 1]));

  function randDelay() {
    return (
      network.min_delay +
      Math.floor(rng() * (network.max_delay - network.min_delay + 1))
    );
  }

  function isPartitioned(a, b) {
    if (!partitions) return false;
    const ga = partitions.findIndex((g) => g.includes(a));
    const gb = partitions.findIndex((g) => g.includes(b));
    if (ga === -1 || gb === -1) return false;
    return ga !== gb;
  }

  function emit(ev) {
    events.push(ev);
  }

  function sendMsg(t, from, to, msg, opts = {}) {
    const id = nextMsgId++;
    const delay = opts.delay ?? randDelay();
    const deliverAt = t + delay;
    emit({ t, kind: "send", id, from, to, deliver_at: deliverAt, msg });

    if (opts.forceDrop) {
      emit({
        t: opts.dropAt ?? t + Math.max(1, Math.floor(delay / 2)),
        kind: "drop",
        id,
        reason: opts.forceDrop,
      });
      return { id, deliverAt, delivered: false };
    }
    if (isPartitioned(from, to)) {
      emit({
        t: t + Math.max(1, Math.floor(delay / 2)),
        kind: "drop",
        id,
        reason: "partition",
      });
      return { id, deliverAt, delivered: false };
    }
    if (nodeCrashed[to]) {
      emit({ t: deliverAt, kind: "drop", id, reason: "crashed" });
      return { id, deliverAt, delivered: false };
    }
    if (!opts.reliable && rng() < network.drop_rate) {
      emit({
        t: t + Math.max(1, Math.floor(delay / 2)),
        kind: "drop",
        id,
        reason: "random",
      });
      return { id, deliverAt, delivered: false };
    }
    emit({ t: deliverAt, kind: "deliver", id });
    return { id, deliverAt, delivered: true };
  }

  function setRole(t, node, role, term, leader) {
    nodeTerm[node] = term;
    emit({ t, kind: "role", node, role, term, leader });
  }

  function appendLog(t, node, entries, truncateAfter) {
    const log = nodeLogs[node];
    const cut = truncateAfter ?? log.length;
    const next = log.filter((e) => e.index <= cut).concat(entries);
    nodeLogs[node] = next;
    emit({ t, kind: "log", node, truncate_after: cut, entries });
  }

  function commitTo(t, node, index) {
    if (index > nodeCommits[node]) {
      nodeCommits[node] = index;
      emit({ t, kind: "commit", node, commit_index: index });
    }
  }

  function crashNode(t, node) {
    nodeCrashed[node] = true;
    nodeCommits[node] = 0;
    emit({ t, kind: "crash", node });
  }

  function restartNode(t, node) {
    nodeCrashed[node] = false;
    nodeCommits[node] = 0;
    emit({ t, kind: "restart", node });
  }

  function setPartition(t, groups) {
    partitions = groups;
    emit({ t, kind: "partition", groups });
  }

  function healPartition(t) {
    partitions = null;
    emit({ t, kind: "heal" });
  }

  function applyKv(op) {
    switch (op.op) {
      case "get":
        return { result: "value", value: kv.get(op.key) ?? null };
      case "put":
        kv.set(op.key, op.value);
        return { result: "ok" };
      case "append": {
        const cur = kv.get(op.key) ?? "";
        kv.set(op.key, cur + op.value);
        return { result: "ok" };
      }
      case "cas": {
        const cur = kv.get(op.key) ?? null;
        const swapped = cur === op.expected;
        if (swapped) kv.set(op.key, op.new);
        return { result: "cas", swapped };
      }
    }
  }

  function runElection(startT, candidate, term, voters) {
    setRole(startT, candidate, "Candidate", term, null);
    const candLog = nodeLogs[candidate];
    const lastIdx = candLog.length;
    const lastTerm = lastIdx > 0 ? candLog[lastIdx - 1].term : 0;

    let maxReplyT = startT + 4;
    for (const peer of nodes) {
      if (peer === candidate) continue;
      const req = sendMsg(
        startT,
        candidate,
        peer,
        {
          type: "RequestVote",
          term,
          last_log_index: lastIdx,
          last_log_term: lastTerm,
        },
        { reliable: voters.includes(peer) },
      );
      if (req.delivered && voters.includes(peer)) {
        setRole(req.deliverAt, peer, "Follower", term, null);
        const rep = sendMsg(
          req.deliverAt,
          peer,
          candidate,
          { type: "RequestVoteResponse", term, granted: true },
          { reliable: true },
        );
        if (rep.deliverAt > maxReplyT) maxReplyT = rep.deliverAt;
      }
    }

    const electedT = maxReplyT + 1;
    setRole(electedT, candidate, "Leader", term, candidate);
    const noopIdx = nodeLogs[candidate].length + 1;
    const noopEntry = { index: noopIdx, term, label: "noop" };
    appendLog(electedT, candidate, [noopEntry]);

    // Broadcast noop AppendEntries to peers
    let commitT = electedT + 5;
    const prevIdx = noopIdx - 1;
    const prevTerm = prevIdx > 0 ? nodeLogs[candidate][prevIdx - 1].term : 0;
    let acks = 1;
    for (const peer of nodes) {
      if (peer === candidate) continue;
      const ae = sendMsg(
        electedT + 1,
        candidate,
        peer,
        {
          type: "AppendEntries",
          term,
          prev_log_index: prevIdx,
          prev_log_term: prevTerm,
          entries: [noopEntry],
          leader_commit: nodeCommits[candidate],
        },
        { reliable: voters.includes(peer) },
      );
      if (ae.delivered && !nodeCrashed[peer]) {
        setRole(ae.deliverAt, peer, "Follower", term, candidate);
        const peerLog = nodeLogs[peer];
        if (peerLog.length < noopIdx - 1) {
          // Catch up missing suffix
          const missing = nodeLogs[candidate].slice(peerLog.length);
          appendLog(ae.deliverAt, peer, missing, peerLog.length);
        } else {
          appendLog(ae.deliverAt, peer, [noopEntry], prevIdx);
        }
        const rep = sendMsg(
          ae.deliverAt,
          peer,
          candidate,
          {
            type: "AppendEntriesResponse",
            term,
            success: true,
            match_index: noopIdx,
          },
          { reliable: true },
        );
        if (rep.delivered) {
          acks++;
          if (acks === 3) commitT = rep.deliverAt;
        }
      }
    }
    commitTo(commitT, candidate, noopIdx);
    // Notify followers of commit via heartbeat
    for (const peer of nodes) {
      if (peer === candidate) continue;
      const hb = sendMsg(
        commitT + 1,
        candidate,
        peer,
        {
          type: "AppendEntries",
          term,
          prev_log_index: noopIdx,
          prev_log_term: term,
          entries: [],
          leader_commit: noopIdx,
        },
        { reliable: voters.includes(peer) },
      );
      if (hb.delivered && !nodeCrashed[peer]) {
        commitTo(hb.deliverAt, peer, noopIdx);
      }
    }
    return commitT + 4;
  }

  function sendHeartbeat(t, leader, term) {
    const lLog = nodeLogs[leader];
    const prevIdx = lLog.length;
    const prevTerm = prevIdx > 0 ? lLog[prevIdx - 1].term : 0;
    for (const peer of nodes) {
      if (peer === leader) continue;
      const ae = sendMsg(t, leader, peer, {
        type: "AppendEntries",
        term,
        prev_log_index: prevIdx,
        prev_log_term: prevTerm,
        entries: [],
        leader_commit: nodeCommits[leader],
      });
      if (ae.delivered && !nodeCrashed[peer]) {
        commitTo(ae.deliverAt, peer, Math.min(nodeCommits[leader], nodeLogs[peer].length));
        sendMsg(ae.deliverAt, peer, leader, {
          type: "AppendEntriesResponse",
          term,
          success: true,
          match_index: nodeLogs[peer].length,
        });
      }
    }
  }

  function runClientOp({
    t,
    client,
    leader,
    term,
    op,
    wrongNode = null,
    overrideResult = null,
    forceTimeout = false,
  }) {
    const opId = nextOpId++;
    const cid = Number(client.slice(1));
    const seq = clientSeq[client]++;
    emit({ t, kind: "invoke", op: opId, client, request: op });

    let reqStartT = t;
    // Optionally bounce off a follower first to show NotLeader redirect
    if (wrongNode) {
      const bounce = sendMsg(
        t,
        client,
        wrongNode,
        { type: "ClientRequest", client_id: cid, seq, op },
        { reliable: true },
      );
      const hint = Number(leader.slice(1));
      const errRes = sendMsg(
        bounce.deliverAt,
        wrongNode,
        client,
        {
          type: "ClientResponse",
          client_id: cid,
          seq,
          result: { Err: { error: "NotLeader", leader_hint: hint } },
        },
        { reliable: true },
      );
      reqStartT = errRes.deliverAt + 1;
    }

    const req = sendMsg(
      reqStartT,
      client,
      leader,
      { type: "ClientRequest", client_id: cid, seq, op },
      { reliable: true },
    );

    if (forceTimeout) {
      // Leader appends locally (if alive), tries to replicate, but fails quorum -> timeout
      if (!nodeCrashed[leader]) {
        const entryIdx = nodeLogs[leader].length + 1;
        const entry = { index: entryIdx, term, label: formatOpLabel(op) };
        const prevIdx = entryIdx - 1;
        const prevTerm = prevIdx > 0 ? nodeLogs[leader][prevIdx - 1].term : 0;
        appendLog(req.deliverAt, leader, [entry]);
        for (const peer of nodes) {
          if (peer === leader) continue;
          sendMsg(req.deliverAt + 1, leader, peer, {
            type: "AppendEntries",
            term,
            prev_log_index: prevIdx,
            prev_log_term: prevTerm,
            entries: [entry],
            leader_commit: nodeCommits[leader],
          });
        }
      }
      const timeoutT = reqStartT + 42;
      emit({ t: timeoutT, kind: "timeout", op: opId });
      history.push({ id: opId, client, op, call: t, ret: null, result: null });
      return { opId, endT: timeoutT };
    }

    const entryIdx = nodeLogs[leader].length + 1;
    const prevIdx = entryIdx - 1;
    const prevTerm = prevIdx > 0 ? nodeLogs[leader][prevIdx - 1].term : 0;
    const entry = { index: entryIdx, term, label: formatOpLabel(op) };
    appendLog(req.deliverAt, leader, [entry]);

    const ackTimes = [];
    for (const peer of nodes) {
      if (peer === leader) continue;
      const ae = sendMsg(
        req.deliverAt + 1,
        leader,
        peer,
        {
          type: "AppendEntries",
          term,
          prev_log_index: prevIdx,
          prev_log_term: prevTerm,
          entries: [entry],
          leader_commit: nodeCommits[leader],
        },
        { reliable: !isPartitioned(leader, peer) && !nodeCrashed[peer] },
      );
      if (ae.delivered && !nodeCrashed[peer]) {
        appendLog(ae.deliverAt, peer, [entry], prevIdx);
        const rep = sendMsg(
          ae.deliverAt,
          peer,
          leader,
          {
            type: "AppendEntriesResponse",
            term,
            success: true,
            match_index: entryIdx,
          },
          { reliable: true },
        );
        if (rep.delivered) ackTimes.push(rep.deliverAt);
      }
    }
    ackTimes.sort((a, b) => a - b);
    const commitT = ackTimes.length >= 2 ? ackTimes[1] : (ackTimes[0] ?? req.deliverAt + 6);
    commitTo(commitT, leader, entryIdx);

    const resObj = overrideResult ?? applyKv(op);
    const resp = sendMsg(
      commitT + 1,
      leader,
      client,
      {
        type: "ClientResponse",
        client_id: cid,
        seq,
        result: { Ok: resObj },
      },
      { reliable: true },
    );
    emit({ t: resp.deliverAt, kind: "complete", op: opId, result: resObj });
    history.push({
      id: opId,
      client,
      op,
      call: t,
      ret: resp.deliverAt,
      result: resObj,
    });
    return { opId, endT: resp.deliverAt };
  }

  function catchUpFollower(t, leader, follower, term) {
    const lLog = nodeLogs[leader];
    const fLog = nodeLogs[follower];
    let common = 0;
    while (
      common < lLog.length &&
      common < fLog.length &&
      lLog[common].term === fLog[common].term &&
      lLog[common].index === fLog[common].index
    ) {
      common++;
    }
    const suffix = lLog.slice(common);
    const prevIdx = common;
    const prevTerm = common > 0 ? lLog[common - 1].term : 0;
    const ae = sendMsg(
      t,
      leader,
      follower,
      {
        type: "AppendEntries",
        term,
        prev_log_index: prevIdx,
        prev_log_term: prevTerm,
        entries: suffix,
        leader_commit: nodeCommits[leader],
      },
      { reliable: true },
    );
    setRole(ae.deliverAt, follower, "Follower", term, leader);
    if (suffix.length > 0 || fLog.length > common) {
      appendLog(ae.deliverAt, follower, suffix, common);
    }
    commitTo(ae.deliverAt, follower, nodeCommits[leader]);
    sendMsg(
      ae.deliverAt,
      follower,
      leader,
      {
        type: "AppendEntriesResponse",
        term,
        success: true,
        match_index: lLog.length,
      },
      { reliable: true },
    );
  }

  function finish(result) {
    events.sort((a, b) => a.t - b.t);
    history.sort((a, b) => a.id - b.id);
    return {
      version: 1,
      seed,
      config: { nodes, clients, ticks, bugs, network, faults },
      events,
      history,
      result,
    };
  }

  return {
    emit,
    sendMsg,
    setRole,
    appendLog,
    commitTo,
    crashNode,
    restartNode,
    setPartition,
    healPartition,
    runElection,
    sendHeartbeat,
    runClientOp,
    catchUpFollower,
    finish,
  };
}

function buildHealthyTrace() {
  const b = createBuilder({
    seed: 42,
    nodes: ["n1", "n2", "n3", "n4", "n5"],
    clients: ["c1", "c2", "c3"],
    ticks: 1500,
    bugs: {
      commit_previous_term: false,
      skip_log_up_to_date_check: false,
      forget_vote_on_restart: false,
    },
    network: { min_delay: 2, max_delay: 6, drop_rate: 0.03, dup_rate: 0.0 },
    faults: { crashes: true, partitions: true },
  });

  // 1. Initial election: n1 becomes leader in term 1
  b.runElection(14, "n1", 1, ["n2", "n3", "n4", "n5"]);

  // 2. Steady state operations under n1 (term 1)
  const phase1Ops = [
    { t: 55, client: "c1", op: { op: "put", key: "x", value: "1" }, wrongNode: "n4" },
    { t: 92, client: "c2", op: { op: "put", key: "y", value: "alpha" } },
    { t: 128, client: "c3", op: { op: "get", key: "x" } },
    { t: 165, client: "c1", op: { op: "cas", key: "x", expected: "1", new: "2" } },
    { t: 204, client: "c2", op: { op: "append", key: "y", value: "-beta" } },
    { t: 248, client: "c3", op: { op: "cas", key: "x", expected: "1", new: "9" } },
    { t: 290, client: "c1", op: { op: "get", key: "y" } },
    { t: 334, client: "c2", op: { op: "put", key: "z", value: "init" } },
    { t: 378, client: "c3", op: { op: "append", key: "z", value: "!" } },
  ];
  for (const item of phase1Ops) {
    b.runClientOp({ ...item, leader: "n1", term: 1 });
  }
  for (let t = 75; t <= 415; t += 45) {
    b.sendHeartbeat(t, "n1", 1);
  }

  // 3. Leader n1 crashes at t=440 while c1 has an op in flight
  b.crashNode(440, "n1");
  b.runClientOp({
    t: 438,
    client: "c1",
    leader: "n1",
    term: 1,
    op: { op: "put", key: "x", value: "lost?" },
    forceTimeout: true,
  });

  // 4. Re-election: n3 wins term 2
  b.runElection(472, "n3", 2, ["n2", "n4", "n5"]);

  const phase2Ops = [
    { t: 525, client: "c2", op: { op: "get", key: "x" }, wrongNode: "n2" },
    { t: 568, client: "c3", op: { op: "put", key: "x", value: "5" } },
    { t: 615, client: "c1", op: { op: "cas", key: "x", expected: "5", new: "6" } },
    { t: 662, client: "c2", op: { op: "get", key: "z" } },
  ];
  for (const item of phase2Ops) {
    b.runClientOp({ ...item, leader: "n3", term: 2 });
  }
  for (let t = 545; t <= 700; t += 45) {
    b.sendHeartbeat(t, "n3", 2);
  }

  // 5. n1 restarts at t=725 and catches up from n3
  b.restartNode(725, "n1");
  b.catchUpFollower(738, "n3", "n1", 2);
  b.runClientOp({
    t: 770,
    client: "c3",
    leader: "n3",
    term: 2,
    op: { op: "append", key: "y", value: "-v2" },
  });

  // 6. Partition at t=830 isolating old leader n3 with n1: [n1, n3] | [n2, n4, n5]
  b.setPartition(830, [
    ["n1", "n3"],
    ["n2", "n4", "n5"],
  ]);

  // Stale leader n3 tries to serve a client op -> cannot reach majority -> times out
  b.runClientOp({
    t: 848,
    client: "c1",
    leader: "n3",
    term: 2,
    op: { op: "put", key: "x", value: "uncommitted" },
    forceTimeout: true,
  });

  // Majority side elects n4 in term 3
  b.runElection(870, "n4", 3, ["n2", "n5"]);

  const phase3Ops = [
    { t: 925, client: "c2", op: { op: "put", key: "x", value: "10" } },
    { t: 970, client: "c3", op: { op: "get", key: "x" } },
    { t: 1018, client: "c2", op: { op: "cas", key: "x", expected: "10", new: "11" } },
    { t: 1068, client: "c3", op: { op: "put", key: "w", value: "ok" } },
  ];
  for (const item of phase3Ops) {
    b.runClientOp({ ...item, leader: "n4", term: 3 });
  }
  for (let t = 945; t <= 1095; t += 45) {
    b.sendHeartbeat(t, "n4", 3);
    b.sendHeartbeat(t + 4, "n3", 2);
  }

  // 7. Heal partition at t=1135; n3 & n1 step down and truncate n3's uncommitted entry
  b.healPartition(1135);
  b.catchUpFollower(1148, "n4", "n3", 3);
  b.catchUpFollower(1152, "n4", "n1", 3);

  // 8. Final steady-state operations on all 5 nodes
  const phase4Ops = [
    { t: 1200, client: "c1", op: { op: "get", key: "x" } },
    { t: 1248, client: "c2", op: { op: "append", key: "w", value: "-healed" } },
    { t: 1296, client: "c3", op: { op: "cas", key: "x", expected: "11", new: "12" } },
    { t: 1348, client: "c1", op: { op: "get", key: "w" } },
    { t: 1405, client: "c2", op: { op: "get", key: "x" } },
  ];
  for (const item of phase4Ops) {
    b.runClientOp({ ...item, leader: "n4", term: 3 });
  }
  for (let t = 1225; t <= 1465; t += 50) {
    b.sendHeartbeat(t, "n4", 3);
  }

  return b.finish({
    invariant_violations: [],
    linearizability: { verdict: "linearizable" },
  });
}

function buildViolationTrace() {
  const b = createBuilder({
    seed: 1337,
    nodes: ["n1", "n2", "n3", "n4", "n5"],
    clients: ["c1", "c2", "c3"],
    ticks: 900,
    bugs: {
      commit_previous_term: false,
      skip_log_up_to_date_check: false,
      forget_vote_on_restart: true,
    },
    network: { min_delay: 2, max_delay: 5, drop_rate: 0.02, dup_rate: 0.0 },
    faults: { crashes: true, partitions: true },
  });

  // 1. Normal term 1 under n1
  b.runElection(12, "n1", 1, ["n2", "n3", "n4", "n5"]);
  b.runClientOp({
    t: 52,
    client: "c1",
    leader: "n1",
    term: 1,
    op: { op: "put", key: "x", value: "1" },
  });
  b.runClientOp({
    t: 95,
    client: "c2",
    leader: "n1",
    term: 1,
    op: { op: "put", key: "y", value: "v0" },
  });
  b.runClientOp({
    t: 132,
    client: "c3",
    leader: "n1",
    term: 1,
    op: { op: "get", key: "x" },
  });

  // 2. Partition [n1, n2, n3] | [n4, n5] — n2 wins term 2 with votes from n1 & n3
  b.setPartition(175, [
    ["n1", "n2", "n3"],
    ["n4", "n5"],
  ]);
  b.runElection(185, "n2", 2, ["n1", "n3"]);

  // 3. n3 crashes and restarts, then partition shifts to [n1, n2] | [n3, n4, n5].
  // Because forget_vote_on_restart is enabled, n3 votes AGAIN in term 2 for n4!
  b.crashNode(225, "n3");
  b.setPartition(235, [
    ["n1", "n2"],
    ["n3", "n4", "n5"],
  ]);
  b.restartNode(248, "n3");
  b.runElection(258, "n4", 2, ["n3", "n5"]);

  const violationTick = 268;
  const violationDetail =
    "n2 and n4 both elected Leader in term 2 (n3 double-voted after restart)";
  b.emit({
    t: violationTick,
    kind: "violation",
    invariant: "election_safety",
    detail: violationDetail,
  });

  // 4. Split-brain operations violating linearizability!
  // Op #4: c1 puts x=2 on n2 (succeeds on left side)
  const op4 = b.runClientOp({
    t: 295,
    client: "c1",
    leader: "n2",
    term: 2,
    op: { op: "put", key: "x", value: "2" },
    overrideResult: { result: "ok" },
  });
  // Op #5: AFTER op4 completes, c2 reads x on n4 and gets stale "1"!
  const op5 = b.runClientOp({
    t: op4.endT + 14,
    client: "c2",
    leader: "n4",
    term: 2,
    op: { op: "get", key: "x" },
    overrideResult: { result: "value", value: "1" },
  });
  // Op #6: c3 performs cas x 1->9 on n4 -> swapped! (contradicts op4)
  const op6 = b.runClientOp({
    t: op5.endT + 12,
    client: "c3",
    leader: "n4",
    term: 2,
    op: { op: "cas", key: "x", expected: "1", new: "9" },
    overrideResult: { result: "cas", swapped: true },
  });
  // Op #7: c1 reads x on n2 -> still sees "2" while n4 has "9"!
  const op7 = b.runClientOp({
    t: op6.endT + 10,
    client: "c1",
    leader: "n2",
    term: 2,
    op: { op: "get", key: "x" },
    overrideResult: { result: "value", value: "2" },
  });

  // 5. Heal at t=500; n4 wins term 3 and overwrites n1/n2's divergent log
  b.healPartition(500);
  b.runElection(520, "n4", 3, ["n1", "n2", "n3", "n5"]);
  b.catchUpFollower(552, "n4", "n1", 3);
  b.catchUpFollower(556, "n4", "n2", 3);

  b.runClientOp({
    t: 610,
    client: "c2",
    leader: "n4",
    term: 3,
    op: { op: "get", key: "x" },
    overrideResult: { result: "value", value: "9" },
  });
  b.runClientOp({
    t: 685,
    client: "c1",
    leader: "n4",
    term: 3,
    op: { op: "append", key: "y", value: "-recovered" },
    overrideResult: { result: "ok" },
  });
  b.runClientOp({
    t: 760,
    client: "c3",
    leader: "n4",
    term: 3,
    op: { op: "get", key: "y" },
    overrideResult: { result: "value", value: "v0-recovered" },
  });
  for (let t = 640; t <= 860; t += 55) {
    b.sendHeartbeat(t, "n4", 3);
  }

  return b.finish({
    invariant_violations: [
      {
        t: violationTick,
        invariant: "election_safety",
        detail: violationDetail,
      },
    ],
    linearizability: {
      verdict: "not_linearizable",
      partition: [op4.opId, op5.opId, op6.opId, op7.opId],
      longest_prefix: [1, 2, 3, op4.opId, op7.opId],
    },
  });
}

mkdirSync(OUT_DIR, { recursive: true });

const healthy = buildHealthyTrace();
const violation = buildViolationTrace();

writeFileSync(join(OUT_DIR, "mock.trace.json"), JSON.stringify(healthy, null, 2) + "\n");
writeFileSync(
  join(OUT_DIR, "mock-violation.trace.json"),
  JSON.stringify(violation, null, 2) + "\n",
);

const catalog = [
  {
    file: "mock.trace.json",
    title: "Healthy Cluster — Crash & Partition",
    description:
      "5 nodes, 3 clients, 1500 ticks. Initial election, leader crash + failover, network partition with stale-leader truncation, and full recovery.",
  },
  {
    file: "mock-violation.trace.json",
    title: "Split-Brain Violation (forget_vote_on_restart)",
    description:
      "Injected persistence bug causes double voting in term 2, two simultaneous leaders, stale reads, and a linearizability violation.",
  },
];

writeFileSync(join(OUT_DIR, "index.json"), JSON.stringify(catalog, null, 2) + "\n");

console.log(
  `Generated mock.trace.json (${healthy.events.length} events, ${healthy.history.length} ops) and mock-violation.trace.json (${violation.events.length} events, ${violation.history.length} ops).`,
);
