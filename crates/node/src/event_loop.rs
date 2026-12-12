//! The single task that owns the [`KvServer`].
//!
//! Everything that touches Raft state happens here, sequentially, so the sans-IO core
//! needs no locks. Connection tasks only shuttle bytes: they push [`Input`]s into one
//! channel and the loop pushes outputs back through per-peer queues and per-connection
//! reply channels. This is the real-world counterpart of the simulator's scheduler.
//!
//! # Performance
//!
//! The journal `fsync` dominates latency (milliseconds, against microseconds for
//! everything else), and the persist-before-send rule makes it unavoidable on the commit
//! path. So each iteration handles every input already queued (group commit), then syncs
//! once before sending anything: concurrent requests share one `fsync` instead of paying
//! for one each. Run with `RUST_LOG=swarm_node=debug` to see batch sizes and sync times.

use std::collections::HashMap;
use std::future::Future;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use swarm_kv::{ClientRequest, ClientResponse, KvServer};
use swarm_raft::{Envelope, NodeId, RaftEvent, Term};
use tokio::sync::mpsc;
use tokio::time::{interval, MissedTickBehavior};
use tracing::{debug, info, warn};

use crate::storage::Storage;

/// Something a connection task wants the event loop to act on.
pub enum Input {
    Peer(Envelope),
    Client {
        request: ClientRequest,
        reply: mpsc::Sender<ClientResponse>,
    },
}

/// Upper bound on inputs handled per iteration. Batching amortizes the `fsync` over many
/// requests under load; the bound keeps ticks and shutdown responsive.
const MAX_BATCH: usize = 256;
/// How often (in ticks) reply routes of closed client connections are pruned.
const PRUNE_EVERY_TICKS: u64 = 100;

type RequestKey = (u64, u64);

pub struct EventLoop {
    kv: KvServer,
    storage: Storage,
    inbox: mpsc::Receiver<Input>,
    peers: HashMap<NodeId, mpsc::Sender<Envelope>>,
    /// Where to deliver the response to each in-flight client request. A retry of the same
    /// `(client_id, seq)` on a new connection replaces the route: that is where the
    /// client is listening now.
    pending: HashMap<RequestKey, mpsc::Sender<ClientResponse>>,
    /// Term as of the last write to `storage`; see [`EventLoop::flush`].
    persisted_term: Term,
}

impl EventLoop {
    pub fn new(
        kv: KvServer,
        storage: Storage,
        inbox: mpsc::Receiver<Input>,
        peers: HashMap<NodeId, mpsc::Sender<Envelope>>,
    ) -> Self {
        let persisted_term = kv.raft().term();
        EventLoop {
            kv,
            storage,
            inbox,
            peers,
            pending: HashMap::new(),
            persisted_term,
        }
    }

    /// Runs until `stop` resolves or a fatal error (a failed disk write) occurs.
    pub async fn run(mut self, tick: Duration, stop: impl Future<Output = ()>) -> Result<()> {
        let mut ticker = interval(tick);
        // After a stall (slow fsync, busy machine) `Delay` resumes at the normal rate
        // instead of replaying the missed ticks in a burst. A burst would advance the
        // election timer faster than wall-clock time, before the messages that queued up
        // during the stall (e.g. the leader's heartbeats) were processed, and trigger
        // needless elections. Logical time may lag real time but never runs ahead of it.
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tokio::pin!(stop);

        let mut ticks = 0u64;
        loop {
            let mut handled = 0;
            tokio::select! {
                () = &mut stop => return Ok(()),
                _ = ticker.tick() => {
                    self.kv.tick();
                    ticks += 1;
                    if ticks.is_multiple_of(PRUNE_EVERY_TICKS) {
                        self.pending.retain(|_, reply| !reply.is_closed());
                    }
                }
                Some(input) = self.inbox.recv() => {
                    self.handle(input);
                    handled = 1;
                    while handled < MAX_BATCH {
                        let Ok(input) = self.inbox.try_recv() else { break };
                        self.handle(input);
                        handled += 1;
                    }
                }
            }
            self.flush(handled).context("persisting raft state")?;
        }
    }

    fn handle(&mut self, input: Input) {
        match input {
            Input::Peer(envelope) => self.kv.step(envelope),
            Input::Client { request, reply } => {
                self.pending.insert((request.client_id, request.seq), reply);
                self.kv.handle_client(request);
            }
        }
    }

    /// Drains the server's outputs and performs them in the order Raft requires.
    fn flush(&mut self, handled: usize) -> std::io::Result<()> {
        let ready = self.kv.take_ready();

        // Durability before visibility. A vote or log entry must be on stable storage
        // before any message that depends on it leaves this node (a vote reply, an append
        // acknowledgement, a leader's AppendEntries) and before any client sees a result;
        // otherwise a crash could make the node forget a promise it already made to
        // someone else and break election safety or lose committed entries.
        // The write blocks this task on purpose: nothing may be sent until it finishes, and
        // an abort can then never leave a half-finished write racing with a restart.
        //
        // `persistent_state()` copies the whole log, so skip it when nothing can have
        // changed: a tick alone only alters durable state by starting an election, which
        // bumps the term; everything else (votes, appends, proposals) arrives as an input.
        let term = self.kv.raft().term();
        if handled > 0 || term != self.persisted_term {
            let started = Instant::now();
            self.storage.sync(&self.kv.raft().persistent_state())?;
            self.persisted_term = term;
            debug!(inputs = handled, sync = ?started.elapsed(), "persisted batch");
        }

        for event in ready.events {
            self.log_event(&event);
        }

        for envelope in ready.messages {
            let Some(queue) = self.peers.get(&envelope.to) else {
                continue;
            };
            if queue.try_send(envelope).is_err() {
                debug!("peer queue full or closed, dropping message");
            }
        }

        for response in ready.responses {
            let Some(reply) = self.pending.remove(&(response.client_id, response.seq)) else {
                continue;
            };
            if reply.try_send(response).is_err() {
                warn!("client connection is gone or backed up, dropping response");
            }
        }
        Ok(())
    }

    fn log_event(&self, event: &RaftEvent) {
        match event {
            RaftEvent::BecameFollower { term, leader } => {
                info!(term, ?leader, "became follower");
            }
            RaftEvent::BecameCandidate { term } => info!(term, "became candidate"),
            RaftEvent::BecameLeader { term } => info!(term, "became leader"),
        }
    }
}
