//! Client library: executes operations against a cluster with exactly-once semantics.
//!
//! A [`Client`] has a random id and numbers its requests. It keeps one connection to the
//! node it believes is leader and follows `NotLeader` hints. When an attempt fails in any
//! way (refused or dropped connection, timeout, `Retry`) it resends the *same* `(client_id,
//! seq)` to another node: the replicated session table makes that safe even if the first
//! attempt did commit.

use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use swarm_kv::{ClientError, Command, Op, OpResult};
use swarm_raft::NodeId;
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout, Instant};

use crate::cluster::Cluster;
use crate::protocol::{read_frame, write_frame, Frame};

const BACKOFF_MIN: Duration = Duration::from_millis(5);
const BACKOFF_MAX: Duration = Duration::from_millis(200);

#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// How long to wait for one node to answer before trying another.
    pub attempt_timeout: Duration,
    /// Total time one operation may take, retries included.
    pub deadline: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            attempt_timeout: Duration::from_secs(2),
            deadline: Duration::from_secs(10),
        }
    }
}

pub struct Client {
    cluster: Cluster,
    options: Options,
    client_id: u64,
    seq: u64,
    target: NodeId,
    connection: Option<TcpStream>,
}

impl Client {
    pub fn new(cluster: Cluster, options: Options) -> Self {
        let target = *cluster.keys().next().expect("cluster is non-empty");
        Client {
            cluster,
            options,
            client_id: rand::random(),
            seq: 0,
            target,
            connection: None,
        }
    }

    /// The node the next request goes to: after a successful operation, the leader.
    pub fn target(&self) -> NodeId {
        self.target
    }

    /// Runs `op` to completion. Fails only when the deadline passes, naming the last error.
    pub async fn execute(&mut self, op: Op) -> Result<OpResult> {
        self.seq += 1;
        let request = Command {
            client_id: self.client_id,
            seq: self.seq,
            op,
        };
        let deadline = Instant::now() + self.options.deadline;
        let mut backoff = BACKOFF_MIN;

        loop {
            let budget = deadline.saturating_duration_since(Instant::now());
            let attempt = timeout(self.options.attempt_timeout.min(budget), self.attempt(&request));
            let failure = match attempt.await {
                Ok(Ok(Ok(result))) => return Ok(result),
                Ok(Ok(Err(ClientError::NotLeader { leader_hint }))) => {
                    self.follow(leader_hint);
                    anyhow!("node {} is not the leader (hint: {leader_hint:?})", self.target)
                }
                Ok(Ok(Err(ClientError::Retry))) => {
                    self.next_node();
                    anyhow!("leadership changed while the request was pending")
                }
                Ok(Err(e)) => {
                    self.next_node();
                    e
                }
                Err(_) => {
                    self.next_node();
                    anyhow!("timed out")
                }
            };

            if Instant::now() + backoff >= deadline {
                return Err(failure.context(format!("gave up after {:?}", self.options.deadline)));
            }
            sleep(backoff).await;
            backoff = (backoff * 2).min(BACKOFF_MAX);
        }
    }

    /// Sends `request` to the current target and waits for its response. The outer error is
    /// a transport failure; the inner one is the node's answer.
    async fn attempt(&mut self, request: &Command) -> Result<Result<OpResult, ClientError>> {
        let outcome = self.exchange(request).await;
        if outcome.is_err() {
            // The stream may hold a half-written frame or an unread response.
            self.connection = None;
        }
        outcome
    }

    async fn exchange(&mut self, request: &Command) -> Result<Result<OpResult, ClientError>> {
        if self.connection.is_none() {
            let addr = self.cluster[&self.target];
            let stream = TcpStream::connect(addr)
                .await
                .with_context(|| format!("connecting to {addr}"))?;
            stream.set_nodelay(true)?;
            self.connection = Some(stream);
        }
        let stream = self.connection.as_mut().expect("connected above");

        write_frame(stream, &Frame::Request(request.clone())).await?;
        loop {
            match read_frame(stream).await? {
                Some(Frame::Response(r)) if (r.client_id, r.seq) == (request.client_id, request.seq) => {
                    return Ok(r.result);
                }
                // A late answer to an earlier attempt on this connection.
                Some(Frame::Response(_)) => {}
                Some(other) => bail!("unexpected frame from node {}: {other:?}", self.target),
                None => bail!("node {} closed the connection", self.target),
            }
        }
    }

    fn follow(&mut self, hint: Option<NodeId>) {
        match hint.filter(|h| self.cluster.contains_key(h) && *h != self.target) {
            Some(leader) => self.switch_to(leader),
            None => self.next_node(),
        }
    }

    fn next_node(&mut self) {
        let next = self
            .cluster
            .keys()
            .copied()
            .find(|&id| id > self.target)
            .or_else(|| self.cluster.keys().next().copied())
            .expect("cluster is non-empty");
        self.switch_to(next);
    }

    fn switch_to(&mut self, node: NodeId) {
        self.target = node;
        self.connection = None;
    }
}
