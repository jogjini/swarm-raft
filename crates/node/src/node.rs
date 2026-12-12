//! Assembles a running node: storage, the Raft state machine, the event loop, one outbound
//! task per peer and the listener.

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use swarm_kv::KvServer;
use swarm_raft::{Config, NodeId, Raft};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tracing::{info, info_span, Instrument};

use crate::cluster::Cluster;
use crate::connection::Acceptor;
use crate::event_loop::EventLoop;
use crate::{peer, storage::Storage};

/// Raft timing in ticks. With the default 10 ms tick: elections after 150-300 ms of
/// silence, heartbeats every 50 ms.
const ELECTION_TIMEOUT_TICKS: (u64, u64) = (15, 30);
const HEARTBEAT_TICKS: u64 = 5;
const INBOX_CAPACITY: usize = 4096;

pub struct NodeOptions {
    pub id: NodeId,
    pub cluster: Cluster,
    pub data_dir: PathBuf,
    pub tick: Duration,
}

/// Runs a node on an already-bound `listener` until `shutdown` resolves or a disk write
/// fails. Aborting the returned future (or dropping it) stops every task it started, which
/// is how tests simulate a crash.
pub async fn run(
    options: NodeOptions,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let span = info_span!("node", id = options.id);
    run_inner(options, listener, shutdown).instrument(span).await
}

async fn run_inner(
    options: NodeOptions,
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let NodeOptions {
        id,
        cluster,
        data_dir,
        tick,
    } = options;
    if !cluster.contains_key(&id) {
        bail!(
            "node id {id} is not in the cluster {:?}",
            cluster.keys().collect::<Vec<_>>()
        );
    }

    let (storage, state) = Storage::open(&data_dir, id).context("opening storage")?;
    info!(
        term = state.current_term,
        entries = state.log.len(),
        "restored state"
    );

    let mut config = Config::new(id, cluster.keys().copied().collect());
    (config.election_timeout_min, config.election_timeout_max) = ELECTION_TIMEOUT_TICKS;
    config.heartbeat_interval = HEARTBEAT_TICKS;
    let kv = KvServer::new(Raft::restore(config, state, rand::random()));

    // Dropping the set aborts the peer and listener tasks along with the event loop.
    let mut tasks = JoinSet::new();
    let peers: HashMap<_, _> = cluster
        .iter()
        .filter(|&(&peer, _)| peer != id)
        .map(|(&peer, &addr)| (peer, peer::spawn(&mut tasks, id, peer, addr)))
        .collect();

    let (inbox_tx, inbox) = mpsc::channel(INBOX_CAPACITY);
    let acceptor = Acceptor {
        id,
        members: Arc::new(cluster.keys().copied().collect::<BTreeSet<_>>()),
        inbox: inbox_tx,
    };
    info!(addr = ?listener.local_addr()?, "listening");
    tasks.spawn(acceptor.run(listener).in_current_span());

    EventLoop::new(kv, storage, inbox, peers)
        .run(tick, shutdown)
        .await
}
