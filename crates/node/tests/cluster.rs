//! End-to-end tests: real TCP, real files, nodes running in-process on ephemeral ports.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use swarm_kv::{Command, Op, OpResult};
use swarm_node::client::{Client, Options};
use swarm_node::cluster::Cluster;
use swarm_node::node::{self, NodeOptions};
use swarm_node::storage::read_state;
use swarm_raft::NodeId;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout, Instant};

struct TestCluster {
    cluster: Cluster,
    dirs: BTreeMap<NodeId, TempDir>,
    running: BTreeMap<NodeId, JoinHandle<anyhow::Result<()>>>,
}

impl TestCluster {
    async fn start(size: u64) -> Self {
        let mut listeners = BTreeMap::new();
        let mut cluster = Cluster::new();
        for id in 1..=size {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            cluster.insert(id, listener.local_addr().unwrap());
            listeners.insert(id, listener);
        }
        let mut this = TestCluster {
            cluster,
            dirs: (1..=size).map(|id| (id, tempfile::tempdir().unwrap())).collect(),
            running: BTreeMap::new(),
        };
        for (id, listener) in listeners {
            this.spawn(id, listener);
        }
        this
    }

    fn spawn(&mut self, id: NodeId, listener: TcpListener) {
        let options = NodeOptions {
            id,
            cluster: self.cluster.clone(),
            data_dir: self.data_dir(id),
            tick: Duration::from_millis(10),
        };
        let handle = tokio::spawn(node::run(options, listener, std::future::pending()));
        self.running.insert(id, handle);
    }

    fn data_dir(&self, id: NodeId) -> PathBuf {
        self.dirs[&id].path().to_path_buf()
    }

    /// Simulates a crash: tasks are dropped mid-flight, nothing shuts down gracefully.
    async fn kill(&mut self, id: NodeId) {
        let handle = self.running.remove(&id).expect("node is running");
        handle.abort();
        let _ = handle.await;
    }

    /// Restarts a killed node on its old address from its old data directory.
    async fn restart(&mut self, id: NodeId) {
        let addr = self.cluster[&id];
        let deadline = Instant::now() + Duration::from_secs(5);
        let listener = loop {
            match TcpListener::bind(addr).await {
                Ok(listener) => break listener,
                // The aborted listener may not be dropped yet.
                Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)).await,
                Err(e) => panic!("cannot rebind {addr}: {e}"),
            }
        };
        self.spawn(id, listener);
    }

    fn client(&self) -> Client {
        let options = Options {
            attempt_timeout: Duration::from_secs(1),
            deadline: Duration::from_secs(8),
        };
        Client::new(self.cluster.clone(), options)
    }
}

async fn put(client: &mut Client, key: &str, value: &str) {
    let op = Op::Put {
        key: key.into(),
        value: value.into(),
    };
    assert_eq!(client.execute(op).await.unwrap(), OpResult::Ok);
}

async fn get(client: &mut Client, key: &str) -> Option<String> {
    match client.execute(Op::Get { key: key.into() }).await.unwrap() {
        OpResult::Value { value } => value,
        other => panic!("unexpected result for get: {other:?}"),
    }
}

/// True once `id`'s durable log holds a put of `value` to `key`.
fn has_logged_put(dir: &Path, id: NodeId, key: &str, value: &str) -> bool {
    read_state(dir, id)
        .unwrap()
        .log
        .iter()
        .filter_map(|entry| Command::decode(&entry.data))
        .any(|cmd| matches!(cmd.op, Op::Put { key: k, value: v } if k == key && v == value))
}

async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    let result = timeout(Duration::from_secs(8), async {
        while !condition() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(result.is_ok(), "timed out waiting for {what}");
}

#[tokio::test]
async fn survives_leader_failure_and_restarted_node_catches_up() {
    let mut cluster = TestCluster::start(3).await;
    let mut client = cluster.client();

    for i in 0..10 {
        put(&mut client, &format!("k{i}"), &format!("v{i}")).await;
    }
    assert_eq!(get(&mut client, "k7").await.as_deref(), Some("v7"));
    assert_eq!(get(&mut client, "missing").await, None);

    // The node that just served a write is the leader.
    let old_leader = client.target();
    cluster.kill(old_leader).await;

    // A new leader is elected from the remaining majority, with every committed write.
    let mut client = cluster.client();
    put(&mut client, "k0", "after-failover").await;
    assert_ne!(client.target(), old_leader, "a dead node cannot be the leader");
    assert_eq!(get(&mut client, "k0").await.as_deref(), Some("after-failover"));
    for i in 1..10 {
        assert_eq!(get(&mut client, &format!("k{i}")).await, Some(format!("v{i}")));
    }

    // The crashed node comes back from its data directory and replicates what it missed.
    cluster.restart(old_leader).await;
    put(&mut client, "marker", "caught-up").await;
    let dir = cluster.data_dir(old_leader);
    eventually("restarted node to replicate the marker", || {
        has_logged_put(&dir, old_leader, "marker", "caught-up")
    })
    .await;
    assert!(
        has_logged_put(&dir, old_leader, "k0", "v0"),
        "pre-crash entries survive the restart"
    );

    // The healed cluster keeps serving.
    assert_eq!(get(&mut client, "marker").await.as_deref(), Some("caught-up"));
}

#[tokio::test]
async fn data_survives_restart_of_every_node() {
    let mut cluster = TestCluster::start(3).await;
    let mut client = cluster.client();
    put(&mut client, "durable", "yes").await;

    for id in [1, 2, 3] {
        cluster.kill(id).await;
    }
    for id in [1, 2, 3] {
        cluster.restart(id).await;
    }

    let mut client = cluster.client();
    assert_eq!(get(&mut client, "durable").await.as_deref(), Some("yes"));
}

#[tokio::test]
async fn append_and_cas_take_effect_once() {
    let cluster = TestCluster::start(3).await;
    let mut client = cluster.client();

    for _ in 0..5 {
        let op = Op::Append {
            key: "log".into(),
            value: "x".into(),
        };
        assert_eq!(client.execute(op).await.unwrap(), OpResult::Ok);
    }
    assert_eq!(get(&mut client, "log").await.as_deref(), Some("xxxxx"));

    let cas = Op::Cas {
        key: "once".into(),
        expected: None,
        new: "1".into(),
    };
    assert_eq!(
        client.execute(cas.clone()).await.unwrap(),
        OpResult::Cas { swapped: true }
    );
    assert_eq!(
        client.execute(cas).await.unwrap(),
        OpResult::Cas { swapped: false }
    );
}
