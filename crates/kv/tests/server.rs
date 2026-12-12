use std::collections::{BTreeMap, BTreeSet, VecDeque};

use swarm_kv::{ClientError, ClientResponse, Command, KvServer, Op, OpResult};
use swarm_raft::{Config, Envelope, NodeId, Raft, Role};

/// KvServers over a reliable FIFO network; isolated nodes neither send nor receive.
struct Cluster {
    servers: BTreeMap<NodeId, KvServer>,
    isolated: BTreeSet<NodeId>,
    network: VecDeque<Envelope>,
    responses: BTreeMap<NodeId, Vec<ClientResponse>>,
}

impl Cluster {
    fn new(n: u64) -> Self {
        let ids: Vec<NodeId> = (1..=n).collect();
        let servers = ids
            .iter()
            .map(|&id| (id, KvServer::new(Raft::new(Config::new(id, ids.clone()), 9))))
            .collect();
        Cluster {
            servers,
            isolated: BTreeSet::new(),
            network: VecDeque::new(),
            responses: BTreeMap::new(),
        }
    }

    fn drain(&mut self, id: NodeId) {
        let ready = self.servers.get_mut(&id).unwrap().take_ready();
        if !self.isolated.contains(&id) {
            self.network.extend(ready.messages);
        }
        self.responses.entry(id).or_default().extend(ready.responses);
    }

    fn deliver_all(&mut self) {
        while let Some(env) = self.network.pop_front() {
            if !self.isolated.contains(&env.to) {
                let to = env.to;
                self.servers.get_mut(&to).unwrap().step(env);
                self.drain(to);
            }
        }
    }

    fn tick(&mut self) {
        for id in 1..=self.servers.len() as NodeId {
            self.servers.get_mut(&id).unwrap().tick();
            self.drain(id);
        }
        self.deliver_all();
    }

    /// Lets a heartbeat carry the leader's commit index to followers.
    fn settle(&mut self) {
        for _ in 0..Config::new(1, vec![1]).heartbeat_interval {
            self.tick();
        }
    }

    fn leader_among(&mut self, ids: &[NodeId]) -> NodeId {
        for _ in 0..1000 {
            let leaders: Vec<_> = ids
                .iter()
                .copied()
                .filter(|id| self.servers[id].raft().role() == Role::Leader)
                .collect();
            if let [leader] = leaders[..] {
                if ids
                    .iter()
                    .all(|id| self.servers[id].raft().leader() == Some(leader))
                {
                    return leader;
                }
            }
            self.tick();
        }
        panic!("no leader among {ids:?}");
    }

    fn request(&mut self, id: NodeId, client_id: u64, seq: u64, op: Op) {
        self.servers
            .get_mut(&id)
            .unwrap()
            .handle_client(Command { client_id, seq, op });
        self.drain(id);
    }

    fn take_responses(&mut self, id: NodeId) -> Vec<ClientResponse> {
        std::mem::take(self.responses.entry(id).or_default())
    }
}

fn append(key: &str, value: &str) -> Op {
    Op::Append {
        key: key.into(),
        value: value.into(),
    }
}

fn ok(client_id: u64, seq: u64, result: OpResult) -> ClientResponse {
    ClientResponse {
        client_id,
        seq,
        result: Ok(result),
    }
}

#[test]
fn leader_answers_once_the_command_commits() {
    let mut c = Cluster::new(3);
    let leader = c.leader_among(&[1, 2, 3]);

    c.request(
        leader,
        1,
        1,
        Op::Put {
            key: "k".into(),
            value: "v".into(),
        },
    );
    assert!(
        c.take_responses(leader).is_empty(),
        "not committed before replication"
    );
    c.deliver_all();
    assert_eq!(c.take_responses(leader), [ok(1, 1, OpResult::Ok)]);

    c.request(leader, 1, 2, Op::Get { key: "k".into() });
    c.deliver_all();
    assert_eq!(
        c.take_responses(leader),
        [ok(
            1,
            2,
            OpResult::Value {
                value: Some("v".into())
            }
        )]
    );

    c.settle();
    for server in c.servers.values() {
        assert_eq!(server.store().get("k").map(String::as_str), Some("v"));
    }
}

#[test]
fn single_node_answers_immediately() {
    let mut c = Cluster::new(1);
    c.leader_among(&[1]);
    c.request(1, 7, 1, append("k", "x"));
    assert_eq!(c.take_responses(1), [ok(7, 1, OpResult::Ok)]);
}

#[test]
fn follower_answers_not_leader_with_hint() {
    let mut c = Cluster::new(3);
    let leader = c.leader_among(&[1, 2, 3]);
    let follower = (1..=3).find(|&id| id != leader).unwrap();

    c.request(follower, 1, 1, append("k", "x"));
    let expected = ClientResponse {
        client_id: 1,
        seq: 1,
        result: Err(ClientError::NotLeader {
            leader_hint: Some(leader),
        }),
    };
    assert_eq!(c.take_responses(follower), [expected]);
}

#[test]
fn pending_requests_get_retry_when_leadership_is_lost() {
    let mut c = Cluster::new(3);
    let old = c.leader_among(&[1, 2, 3]);
    c.isolated.insert(old);
    c.request(old, 1, 1, append("k", "lost"));

    let rest: Vec<_> = (1..=3).filter(|&id| id != old).collect();
    let new = c.leader_among(&rest);
    c.isolated.clear();
    c.request(new, 2, 1, append("k", "kept"));
    c.deliver_all();

    let retry = ClientResponse {
        client_id: 1,
        seq: 1,
        result: Err(ClientError::Retry),
    };
    assert_eq!(c.take_responses(old), [retry]);
    assert_eq!(c.take_responses(new), [ok(2, 1, OpResult::Ok)]);
    c.settle();
    assert_eq!(c.servers[&old].store().get("k").map(String::as_str), Some("kept"));
}

#[test]
fn duplicate_request_is_applied_once() {
    let mut c = Cluster::new(3);
    let leader = c.leader_among(&[1, 2, 3]);
    c.request(leader, 1, 1, append("k", "x"));
    c.request(leader, 1, 1, append("k", "x"));
    c.deliver_all();

    assert_eq!(
        c.take_responses(leader),
        [ok(1, 1, OpResult::Ok), ok(1, 1, OpResult::Ok)]
    );
    c.settle();
    for server in c.servers.values() {
        assert_eq!(server.store().get("k").map(String::as_str), Some("x"));
    }
}

#[test]
fn applied_reports_commands_but_not_noops() {
    let mut raft = Raft::new(Config::new(1, vec![1]), 0);
    while raft.role() != Role::Leader {
        raft.tick();
    }
    let mut server = KvServer::new(raft);
    server.handle_client(Command {
        client_id: 1,
        seq: 1,
        op: append("k", "x"),
    });
    let applied = server.take_ready().applied;
    assert_eq!(applied.len(), 1);
    let (index, cmd, result) = &applied[0];
    assert_eq!(
        (*index, cmd.seq, result),
        (2, 1, &OpResult::Ok),
        "index 1 is the election no-op"
    );
}
