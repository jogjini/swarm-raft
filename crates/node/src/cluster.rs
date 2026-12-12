//! Parsing of the `--cluster` flag shared by `swarm-node` and `swarm-cli`.

use std::collections::BTreeMap;
use std::net::{SocketAddr, ToSocketAddrs};

use anyhow::{bail, Context, Result};
use swarm_raft::NodeId;

pub type Cluster = BTreeMap<NodeId, SocketAddr>;

/// Parses `1=127.0.0.1:7001,2=127.0.0.1:7002,...`.
///
/// An entry may omit `id=`, in which case it gets its 1-based position in the list, so
/// clients can write `--cluster 127.0.0.1:7001,127.0.0.1:7002` for a cluster started with
/// ids 1, 2, ... Hostnames are resolved here, once.
pub fn parse_cluster(spec: &str) -> Result<Cluster> {
    let mut cluster = Cluster::new();
    for (position, entry) in spec
        .split(',')
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .enumerate()
    {
        let (id, addr) = match entry.split_once('=') {
            Some((id, addr)) => (
                id.trim()
                    .parse()
                    .with_context(|| format!("bad node id in `{entry}`"))?,
                addr,
            ),
            None => (position as NodeId + 1, entry),
        };
        let addr = addr
            .trim()
            .to_socket_addrs()
            .with_context(|| format!("bad address in `{entry}`"))?
            .next()
            .with_context(|| format!("`{entry}` did not resolve to any address"))?;
        if cluster.insert(id, addr).is_some() {
            bail!("duplicate node id {id}");
        }
    }
    if cluster.is_empty() {
        bail!("cluster must contain at least one node");
    }
    Ok(cluster)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_and_implicit_ids() {
        let explicit = parse_cluster("1=127.0.0.1:7001, 5=127.0.0.1:7005").unwrap();
        assert_eq!(explicit.keys().copied().collect::<Vec<_>>(), [1, 5]);

        let implicit = parse_cluster("127.0.0.1:7001,127.0.0.1:7002").unwrap();
        assert_eq!(implicit[&2], "127.0.0.1:7002".parse().unwrap());
    }

    #[test]
    fn rejects_bad_input() {
        for bad in ["", "x=127.0.0.1:1", "1=nonsense", "1=127.0.0.1:1,1=127.0.0.1:2"] {
            assert!(parse_cluster(bad).is_err(), "{bad:?} should be rejected");
        }
    }
}
