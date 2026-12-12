//! Outbound half of peer-to-peer messaging: one task per peer.
//!
//! Each task owns a bounded queue fed by the event loop and a TCP connection it
//! re-establishes with exponential backoff. Messages are dropped, never buffered
//! indefinitely, when the queue is full or the peer is unreachable. Raft tolerates message
//! loss, duplication and reordering by design (heartbeats and retries cover for it), so
//! lossy delivery is correct, and it means a dead peer can never stall or exhaust the
//! memory of a live node.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use swarm_raft::{Envelope, NodeId};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tracing::{debug, info, Instrument};

use crate::protocol::{write_frame, Frame, FrameError};

pub const QUEUE_CAPACITY: usize = 1024;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// A peer that stops reading without closing the socket would otherwise block us once
/// the kernel buffers fill; timing out forces a reconnect.
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const BACKOFF_MIN: Duration = Duration::from_millis(50);
const BACKOFF_MAX: Duration = Duration::from_secs(1);

/// Spawns the sender task for `peer` into `tasks` and returns its queue.
pub fn spawn(
    tasks: &mut JoinSet<()>,
    self_id: NodeId,
    peer: NodeId,
    addr: SocketAddr,
) -> mpsc::Sender<Envelope> {
    let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
    tasks.spawn(run(self_id, peer, addr, rx).in_current_span());
    tx
}

async fn run(self_id: NodeId, peer: NodeId, addr: SocketAddr, mut queue: mpsc::Receiver<Envelope>) {
    let mut backoff = BACKOFF_MIN;
    loop {
        match timeout(CONNECT_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => {
                info!(peer, %addr, "connected to peer");
                // Anything queued while we were disconnected is stale by now.
                while queue.try_recv().is_ok() {}
                match session(stream, self_id, &mut queue).await {
                    Ok(()) => return, // event loop is gone: the node is shutting down
                    Err(e) => info!(peer, "lost connection to peer: {e}"),
                }
                backoff = BACKOFF_MIN;
            }
            Ok(Err(e)) => debug!(peer, %addr, "connect failed: {e}"),
            Err(_) => debug!(peer, %addr, "connect timed out"),
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

/// Streams queued messages to the peer until the connection fails (`Err`) or the queue
/// is closed (`Ok`).
async fn session(
    stream: TcpStream,
    self_id: NodeId,
    queue: &mut mpsc::Receiver<Envelope>,
) -> Result<(), FrameError> {
    // Raft messages are small and latency-sensitive; don't let Nagle delay them.
    stream.set_nodelay(true)?;
    let mut writer = BufWriter::new(stream);
    write_frame(&mut writer, &Frame::Hello { node_id: self_id }).await?;

    while let Some(first) = queue.recv().await {
        let batch = async {
            write_frame(&mut writer, &Frame::Raft(first)).await?;
            while let Ok(envelope) = queue.try_recv() {
                write_frame(&mut writer, &Frame::Raft(envelope)).await?;
            }
            writer.flush().await?;
            Ok::<_, FrameError>(())
        };
        timeout(WRITE_TIMEOUT, batch)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "write timed out"))??;
    }
    Ok(())
}
