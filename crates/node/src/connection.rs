//! Inbound half of the network: one task per accepted TCP connection.
//!
//! These tasks only translate between frames and [`Input`]s; all decisions are made by the
//! event loop. Everything read from the socket is untrusted, so a connection that breaks
//! the protocol is simply closed.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use swarm_kv::ClientResponse;
use swarm_raft::NodeId;
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::sleep;
use tracing::{debug, warn, Instrument};

use crate::event_loop::Input;
use crate::protocol::{read_frame, write_frame, Frame};

/// Responses buffered per client connection. If a client stops reading and this fills up,
/// further responses are dropped; the client retries on timeout.
const REPLY_QUEUE_CAPACITY: usize = 1024;

/// What every connection task needs to know about its node.
#[derive(Clone)]
pub struct Acceptor {
    pub id: NodeId,
    pub members: Arc<BTreeSet<NodeId>>,
    pub inbox: mpsc::Sender<Input>,
}

impl Acceptor {
    /// Accepts connections until the task is dropped. Connection tasks live in a local
    /// [`JoinSet`], so they die with it.
    // shortcut: no cap on concurrent connections, add one before exposing a node publicly.
    pub async fn run(self, listener: TcpListener) {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((stream, remote)) => {
                        let acceptor = self.clone();
                        connections.spawn(
                            async move {
                                if let Err(e) = acceptor.serve(stream).await {
                                    debug!(%remote, "connection closed: {e:#}");
                                }
                            }
                            .in_current_span(),
                        );
                    }
                    Err(e) => {
                        // Typically fd exhaustion; back off instead of spinning.
                        warn!("accept failed: {e}");
                        sleep(Duration::from_millis(100)).await;
                    }
                },
                Some(_) = connections.join_next() => {}
            }
        }
    }

    async fn serve(&self, stream: TcpStream) -> Result<()> {
        stream.set_nodelay(true)?;
        let (mut reader, writer) = stream.into_split();
        match read_frame(&mut reader).await? {
            None => Ok(()),
            Some(Frame::Hello { node_id }) if self.members.contains(&node_id) => {
                self.serve_peer(node_id, reader).await
            }
            Some(Frame::Hello { node_id }) => bail!("hello from unknown node {node_id}"),
            Some(first) => self.serve_client(first, reader, writer).await,
        }
    }

    async fn serve_peer(&self, peer: NodeId, mut reader: OwnedReadHalf) -> Result<()> {
        while let Some(frame) = read_frame(&mut reader).await? {
            match frame {
                Frame::Raft(envelope) if envelope.from == peer && envelope.to == self.id => {
                    if self.inbox.send(Input::Peer(envelope)).await.is_err() {
                        return Ok(()); // node is shutting down
                    }
                }
                other => bail!("unexpected frame on the connection of peer {peer}: {other:?}"),
            }
        }
        Ok(())
    }

    async fn serve_client(
        &self,
        first: Frame,
        mut reader: OwnedReadHalf,
        writer: OwnedWriteHalf,
    ) -> Result<()> {
        let (reply, replies) = mpsc::channel(REPLY_QUEUE_CAPACITY);
        let mut writer_task = JoinSet::new();
        writer_task.spawn(write_responses(writer, replies));

        // Reads are not cancel-safe, but when the writer dies the connection is abandoned.
        let requests = async {
            let mut next = Some(first);
            while let Some(frame) = next {
                let Frame::Request(request) = frame else {
                    bail!("unexpected frame on a client connection: {frame:?}");
                };
                let input = Input::Client {
                    request,
                    reply: reply.clone(),
                };
                if self.inbox.send(input).await.is_err() {
                    return Ok(()); // node is shutting down
                }
                next = read_frame(&mut reader).await?;
            }
            Ok(())
        };
        tokio::select! {
            result = requests => result,
            _ = writer_task.join_next() => Ok(()),
        }
    }
}

/// Writes responses as the event loop produces them, flushing once per burst. Ends when
/// every sender is gone or the socket fails.
async fn write_responses(writer: OwnedWriteHalf, mut replies: mpsc::Receiver<ClientResponse>) {
    let mut writer = BufWriter::new(writer);
    while let Some(response) = replies.recv().await {
        let burst = async {
            write_frame(&mut writer, &Frame::Response(response)).await?;
            while let Ok(response) = replies.try_recv() {
                write_frame(&mut writer, &Frame::Response(response)).await?;
            }
            writer.flush().await?;
            Ok::<_, crate::protocol::FrameError>(())
        };
        if burst.await.is_err() {
            return;
        }
    }
}
