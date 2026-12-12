//! Wire protocol shared by peers and clients.
//!
//! Every message is a *frame*: a `u32` big-endian payload length followed by that many
//! bytes of JSON encoding a [`Frame`]. One TCP listener per node serves both roles; the
//! first frame on an inbound connection tells the node who is talking:
//!
//! * `Hello { node_id }`: a peer. The connection is one-way from then on: the peer sends
//!   `Raft` frames, and the node answers (if at all) over its own outbound connection.
//! * `Request(..)`: a client. The node answers each request with a `Response(..)` frame on
//!   the same connection; responses may arrive out of order and are matched by
//!   `(client_id, seq)`.

use std::io;

use serde::{Deserialize, Serialize};
use swarm_kv::{ClientRequest, ClientResponse};
use swarm_raft::{Envelope, NodeId};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Largest payload accepted or produced. Bounds the memory a misbehaving peer can make
/// us commit with a single frame header.
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

const HEADER_LEN: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Frame {
    /// First frame of a peer connection: identifies the sending node.
    Hello {
        node_id: NodeId,
    },
    Raft(Envelope),
    Request(ClientRequest),
    Response(ClientResponse),
}

#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("frame of {0} bytes exceeds the {MAX_FRAME_LEN} byte limit")]
    TooLarge(usize),
    #[error("connection closed in the middle of a frame")]
    Truncated,
    #[error("malformed frame: {0}")]
    Malformed(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Serializes a frame including its length header.
pub fn encode(frame: &Frame) -> Result<Vec<u8>, FrameError> {
    let payload = serde_json::to_vec(frame)?;
    if payload.len() > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge(payload.len()));
    }
    let mut buf = Vec::with_capacity(HEADER_LEN + payload.len());
    // Cannot truncate: MAX_FRAME_LEN fits in a u32.
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(&payload);
    Ok(buf)
}

/// Writes one frame. Does not flush; callers batching several frames flush once.
pub async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, frame: &Frame) -> Result<(), FrameError> {
    writer.write_all(&encode(frame)?).await?;
    Ok(())
}

/// Reads one frame. Returns `Ok(None)` if the peer closed the connection cleanly between
/// frames, and [`FrameError::Truncated`] if it closed mid-frame.
///
/// Not cancel-safe: dropping the future mid-read loses bytes, so only use it where the
/// connection is abandoned afterwards (as every caller in this crate does).
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<Frame>, FrameError> {
    let mut header = [0u8; HEADER_LEN];
    let mut filled = 0;
    while filled < HEADER_LEN {
        match reader.read(&mut header[filled..]).await? {
            0 if filled == 0 => return Ok(None),
            0 => return Err(FrameError::Truncated),
            n => filled += n,
        }
    }

    let len = u32::from_be_bytes(header) as usize;
    if len > MAX_FRAME_LEN {
        return Err(FrameError::TooLarge(len));
    }

    // `take` + `read_to_end` grows the buffer as data actually arrives instead of
    // trusting the header and allocating `len` bytes up front.
    let mut payload = Vec::new();
    let read = reader.take(len as u64).read_to_end(&mut payload).await?;
    if read < len {
        return Err(FrameError::Truncated);
    }
    Ok(Some(serde_json::from_slice(&payload)?))
}

#[cfg(test)]
mod tests {
    use swarm_kv::{ClientError, Command, Op, OpResult};
    use swarm_raft::{Entry, Message};

    use super::*;

    fn samples() -> Vec<Frame> {
        vec![
            Frame::Hello { node_id: 3 },
            Frame::Raft(Envelope {
                from: 1,
                to: 2,
                msg: Message::AppendEntries {
                    term: 4,
                    prev_log_index: 7,
                    prev_log_term: 3,
                    entries: vec![Entry {
                        term: 4,
                        index: 8,
                        data: vec![0, 255, 7],
                    }],
                    leader_commit: 6,
                },
            }),
            Frame::Request(Command {
                client_id: 9,
                seq: 2,
                op: Op::Cas {
                    key: "k".into(),
                    expected: None,
                    new: "v".into(),
                },
            }),
            Frame::Response(ClientResponse {
                client_id: 9,
                seq: 2,
                result: Ok(OpResult::Cas { swapped: true }),
            }),
            Frame::Response(ClientResponse {
                client_id: 9,
                seq: 3,
                result: Err(ClientError::NotLeader { leader_hint: Some(1) }),
            }),
        ]
    }

    #[tokio::test]
    async fn roundtrip_back_to_back_frames() {
        let mut wire = Vec::new();
        for frame in samples() {
            write_frame(&mut wire, &frame).await.unwrap();
        }

        let mut reader = wire.as_slice();
        for expected in samples() {
            assert_eq!(read_frame(&mut reader).await.unwrap(), Some(expected));
        }
        assert_eq!(
            read_frame(&mut reader).await.unwrap(),
            None,
            "clean EOF between frames"
        );
    }

    #[tokio::test]
    async fn header_is_big_endian_payload_length() {
        let bytes = encode(&Frame::Hello { node_id: 1 }).unwrap();
        let len = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        assert_eq!(len, bytes.len() - 4);
    }

    #[tokio::test]
    async fn oversize_header_is_rejected_without_reading_the_body() {
        let header = (MAX_FRAME_LEN as u32 + 1).to_be_bytes();
        let err = read_frame(&mut header.as_slice()).await.unwrap_err();
        assert!(matches!(err, FrameError::TooLarge(n) if n == MAX_FRAME_LEN + 1));
    }

    #[tokio::test]
    async fn oversize_frame_is_refused_on_encode() {
        let frame = Frame::Request(Command {
            client_id: 1,
            seq: 1,
            op: Op::Put {
                key: "k".into(),
                value: "x".repeat(MAX_FRAME_LEN),
            },
        });
        assert!(matches!(encode(&frame), Err(FrameError::TooLarge(_))));
    }

    #[tokio::test]
    async fn truncated_header_and_payload_are_errors() {
        let full = encode(&Frame::Hello { node_id: 1 }).unwrap();

        for cut in [2, HEADER_LEN, full.len() - 1] {
            let err = read_frame(&mut &full[..cut]).await.unwrap_err();
            assert!(matches!(err, FrameError::Truncated), "cut at {cut}: {err:?}");
        }
    }

    #[tokio::test]
    async fn malformed_payload_is_an_error() {
        let payload = b"{\"not\":\"a frame\"}";
        let mut wire = (payload.len() as u32).to_be_bytes().to_vec();
        wire.extend_from_slice(payload);
        let err = read_frame(&mut wire.as_slice()).await.unwrap_err();
        assert!(matches!(err, FrameError::Malformed(_)));
    }
}
