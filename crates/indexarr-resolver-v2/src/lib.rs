//! BEP 9 metadata-fetch orchestrator.
//!
//! Drives the BitTorrent peer wire protocol end-to-end against a single
//! peer to retrieve the `info` dict for a known info_hash:
//!
//! 1. TCP connect.
//! 2. BitTorrent handshake (BEP 3).
//! 3. BEP 10 extended handshake — exchange `ut_metadata` IDs and learn
//!    the metadata size.
//! 4. BEP 9 — loop `ut_metadata` Request → Data per piece, accumulate.
//! 5. SHA1-verify the assembled metadata against the info_hash.
//!
//! Codec is provided by [`peer_protocol`](::peer_protocol)
//! (`librtbit-peer-protocol`); this crate is the orchestrator. Mirrors the
//! shape of `btpydht/metadata.py:217-340` from the Python audit reference.

use std::net::SocketAddr;
use std::time::Duration;

use bencode::bencode_serialize_to_writer;
use buffers::ByteBuf;
use indexarr_bep28::decode as decode_lt_tex;
use librtbit_core::{constants::CHUNK_SIZE, hash_id::Id20};
use peer_protocol::{
    Handshake, Message, MessageDeserializeError, SerializeError,
    extended::{ExtendedMessage, PeerExtendedMessageIds, ut_metadata::UtMetadata},
};

/// Our local BEP 10 extension ID for lt_tex (BEP 28). Peers that receive our
/// extended handshake will use this ID when sending lt_tex messages to us.
/// Must not collide with the IDs declared in `PeerExtendedMessageIds::my()`:
/// ut_pex=1, ut_metadata=3, ut_holepunch=4.
const LT_TEX_LOCAL_ID: u8 = 2;

/// Extended-handshake `m` dict that includes all extensions we support,
/// including `lt_tex` which is not yet part of `PeerExtendedMessageIds`.
/// Fields declared in alphabetical key order for bencode compliance.
#[derive(serde::Serialize)]
struct OurExtIds {
    lt_tex: u8,
    ut_holepunch: u8,
    ut_metadata: u8,
    ut_pex: u8,
}

/// Minimal outgoing extended-handshake (only `m` needed — all other fields
/// stay at their defaults, which bencode-serializes as absent).
#[derive(serde::Serialize)]
struct OurExtHandshake {
    m: OurExtIds,
}
use sha1::{Digest, Sha1};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

/// Default per-peer timeout for the entire metadata fetch.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Default timeout for establishing the initial TCP connection to a peer.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_millis(1500);

/// Default timeout for the 68-byte BEP 3 BitTorrent handshake after TCP connect.
const DEFAULT_BEP3_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(1200);

/// Default timeout for the BEP 10 extended handshake after BEP 3.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(2000);

/// Number of BEP 9 `ut_metadata` piece requests kept in flight per peer.
const METADATA_PIPELINE_DEPTH: u32 = 4;

/// Maximum metadata size we'll accept from a peer. 8 MiB ≈ ~250k file
/// torrents — well past any realistic value, guards against DoS.
pub const MAX_METADATA_SIZE: u32 = 8 * 1024 * 1024;

/// BEP 9 piece size (per spec, 16 KiB).
pub const METADATA_PIECE_SIZE: u32 = CHUNK_SIZE;

/// Errors raised by the metadata-fetch orchestrator.
#[derive(Debug, thiserror::Error)]
pub enum ResolverError {
    #[error("TCP connect failed: {0}")]
    Connect(#[source] std::io::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("timeout after {0:?}")]
    Timeout(Duration),
    #[error("peer sent handshake with mismatched info_hash")]
    HandshakeMismatch,
    #[error("peer does not support BEP 10 extended messaging")]
    ExtendedNotSupported,
    #[error("peer's extended handshake omitted ut_metadata id")]
    NoUtMetadataId,
    #[error("peer's extended handshake omitted metadata_size")]
    NoMetadataSize,
    #[error("metadata_size {0} exceeds limit ({MAX_METADATA_SIZE})")]
    MetadataTooLarge(u32),
    #[error("metadata_size is zero")]
    EmptyMetadata,
    #[error("peer rejected piece {0}")]
    PieceRejected(u32),
    #[error("peer sent piece {received} but we requested {expected}")]
    PieceOutOfOrder { expected: u32, received: u32 },
    #[error("metadata SHA1 hash mismatch")]
    HashMismatch,
    #[error("malformed peer message: {0}")]
    PeerProtocol(#[from] MessageDeserializeError),
    #[error("serialize error: {0}")]
    Serialize(#[from] SerializeError),
    #[error("bencode serialize: {0}")]
    BencodeSerialize(#[from] bencode::SerializeError),
    #[error("connection closed by peer mid-fetch")]
    UnexpectedEof,
}

/// Configuration for a single fetch attempt.
#[derive(Debug, Clone, Copy)]
pub struct FetchConfig {
    pub connect_timeout: Duration,
    pub handshake_timeout: Duration,
    pub timeout: Duration,
    pub max_metadata_size: u32,
}

impl Default for FetchConfig {
    fn default() -> Self {
        Self {
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            timeout: DEFAULT_TIMEOUT,
            max_metadata_size: MAX_METADATA_SIZE,
        }
    }
}

/// Result of a successful fetch.
#[derive(Debug)]
pub struct FetchedMetadata {
    /// Raw bencoded `info` dict bytes. SHA1 of this == info_hash.
    pub bytes: Vec<u8>,
    /// Peers we observed in BEP 11 (ut_pex) messages from the serving peer
    /// during the metadata fetch. Free peers — feed into a peer cache for
    /// future fetches against the same info_hash.
    pub harvested_peers: Vec<SocketAddr>,
    /// Tracker URLs harvested via BEP 28 (lt_tex) messages from the serving
    /// peer. Merge these into `torrents.trackers` for the info_hash.
    pub harvested_trackers: Vec<String>,
    /// Failures completed by other raced peers before this peer succeeded.
    pub prior_peer_failures: PeerFailureSummary,
    /// Peer address that delivered the metadata.
    pub winning_peer: Option<SocketAddr>,
    /// Peer addresses that failed TCP connect or timed out before completion.
    pub failed_peers: Vec<SocketAddr>,
}

/// Failure categories observed while racing peers for one info-hash.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PeerFailureSummary {
    pub total: u32,
    pub connect: u32,
    pub no_bep10: u32,
    pub timeout: u32,
    pub other: u32,
}

impl PeerFailureSummary {
    fn record(&mut self, error: &ResolverError) {
        self.total += 1;
        match error {
            ResolverError::Connect(_) => self.connect += 1,
            ResolverError::ExtendedNotSupported
            | ResolverError::NoUtMetadataId
            | ResolverError::NoMetadataSize => self.no_bep10 += 1,
            ResolverError::Timeout(_) => self.timeout += 1,
            _ => self.other += 1,
        }
    }

    /// Accumulate counts from another failure summary into `self`.
    pub fn merge(&mut self, other: Self) {
        self.total = self.total.saturating_add(other.total);
        self.connect = self.connect.saturating_add(other.connect);
        self.no_bep10 = self.no_bep10.saturating_add(other.no_bep10);
        self.timeout = self.timeout.saturating_add(other.timeout);
        self.other = self.other.saturating_add(other.other);
    }

    /// Returns true when at least one attempted peer completed a TCP connection.
    pub fn any_tcp_connected(&self) -> bool {
        self.connect < self.total
    }
}

/// Every candidate peer failed for an info-hash.
#[derive(Debug, thiserror::Error)]
#[error(
    "all {attempted} peers failed (connect={connect}, no_bep10={no_bep10}, timeout={timeout}, other={other}; last: {last})",
    attempted = .summary.total,
    connect = .summary.connect,
    no_bep10 = .summary.no_bep10,
    timeout = .summary.timeout,
    other = .summary.other,
)]
pub struct FetchPeersError {
    pub last: ResolverError,
    pub summary: PeerFailureSummary,
    pub failed_peers: Vec<SocketAddr>,
}

/// Generate a fresh peer_id with the standard rtbit-style prefix.
pub fn random_peer_id() -> Id20 {
    let mut bytes = [0u8; 20];
    bytes[..8].copy_from_slice(b"-IDXR01-");
    rand::fill(&mut bytes[8..]);
    Id20::new(bytes)
}

/// Maximum number of peer fetches we run concurrently for a single info_hash
/// inside [`fetch_from_peers`]. Bigger = faster first success but more
/// concurrent TCP connections; this gets multiplied by the caller's own
/// concurrency (e.g. resolver workers), so keep it modest.
pub const DEFAULT_MAX_CONCURRENT_PEERS: usize = 4;

/// Fetch BEP 9 metadata by racing up to `max_concurrent` peers in parallel,
/// returning the first one that succeeds.
///
/// Behaviour:
/// - Spawns up to `max_concurrent` peer fetches concurrently.
/// - As each one completes, if it succeeded the function returns immediately
///   and the remaining in-flight futures are cancelled by drop.
/// - If it failed, the next un-tried peer (if any) is started in its place.
/// - If every peer fails, returns the last error plus a category summary for
///   every peer attempted.
///
/// Empty `peers` slice → returns [`ResolverError::Connect`] with an
/// `ErrorKind::AddrNotAvailable` sentinel (no real connection was attempted).
pub async fn fetch_from_peers(
    info_hash: Id20,
    peers: &[SocketAddr],
    peer_id: Id20,
    config: FetchConfig,
    max_concurrent: usize,
) -> Result<FetchedMetadata, FetchPeersError> {
    use futures::stream::{FuturesUnordered, StreamExt};

    if peers.is_empty() {
        return Err(FetchPeersError {
            last: ResolverError::Connect(std::io::Error::new(
                std::io::ErrorKind::AddrNotAvailable,
                "no peers to try",
            )),
            summary: PeerFailureSummary::default(),
            failed_peers: Vec::new(),
        });
    }

    let cap = max_concurrent.max(1).min(peers.len());
    let mut next_idx = 0usize;
    let mut in_flight = FuturesUnordered::new();

    // Boxed-pinned futures so seed-pushes and top-up-pushes share a single
    // FuturesUnordered<...> element type (each `async move` block otherwise
    // has its own anonymous type).
    type PinFut = std::pin::Pin<
        Box<
            dyn std::future::Future<Output = (SocketAddr, Result<FetchedMetadata, ResolverError>)>
                + Send,
        >,
    >;
    let make_fut = |peer: SocketAddr| -> PinFut {
        Box::pin(async move {
            let result = fetch_from_peer(info_hash, peer, peer_id, config).await;
            (peer, result)
        })
    };

    while next_idx < cap {
        let peer = peers[next_idx];
        next_idx += 1;
        in_flight.push(make_fut(peer));
    }

    let mut summary = PeerFailureSummary::default();
    let mut last_err: Option<ResolverError> = None;
    let mut failed_peers: Vec<SocketAddr> = Vec::new();

    while let Some((peer, result)) = in_flight.next().await {
        match result {
            Ok(mut meta) => {
                meta.prior_peer_failures = summary;
                meta.winning_peer = Some(peer);
                meta.failed_peers = failed_peers;
                return Ok(meta);
            }
            Err(e) => {
                summary.record(&e);
                if matches!(e, ResolverError::Connect(_) | ResolverError::Timeout(_)) {
                    failed_peers.push(peer);
                }
                tracing::debug!(?peer, ?info_hash, error = %e, "BEP9 peer failed");
                last_err = Some(e);
            }
        }
        // Top up the in-flight pool with the next un-tried peer.
        if next_idx < peers.len() {
            let peer = peers[next_idx];
            next_idx += 1;
            in_flight.push(make_fut(peer));
        }
    }

    tracing::debug!(
        ?info_hash,
        total = summary.total,
        connect_fail = summary.connect,
        no_bep10 = summary.no_bep10,
        timeout = summary.timeout,
        other = summary.other,
        "all peers exhausted"
    );
    Err(FetchPeersError {
        last: last_err.unwrap_or(ResolverError::UnexpectedEof),
        summary,
        failed_peers,
    })
}

/// Fetch BEP 9 metadata for `info_hash` from a single peer at `peer_addr`.
///
/// On success returns the raw bencoded `info` dict bytes. The bytes are
/// SHA1-verified to match `info_hash` before returning — caller can trust
/// the payload is authentic.
pub async fn fetch_from_peer(
    info_hash: Id20,
    peer_addr: SocketAddr,
    peer_id: Id20,
    config: FetchConfig,
) -> Result<FetchedMetadata, ResolverError> {
    let connect_timeout = config.connect_timeout.min(config.timeout);
    let handshake_timeout = config.handshake_timeout.min(config.timeout);
    let task = fetch_inner(
        info_hash,
        peer_addr,
        peer_id,
        connect_timeout,
        handshake_timeout,
        config.timeout,
    );
    match tokio::time::timeout(config.timeout, task).await {
        Ok(result) => {
            let mut metadata = result?;
            verify_size(metadata.bytes.len(), config.max_metadata_size)?;
            verify_hash(&metadata.bytes, info_hash)?;
            // Defensive: shrink to capacity = len so the caller doesn't carry
            // a giant pre-allocated buffer around.
            metadata.bytes.shrink_to_fit();
            Ok(metadata)
        }
        Err(_) => Err(ResolverError::Timeout(config.timeout)),
    }
}

fn verify_size(actual: usize, max: u32) -> Result<(), ResolverError> {
    if actual as u64 > max as u64 {
        return Err(ResolverError::MetadataTooLarge(actual as u32));
    }
    Ok(())
}

fn verify_hash(metadata: &[u8], info_hash: Id20) -> Result<(), ResolverError> {
    let mut h = Sha1::new();
    h.update(metadata);
    let digest: [u8; 20] = h.finalize().into();
    if digest == info_hash.0 {
        Ok(())
    } else {
        Err(ResolverError::HashMismatch)
    }
}

async fn fetch_inner(
    info_hash: Id20,
    peer_addr: SocketAddr,
    peer_id: Id20,
    connect_timeout: Duration,
    handshake_timeout: Duration,
    total_timeout: Duration,
) -> Result<FetchedMetadata, ResolverError> {
    let t0 = std::time::Instant::now();
    let mut stream =
        match tokio::time::timeout(connect_timeout, TcpStream::connect(peer_addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(e)) => return Err(ResolverError::Connect(e)),
            Err(_) => {
                return Err(ResolverError::Connect(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("tcp connect timed out after {connect_timeout:?}"),
                )));
            }
        };
    tracing::debug!(?peer_addr, ms = t0.elapsed().as_millis(), "TCP connected");

    // PEX harvest accumulator (BEP 11) — populated as ut_pex messages arrive.
    let mut harvested_peers: Vec<SocketAddr> = Vec::new();
    // Tracker harvest accumulator (BEP 28) — populated as lt_tex messages arrive.
    let mut harvested_trackers: Vec<String> = Vec::new();

    // ─── BEP 3 (1.2s) + BEP 10 (2.0s) handshakes ──────────────────────────
    let bep3_timeout = handshake_timeout.min(DEFAULT_BEP3_HANDSHAKE_TIMEOUT);
    tokio::time::timeout(bep3_timeout, async {
        let our_handshake = Handshake::new(info_hash, peer_id);
        let mut hs_buf = [0u8; 68];
        let n = our_handshake.serialize_unchecked_len(&mut hs_buf);
        debug_assert_eq!(n, 68);
        stream.write_all(&hs_buf).await?;

        let mut their_hs_buf = [0u8; 68];
        stream.read_exact(&mut their_hs_buf).await?;
        let (their_hs, _) = Handshake::deserialize(&their_hs_buf)?;
        if their_hs.info_hash != info_hash {
            return Err(ResolverError::HandshakeMismatch);
        }
        if !their_hs.supports_extended() {
            tracing::debug!(
                ?peer_addr,
                ms = t0.elapsed().as_millis(),
                "peer rejected: no BEP10 extension bit"
            );
            return Err(ResolverError::ExtendedNotSupported);
        }
        Ok(())
    })
    .await
    .map_err(|_| ResolverError::Timeout(bep3_timeout))??;
    tracing::debug!(?peer_addr, ms = t0.elapsed().as_millis(), "BT handshake ok");

    let (ut_metadata_id, total_size) = tokio::time::timeout(handshake_timeout, async {
        send_extended_handshake(&mut stream).await?;
        recv_extended_handshake(&mut stream, &mut harvested_peers, &mut harvested_trackers).await
    })
    .await
    .map_err(|_| ResolverError::Timeout(handshake_timeout))??;

    if total_size == 0 {
        return Err(ResolverError::EmptyMetadata);
    }
    if total_size > MAX_METADATA_SIZE {
        return Err(ResolverError::MetadataTooLarge(total_size));
    }
    tracing::debug!(
        ?peer_addr,
        ut_metadata_id,
        total_size,
        ms = t0.elapsed().as_millis(),
        "ext handshake ok"
    );

    // ─── Pipelined BEP 9 piece loop ──────────────────────────────────────
    let piece_idle_timeout = if total_timeout <= Duration::from_secs(3) {
        handshake_timeout
    } else {
        handshake_timeout
            .max(Duration::from_secs(3))
            .min(total_timeout)
    };
    let total_pieces = total_size.div_ceil(METADATA_PIECE_SIZE);
    let mut metadata = vec![0u8; total_size as usize];
    let peer_ids = PeerExtendedMessageIds {
        ut_metadata: Some(ut_metadata_id),
        ..Default::default()
    };
    let mut next_to_request = 0u32;
    let mut in_flight = 0u32;
    let mut received_count = 0u32;
    let mut received = vec![false; total_pieces as usize];

    while received_count < total_pieces {
        while next_to_request < total_pieces && in_flight < METADATA_PIPELINE_DEPTH {
            send_metadata_request(&mut stream, next_to_request, peer_ids).await?;
            next_to_request += 1;
            in_flight += 1;
        }
        let (piece, chunk) = tokio::time::timeout(
            piece_idle_timeout,
            recv_metadata_piece(&mut stream, &mut harvested_peers, &mut harvested_trackers),
        )
        .await
        .map_err(|_| ResolverError::Timeout(piece_idle_timeout))??;

        if piece >= total_pieces || received[piece as usize] {
            return Err(ResolverError::PieceOutOfOrder {
                expected: received_count,
                received: piece,
            });
        }
        let offset = (piece as usize) * METADATA_PIECE_SIZE as usize;
        let expected_len = (METADATA_PIECE_SIZE as usize).min(metadata.len() - offset);
        if chunk.len() != expected_len {
            return Err(ResolverError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unexpected metadata piece length",
            )));
        }
        metadata[offset..offset + expected_len].copy_from_slice(&chunk);
        received[piece as usize] = true;
        received_count += 1;
        in_flight -= 1;
        tracing::trace!(piece, len = chunk.len(), "ut_metadata piece ok");
    }

    if !harvested_peers.is_empty() {
        harvested_peers.sort();
        harvested_peers.dedup();
        tracing::trace!(?peer_addr, count = harvested_peers.len(), "ut_pex harvest");
    }

    if !harvested_trackers.is_empty() {
        harvested_trackers.sort();
        harvested_trackers.dedup();
        tracing::trace!(
            ?peer_addr,
            count = harvested_trackers.len(),
            "lt_tex harvest"
        );
    }

    Ok(FetchedMetadata {
        bytes: metadata,
        harvested_peers,
        harvested_trackers,
        prior_peer_failures: PeerFailureSummary::default(),
        winning_peer: None,
        failed_peers: Vec::new(),
    })
}

async fn send_extended_handshake(stream: &mut TcpStream) -> Result<(), ResolverError> {
    // Build the bencoded extended-handshake payload with our full extension
    // map, including lt_tex (BEP 28) which is not in PeerExtendedMessageIds.
    // Using a custom struct keeps the IDs explicit and in alphabetical key
    // order (required by bencode spec).
    let mut payload = Vec::with_capacity(64);
    let h = OurExtHandshake {
        m: OurExtIds {
            lt_tex: LT_TEX_LOCAL_ID,
            ut_holepunch: peer_protocol::MY_EXTENDED_UT_HOLEPUNCH,
            ut_metadata: peer_protocol::MY_EXTENDED_UT_METADATA,
            ut_pex: peer_protocol::MY_EXTENDED_UT_PEX,
        },
    };
    bencode_serialize_to_writer(&h, &mut payload)?;

    // Wire layout: 4-byte length prefix | msg_id (20 = MSGID_EXTENDED) | emsg_id (0 = handshake) | payload
    let body_len = 1 + 1 + payload.len();
    let total_len = 4 + body_len;
    let mut frame = vec![0u8; total_len];
    frame[0..4].copy_from_slice(&(body_len as u32).to_be_bytes());
    frame[4] = MSGID_EXTENDED;
    frame[5] = 0; // ext-handshake message-type id
    frame[6..].copy_from_slice(&payload);
    stream.write_all(&frame).await?;
    Ok(())
}

async fn recv_extended_handshake(
    stream: &mut TcpStream,
    harvested_peers: &mut Vec<SocketAddr>,
    harvested_trackers: &mut Vec<String>,
) -> Result<(u8, u32), ResolverError> {
    loop {
        let frame = read_frame(stream).await?;
        let (msg, _) = Message::deserialize(&frame, &[])?;
        match msg {
            Message::Extended(ExtendedMessage::Handshake(eh)) => {
                let m = eh.peer_extended_messages();
                let id = m.ut_metadata.ok_or(ResolverError::NoUtMetadataId)?;
                let size = eh.metadata_size.ok_or(ResolverError::NoMetadataSize)?;
                return Ok((id, size));
            }
            Message::Extended(ExtendedMessage::UtPex(pex)) => {
                harvest_pex(&pex, harvested_peers);
                continue;
            }
            Message::Extended(ExtendedMessage::Dyn(id, ref payload)) if id == LT_TEX_LOCAL_ID => {
                let mut raw = Vec::new();
                let _ = bencode_serialize_to_writer(payload, &mut raw);
                harvest_lt_tex(&raw, harvested_trackers);
                continue;
            }
            other => {
                tracing::trace!(?other, "ignoring pre-extended-handshake message");
                continue;
            }
        }
    }
}

async fn send_metadata_request(
    stream: &mut TcpStream,
    piece: u32,
    peer_ids: PeerExtendedMessageIds,
) -> Result<(), ResolverError> {
    // Wire frame: 4-byte len prefix + 1 byte msg_id + 1 byte emsg_id + bencoded Request dict.
    // peer_protocol's `Message::serialize` reads the peer's ut_metadata id from
    // the `peer_extended_messages` callback so we don't need to pass it explicitly.
    let msg = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece)));
    // 128 bytes is plenty for the worst-case Request frame (~30 bytes actual).
    let mut buf = vec![0u8; 128];
    let n = msg.serialize(&mut buf, &|| peer_ids)?;
    stream.write_all(&buf[..n]).await?;
    Ok(())
}

async fn recv_metadata_piece(
    stream: &mut TcpStream,
    harvested_peers: &mut Vec<SocketAddr>,
    harvested_trackers: &mut Vec<String>,
) -> Result<(u32, Vec<u8>), ResolverError> {
    loop {
        let frame = read_frame(stream).await?;
        let (msg, _) = Message::deserialize(&frame, &[])?;
        match msg {
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(d))) => {
                let piece = d.piece();
                let mut out = vec![0u8; d.len()];
                d.copy_to_slice(&mut out);
                return Ok((piece, out));
            }
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Reject(p))) => {
                return Err(ResolverError::PieceRejected(p));
            }
            Message::Extended(ExtendedMessage::UtPex(pex)) => {
                harvest_pex(&pex, harvested_peers);
                continue;
            }
            Message::Extended(ExtendedMessage::Dyn(id, ref payload)) if id == LT_TEX_LOCAL_ID => {
                let mut raw = Vec::new();
                let _ = bencode_serialize_to_writer(payload, &mut raw);
                harvest_lt_tex(&raw, harvested_trackers);
                continue;
            }
            _ => continue,
        }
    }
}

/// Pull peer addresses out of a `ut_pex` (BEP 11) message into the harvest
/// accumulator. We only take `added` peers; `dropped` peers are by definition
/// no longer useful.
fn harvest_pex(
    pex: &peer_protocol::extended::ut_pex::UtPex<ByteBuf<'_>>,
    harvested: &mut Vec<SocketAddr>,
) {
    for info in pex.added_peers() {
        harvested.push(info.addr);
    }
}

/// Parse a bencoded lt_tex (BEP 28) payload and append valid tracker URLs to
/// `harvested`. Invalid UTF-8 or malformed payloads are silently skipped.
fn harvest_lt_tex(raw: &[u8], harvested: &mut Vec<String>) {
    let Ok(msg) = decode_lt_tex(raw) else {
        return;
    };
    for (url_bytes, _flags) in msg.iter() {
        if let Ok(url) = std::str::from_utf8(url_bytes) {
            harvested.push(url.to_owned());
        }
    }
}

/// Read a single length-prefixed peer-protocol frame: `[4-byte BE len][body]`.
/// Returns the full frame including the prefix, ready to feed into
/// `Message::deserialize`.
async fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>, ResolverError> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .map_err(eof_to_resolver)?;
    let body_len = u32::from_be_bytes(len_buf) as usize;
    let mut frame = vec![0u8; 4 + body_len];
    frame[0..4].copy_from_slice(&len_buf);
    if body_len > 0 {
        stream
            .read_exact(&mut frame[4..])
            .await
            .map_err(eof_to_resolver)?;
    }
    Ok(frame)
}

fn eof_to_resolver(e: std::io::Error) -> ResolverError {
    if e.kind() == std::io::ErrorKind::UnexpectedEof {
        ResolverError::UnexpectedEof
    } else {
        ResolverError::Io(e)
    }
}

const MSGID_EXTENDED: u8 = 20;

#[cfg(test)]
mod failure_summary_tests {
    use super::*;

    #[test]
    fn peer_failures_are_classified_for_observability() {
        let mut summary = PeerFailureSummary::default();
        summary.record(&ResolverError::Connect(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "refused",
        )));
        summary.record(&ResolverError::NoMetadataSize);
        summary.record(&ResolverError::Timeout(Duration::from_secs(15)));
        summary.record(&ResolverError::HashMismatch);

        assert_eq!(
            summary,
            PeerFailureSummary {
                total: 4,
                connect: 1,
                no_bep10: 1,
                timeout: 1,
                other: 1,
            }
        );
    }

    #[test]
    fn failure_summary_merge_and_tcp_reachability_work() {
        let mut combined = PeerFailureSummary {
            total: 3,
            connect: 3,
            ..Default::default()
        };
        assert!(!combined.any_tcp_connected());
        assert!(!PeerFailureSummary::default().any_tcp_connected());

        combined.merge(PeerFailureSummary {
            total: 2,
            connect: 1,
            timeout: 1,
            ..Default::default()
        });
        assert_eq!(combined.total, 5);
        assert_eq!(combined.connect, 4);
        assert_eq!(combined.timeout, 1);
        assert!(combined.any_tcp_connected());
    }
}
