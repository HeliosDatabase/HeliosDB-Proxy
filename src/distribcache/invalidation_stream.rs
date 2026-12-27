//! HMAC-SHA256 authenticated, replay-protected cache invalidation stream (`HINV` v1).
//!
//! Replaces the legacy unauthenticated TCP peer cache mesh with a minimal,
//! fail-closed invalidation stream between proxy instances:
//!
//! - Every frame (invalidation, catch-up subscription, catch-up batch, and ACK)
//!   is signed with HMAC-SHA256 over a domain-separated header + payload and
//!   verified in constant time (`hmac::Mac::verify_slice`).
//! - A listener without a configured shared secret refuses all connections
//!   fail-closed; no unauthenticated TCP port can accept or apply invalidations.
//! - Replay protection combines a bounded `±max_skew_secs` timestamp window
//!   (default 60 s, matching `[fleet]`), a 128-bit random per-frame nonce
//!   tracked in a bounded deduplication window, and strictly monotonic per-sender
//!   `(epoch, seq)` sequence watermarks.
//! - Outbound delivery streams events in strict `seq` order over persistent per-peer
//!   TCP connections. On reconnect, sequence gaps, history-ring eviction, or a
//!   sender restart (new `epoch`), the receiver either replays all missed
//!   invalidations from the sender's bounded history buffer or triggers a full
//!   cache generation bump (`invalidate_all`), guaranteeing zero stale rows.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use hmac::{Hmac, Mac};
use parking_lot::{Mutex, RwLock};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

type HmacSha256 = Hmac<Sha256>;

/// Wire magic for authenticated invalidation stream frames.
pub const INVALIDATION_MAGIC: [u8; 4] = *b"HINV";
/// Current wire protocol version.
pub const INVALIDATION_VERSION: u8 = 1;
/// Domain separation prefix bound into every HMAC-SHA256 tag.
pub const INVALIDATION_DOMAIN_SEP: &[u8] = b"helios-invalidation-stream-v1\0";
/// Default maximum allowed clock skew on signed frames (matches `[fleet]`).
pub const DEFAULT_MAX_SKEW_SECS: u64 = 60;
/// Default bounded invalidation history retained for peer reconnect catch-up.
pub const DEFAULT_HISTORY_LEN: usize = 16_384;
/// Default bounded deduplication window for seen frame nonces.
pub const DEFAULT_REPLAY_NONCE_CAP: usize = 65_536;
/// Default per-RPC connect/read/write timeout.
pub const DEFAULT_STREAM_TIMEOUT: Duration = Duration::from_secs(5);
/// Hard cap on any single wire frame payload (1 MiB).
pub const MAX_FRAME_PAYLOAD: usize = 1024 * 1024;
/// Hard cap on sender node identifier length.
pub const MAX_SENDER_ID_LEN: usize = 256;
/// Fixed header prefix size before `sender_id` bytes:
/// `magic(4) + version(1) + kind(1) + timestamp(8) + seq(8) + epoch(8) + nonce(16) + sender_id_len(2)`.
const FIXED_HEADER_LEN: usize = 4 + 1 + 1 + 8 + 8 + 8 + 16 + 2;
/// HMAC-SHA256 tag size.
const HMAC_TAG_LEN: usize = 32;

/// Wire frame discriminator.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    InvalidateTables = 1,
    InvalidateAll = 2,
    Subscribe = 3,
    Ack = 4,
    CatchupBatch = 5,
    Reject = 6,
}

impl TryFrom<u8> for FrameKind {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::InvalidateTables),
            2 => Ok(Self::InvalidateAll),
            3 => Ok(Self::Subscribe),
            4 => Ok(Self::Ack),
            5 => Ok(Self::CatchupBatch),
            6 => Ok(Self::Reject),
            _ => Err(()),
        }
    }
}

/// Wire rejection reason code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RejectCode {
    Unauthenticated,
    InvalidAuth,
    StaleTimestamp,
    Replay,
    Malformed,
}

/// Error returned when encoding, decoding, or authenticating a stream frame.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FrameError {
    #[error("invalidation stream secret is not configured")]
    MissingSecret,
    #[error("unexpected EOF while reading invalidation frame")]
    Eof,
    #[error("I/O error: {0}")]
    Io(String),
    #[error("malformed invalidation frame: {0}")]
    Malformed(String),
    #[error("invalid HMAC-SHA256 authentication tag")]
    InvalidAuth,
    #[error("timestamp {timestamp_secs} outside ±{max_skew_secs}s window of {now_secs}")]
    StaleTimestamp {
        timestamp_secs: u64,
        now_secs: u64,
        max_skew_secs: u64,
    },
    #[error("replayed or stale invalidation frame: {0}")]
    Replay(String),
}

/// Scope of one sequenced invalidation event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InvalidationScope {
    Tables(Vec<String>),
    All,
}

/// One invalidation event assigned a strictly monotonic sequence number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SequencedInvalidation {
    pub seq: u64,
    pub epoch: u64,
    pub scope: InvalidationScope,
}

/// Catch-up response decision for a reconnecting peer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CatchupDecision {
    /// Ordered missed events strictly after the peer's last sequence.
    Events(Vec<SequencedInvalidation>),
    /// Peer fell outside the retained history window or sender epoch changed;
    /// peer must perform a full cache generation bump (`invalidate_all`).
    FullReset,
}

/// Postcard-encoded payload carried inside a [`SignedFrame`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum FramePayload {
    Tables(Vec<String>),
    All,
    Subscribe {
        last_epoch: u64,
        since_seq: u64,
    },
    Ack {
        acked_seq: u64,
        acked_epoch: u64,
        full_reset_triggered: bool,
    },
    CatchupBatch {
        sender_epoch: u64,
        current_seq: u64,
        decision: CatchupDecision,
    },
    Reject {
        code: RejectCode,
        reason: String,
    },
}

/// Decoded and authenticated invalidation stream frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedFrame {
    pub kind: FrameKind,
    pub timestamp_secs: u64,
    pub seq: u64,
    pub epoch: u64,
    pub nonce: [u8; 16],
    pub sender_id: String,
    pub payload: Vec<u8>,
}

impl SignedFrame {
    /// Build a new frame stamped with the current UNIX timestamp and a fresh
    /// 128-bit cryptographic nonce.
    pub fn new(
        kind: FrameKind,
        seq: u64,
        epoch: u64,
        sender_id: impl Into<String>,
        payload: &FramePayload,
    ) -> Result<Self, FrameError> {
        let mut nonce = [0u8; 16];
        rand::thread_rng().fill_bytes(&mut nonce);
        let bytes = postcard::to_stdvec(payload)
            .map_err(|e| FrameError::Malformed(format!("encode payload: {e}")))?;
        Ok(Self {
            kind,
            timestamp_secs: unix_now_secs(),
            seq,
            epoch,
            nonce,
            sender_id: sender_id.into(),
            payload: bytes,
        })
    }

    /// Decode the postcard payload of this frame.
    pub fn decode_payload(&self) -> Result<FramePayload, FrameError> {
        postcard::from_bytes(&self.payload)
            .map_err(|e| FrameError::Malformed(format!("decode payload: {e}")))
    }

    /// Serialize and append a 32-byte HMAC-SHA256 tag over the complete frame.
    pub fn encode_signed(&self, secret: &[u8]) -> Result<Vec<u8>, FrameError> {
        if secret.is_empty() {
            return Err(FrameError::MissingSecret);
        }
        let sid_bytes = self.sender_id.as_bytes();
        if sid_bytes.is_empty() || sid_bytes.len() > MAX_SENDER_ID_LEN {
            return Err(FrameError::Malformed(format!(
                "sender_id length {} outside 1..={MAX_SENDER_ID_LEN}",
                sid_bytes.len()
            )));
        }
        if self.payload.len() > MAX_FRAME_PAYLOAD {
            return Err(FrameError::Malformed(format!(
                "payload length {} exceeds {MAX_FRAME_PAYLOAD}",
                self.payload.len()
            )));
        }

        let body_len = FIXED_HEADER_LEN + sid_bytes.len() + 4 + self.payload.len();
        let mut out = Vec::with_capacity(body_len + HMAC_TAG_LEN);
        out.extend_from_slice(&INVALIDATION_MAGIC);
        out.push(INVALIDATION_VERSION);
        out.push(self.kind as u8);
        out.extend_from_slice(&self.timestamp_secs.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.epoch.to_be_bytes());
        out.extend_from_slice(&self.nonce);
        out.extend_from_slice(&(sid_bytes.len() as u16).to_be_bytes());
        out.extend_from_slice(sid_bytes);
        out.extend_from_slice(&(self.payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&self.payload);

        let tag = compute_tag(secret, &out);
        out.extend_from_slice(&tag);
        Ok(out)
    }

    /// Read one frame from `reader`, authenticate its HMAC-SHA256 tag in
    /// constant time, and enforce the `±max_skew_secs` timestamp window.
    pub async fn read_and_verify<R: AsyncRead + Unpin>(
        reader: &mut R,
        secret: &[u8],
        now_secs: u64,
        max_skew_secs: u64,
    ) -> Result<Self, FrameError> {
        if secret.is_empty() {
            return Err(FrameError::MissingSecret);
        }
        let mut magic = [0u8; 4];
        match reader.read_exact(&mut magic[..1]).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Err(FrameError::Eof),
            Err(e) => return Err(FrameError::Io(e.to_string())),
        }
        reader.read_exact(&mut magic[1..]).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                FrameError::Malformed("truncated frame magic".to_string())
            } else {
                FrameError::Io(e.to_string())
            }
        })?;
        if magic != INVALIDATION_MAGIC {
            return Err(FrameError::Malformed("bad frame magic".to_string()));
        }

        let mut header = [0u8; FIXED_HEADER_LEN];
        header[0..4].copy_from_slice(&magic);
        reader.read_exact(&mut header[4..]).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                FrameError::Malformed("truncated frame header".to_string())
            } else {
                FrameError::Io(e.to_string())
            }
        })?;

        if header[4] != INVALIDATION_VERSION {
            return Err(FrameError::Malformed(format!(
                "unsupported frame version {}",
                header[4]
            )));
        }
        let kind = FrameKind::try_from(header[5])
            .map_err(|()| FrameError::Malformed(format!("unknown frame kind {}", header[5])))?;
        let timestamp_secs = u64::from_be_bytes(header[6..14].try_into().unwrap());
        let seq = u64::from_be_bytes(header[14..22].try_into().unwrap());
        let epoch = u64::from_be_bytes(header[22..30].try_into().unwrap());
        let mut nonce = [0u8; 16];
        nonce.copy_from_slice(&header[30..46]);
        let sid_len = u16::from_be_bytes([header[46], header[47]]) as usize;
        if sid_len == 0 || sid_len > MAX_SENDER_ID_LEN {
            return Err(FrameError::Malformed(format!(
                "invalid sender_id length {sid_len}"
            )));
        }

        let mut sid_and_plen = vec![0u8; sid_len + 4];
        reader
            .read_exact(&mut sid_and_plen)
            .await
            .map_err(|e| FrameError::Malformed(format!("truncated sender_id/len: {e}")))?;
        let sid_bytes = &sid_and_plen[..sid_len];
        let payload_len = u32::from_be_bytes([
            sid_and_plen[sid_len],
            sid_and_plen[sid_len + 1],
            sid_and_plen[sid_len + 2],
            sid_and_plen[sid_len + 3],
        ]) as usize;
        if payload_len > MAX_FRAME_PAYLOAD {
            return Err(FrameError::Malformed(format!(
                "payload length {payload_len} exceeds {MAX_FRAME_PAYLOAD}"
            )));
        }

        let mut payload_and_tag = vec![0u8; payload_len + HMAC_TAG_LEN];
        reader
            .read_exact(&mut payload_and_tag)
            .await
            .map_err(|e| FrameError::Malformed(format!("truncated payload/tag: {e}")))?;
        let (payload, tag) = payload_and_tag.split_at(payload_len);

        // Authenticate before trusting timestamp or payload contents.
        let mut mac =
            HmacSha256::new_from_slice(secret).expect("HMAC-SHA256 accepts arbitrary key length");
        mac.update(INVALIDATION_DOMAIN_SEP);
        mac.update(&header);
        mac.update(&sid_and_plen);
        mac.update(payload);
        mac.verify_slice(tag).map_err(|_| FrameError::InvalidAuth)?;

        if now_secs.abs_diff(timestamp_secs) > max_skew_secs {
            return Err(FrameError::StaleTimestamp {
                timestamp_secs,
                now_secs,
                max_skew_secs,
            });
        }

        let sender_id = String::from_utf8(sid_bytes.to_vec())
            .map_err(|_| FrameError::Malformed("non-UTF-8 sender_id".to_string()))?;

        Ok(Self {
            kind,
            timestamp_secs,
            seq,
            epoch,
            nonce,
            sender_id,
            payload: payload.to_vec(),
        })
    }

    /// Write an encoded signed frame to `writer` and flush it.
    pub async fn write_signed<W: AsyncWrite + Unpin>(
        &self,
        writer: &mut W,
        secret: &[u8],
    ) -> Result<(), FrameError> {
        let raw = self.encode_signed(secret)?;
        writer
            .write_all(&raw)
            .await
            .map_err(|e| FrameError::Io(e.to_string()))?;
        writer
            .flush()
            .await
            .map_err(|e| FrameError::Io(e.to_string()))
    }
}

fn compute_tag(secret: &[u8], body: &[u8]) -> [u8; HMAC_TAG_LEN] {
    let mut mac =
        HmacSha256::new_from_slice(secret).expect("HMAC-SHA256 accepts arbitrary key length");
    mac.update(INVALIDATION_DOMAIN_SEP);
    mac.update(body);
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; HMAC_TAG_LEN];
    out.copy_from_slice(&bytes);
    out
}

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn generate_epoch() -> u64 {
    let mut buf = [0u8; 8];
    rand::thread_rng().fill_bytes(&mut buf);
    u64::from_be_bytes(buf).max(1)
}

/// Outcome of an invalidation broadcast across configured peers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PeerOpReport {
    /// Peers that returned an authenticated acknowledgement.
    pub acknowledged: Vec<SocketAddr>,
    /// Peers that failed or were rejected, with reason.
    pub failed: Vec<(SocketAddr, String)>,
}

impl PeerOpReport {
    /// `true` when every targeted peer returned a verified acknowledgement.
    pub fn is_complete(&self) -> bool {
        self.failed.is_empty()
    }
}

/// Configuration for an [`InvalidationStream`] node.
#[derive(Debug, Clone)]
pub struct InvalidationStreamConfig {
    /// Unique identifier for this node in signed frame headers.
    pub node_id: String,
    /// Shared HMAC-SHA256 secret. `None` or empty fails closed for both
    /// inbound serving and outbound delivery.
    pub secret: Option<String>,
    /// Remote peer addresses (`host:port`) listening for invalidation streams.
    pub peers: Vec<SocketAddr>,
    /// Allowed clock skew on signed frames (seconds, default `60`).
    pub max_skew_secs: u64,
    /// Maximum recent invalidation events retained for reconnect catch-up.
    pub history_len: usize,
    /// Maximum seen frame nonces retained for replay rejection.
    pub replay_nonce_cap: usize,
    /// Per-RPC connect/read/write timeout.
    pub timeout: Duration,
}

impl Default for InvalidationStreamConfig {
    fn default() -> Self {
        Self {
            node_id: format!("proxy-{}", uuid::Uuid::new_v4()),
            secret: None,
            peers: Vec::new(),
            max_skew_secs: DEFAULT_MAX_SKEW_SECS,
            history_len: DEFAULT_HISTORY_LEN,
            replay_nonce_cap: DEFAULT_REPLAY_NONCE_CAP,
            timeout: DEFAULT_STREAM_TIMEOUT,
        }
    }
}

/// Snapshot of invalidation stream counters and rejection telemetry.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InvalidationStreamStats {
    pub events_published: u64,
    pub events_applied: u64,
    pub full_resets_triggered: u64,
    pub catchups_completed: u64,
    pub rejected_unauthenticated: u64,
    pub rejected_auth: u64,
    pub rejected_stale_timestamp: u64,
    pub rejected_replay: u64,
    pub rejected_malformed: u64,
    pub delivery_failures: u64,
    pub current_seq: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy)]
struct PeerWatermark {
    epoch: u64,
    last_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApplyPlan {
    ApplyOnly,
    FullResetThenApply,
}

struct ReplayTracker {
    seen_nonces: HashMap<(String, [u8; 16]), u64>,
    nonce_order: VecDeque<(u64, String, [u8; 16])>,
    watermarks: HashMap<String, PeerWatermark>,
    nonce_cap: usize,
}

impl ReplayTracker {
    fn new(nonce_cap: usize) -> Self {
        Self {
            seen_nonces: HashMap::new(),
            nonce_order: VecDeque::new(),
            watermarks: HashMap::new(),
            nonce_cap: nonce_cap.max(64),
        }
    }

    fn prune_nonces(&mut self, now_secs: u64, max_skew_secs: u64) {
        let cutoff = now_secs.saturating_sub(max_skew_secs.saturating_mul(2).max(1));
        while let Some((ts, _, _)) = self.nonce_order.front() {
            if *ts < cutoff || self.seen_nonces.len() > self.nonce_cap {
                if let Some((_, sid, nonce)) = self.nonce_order.pop_front() {
                    self.seen_nonces.remove(&(sid, nonce));
                }
            } else {
                break;
            }
        }
    }

    fn record_nonce(
        &mut self,
        sender_id: &str,
        nonce: [u8; 16],
        ts: u64,
        now_secs: u64,
        max_skew_secs: u64,
    ) -> Result<(), FrameError> {
        self.prune_nonces(now_secs, max_skew_secs);
        let key = (sender_id.to_string(), nonce);
        if self.seen_nonces.contains_key(&key) {
            return Err(FrameError::Replay(format!(
                "duplicate nonce from sender '{sender_id}'"
            )));
        }
        self.seen_nonces.insert(key.clone(), ts);
        self.nonce_order.push_back((ts, key.0, key.1));
        if self.seen_nonces.len() > self.nonce_cap {
            self.prune_nonces(now_secs, max_skew_secs);
        }
        Ok(())
    }

    fn check_and_advance_invalidation(
        &mut self,
        frame: &SignedFrame,
        now_secs: u64,
        max_skew_secs: u64,
    ) -> Result<ApplyPlan, FrameError> {
        if frame.seq == 0 {
            return Err(FrameError::Malformed(
                "invalidation sequence number must be >= 1".to_string(),
            ));
        }
        if frame.epoch == 0 {
            return Err(FrameError::Malformed(
                "invalidation epoch must be >= 1".to_string(),
            ));
        }
        self.record_nonce(
            &frame.sender_id,
            frame.nonce,
            frame.timestamp_secs,
            now_secs,
            max_skew_secs,
        )?;

        let plan = match self.watermarks.get(&frame.sender_id).copied() {
            None => {
                if frame.seq == 1 {
                    ApplyPlan::ApplyOnly
                } else {
                    ApplyPlan::FullResetThenApply
                }
            }
            Some(prev) if prev.epoch != frame.epoch => ApplyPlan::FullResetThenApply,
            Some(prev) if frame.seq <= prev.last_seq => {
                return Err(FrameError::Replay(format!(
                    "sender '{}' seq {} <= last applied seq {} (epoch {})",
                    frame.sender_id, frame.seq, prev.last_seq, prev.epoch
                )));
            }
            Some(prev) if frame.seq > prev.last_seq.saturating_add(1) => {
                ApplyPlan::FullResetThenApply
            }
            Some(_) => ApplyPlan::ApplyOnly,
        };

        self.watermarks.insert(
            frame.sender_id.clone(),
            PeerWatermark {
                epoch: frame.epoch,
                last_seq: frame.seq,
            },
        );
        Ok(plan)
    }

    fn watermark(&self, sender_id: &str) -> Option<PeerWatermark> {
        self.watermarks.get(sender_id).copied()
    }

    fn set_watermark(&mut self, sender_id: String, epoch: u64, seq: u64) {
        self.watermarks.insert(
            sender_id,
            PeerWatermark {
                epoch,
                last_seq: seq,
            },
        );
    }
}

struct PeerOutbox {
    addr: SocketAddr,
    healthy: bool,
    stream: Option<TcpStream>,
    acked_seq: u64,
}

impl PeerOutbox {
    fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            healthy: true,
            stream: None,
            acked_seq: 0,
        }
    }
}

type InvalidateTablesHook = Arc<dyn Fn(&[String]) + Send + Sync>;
type InvalidateAllHook = Arc<dyn Fn() + Send + Sync>;

/// Bidirectional HMAC-SHA256 authenticated invalidation stream endpoint.
///
/// Acts as both publisher (streaming local writes to configured peers over
/// persistent authenticated TCP connections) and listener (authenticating and
/// applying remote invalidations + serving reconnect catch-up requests).
pub struct InvalidationStream {
    node_id: String,
    epoch: u64,
    secret: RwLock<Option<Vec<u8>>>,
    max_skew_secs: u64,
    history_len: usize,
    timeout: Duration,
    next_seq: AtomicU64,
    history: Mutex<VecDeque<SequencedInvalidation>>,
    peers: DashMap<SocketAddr, Arc<tokio::sync::Mutex<PeerOutbox>>>,
    replay: Mutex<ReplayTracker>,
    on_invalidate_tables: RwLock<Option<InvalidateTablesHook>>,
    on_invalidate_all: RwLock<Option<InvalidateAllHook>>,
    // Telemetry
    events_published: AtomicU64,
    events_applied: AtomicU64,
    full_resets_triggered: AtomicU64,
    catchups_completed: AtomicU64,
    rejected_unauthenticated: AtomicU64,
    rejected_auth: AtomicU64,
    rejected_stale_timestamp: AtomicU64,
    rejected_replay: AtomicU64,
    rejected_malformed: AtomicU64,
    delivery_failures: AtomicU64,
}

impl InvalidationStream {
    /// Construct a new invalidation stream endpoint.
    pub fn new(config: InvalidationStreamConfig) -> Self {
        let secret = config
            .secret
            .filter(|s| !s.is_empty())
            .map(|s| s.into_bytes());
        let peers = DashMap::new();
        for addr in config.peers {
            peers.insert(
                addr,
                Arc::new(tokio::sync::Mutex::new(PeerOutbox::new(addr))),
            );
        }
        Self {
            node_id: config.node_id,
            epoch: generate_epoch(),
            secret: RwLock::new(secret),
            max_skew_secs: config.max_skew_secs,
            history_len: config.history_len.max(1),
            timeout: config.timeout.max(Duration::from_millis(50)),
            next_seq: AtomicU64::new(0),
            history: Mutex::new(VecDeque::new()),
            peers,
            replay: Mutex::new(ReplayTracker::new(config.replay_nonce_cap)),
            on_invalidate_tables: RwLock::new(None),
            on_invalidate_all: RwLock::new(None),
            events_published: AtomicU64::new(0),
            events_applied: AtomicU64::new(0),
            full_resets_triggered: AtomicU64::new(0),
            catchups_completed: AtomicU64::new(0),
            rejected_unauthenticated: AtomicU64::new(0),
            rejected_auth: AtomicU64::new(0),
            rejected_stale_timestamp: AtomicU64::new(0),
            rejected_replay: AtomicU64::new(0),
            rejected_malformed: AtomicU64::new(0),
            delivery_failures: AtomicU64::new(0),
        }
    }

    /// Node identifier carried in outgoing signed frames.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Random startup epoch for this instance.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Highest published local invalidation sequence number.
    pub fn current_seq(&self) -> u64 {
        self.next_seq.load(Ordering::Acquire)
    }

    /// Whether a non-empty HMAC-SHA256 shared secret is configured.
    pub fn has_secret(&self) -> bool {
        self.secret.read().as_ref().is_some_and(|s| !s.is_empty())
    }

    /// Configure or rotate the shared HMAC-SHA256 secret.
    pub fn set_secret(&self, secret: Option<String>) {
        *self.secret.write() = secret.filter(|s| !s.is_empty()).map(String::into_bytes);
    }

    /// Register the callback fired when an authenticated remote frame
    /// invalidates specific tables.
    pub fn set_on_invalidate_tables(&self, hook: InvalidateTablesHook) {
        *self.on_invalidate_tables.write() = Some(hook);
    }

    /// Register the callback fired when an authenticated remote frame,
    /// sequence gap, epoch change, or reconnect overflow requires a full cache
    /// generation bump (`invalidate_all`).
    pub fn set_on_invalidate_all(&self, hook: InvalidateAllHook) {
        *self.on_invalidate_all.write() = Some(hook);
    }

    /// Add a peer address to the outbound fan-out set.
    pub fn add_peer(&self, addr: SocketAddr) {
        self.peers
            .entry(addr)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(PeerOutbox::new(addr))));
    }

    /// Remove a peer address from the outbound fan-out set.
    pub fn remove_peer(&self, addr: &SocketAddr) {
        self.peers.remove(addr);
    }

    /// Mark a peer unhealthy (skips outbound sends and reports failure until
    /// re-enabled).
    pub async fn mark_unhealthy(&self, addr: &SocketAddr) {
        if let Some(entry) = self.peers.get(addr) {
            let mut peer = entry.value().lock().await;
            peer.healthy = false;
            peer.stream = None;
        }
    }

    /// Mark a peer healthy again.
    pub async fn mark_healthy(&self, addr: &SocketAddr) {
        if let Some(entry) = self.peers.get(addr) {
            let mut peer = entry.value().lock().await;
            peer.healthy = true;
        }
    }

    /// List configured peer addresses.
    pub fn peer_addrs(&self) -> Vec<SocketAddr> {
        self.peers.iter().map(|e| *e.key()).collect()
    }

    /// Number of configured peers.
    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Snapshot stream statistics and rejection counters.
    pub fn stats(&self) -> InvalidationStreamStats {
        InvalidationStreamStats {
            events_published: self.events_published.load(Ordering::Relaxed),
            events_applied: self.events_applied.load(Ordering::Relaxed),
            full_resets_triggered: self.full_resets_triggered.load(Ordering::Relaxed),
            catchups_completed: self.catchups_completed.load(Ordering::Relaxed),
            rejected_unauthenticated: self.rejected_unauthenticated.load(Ordering::Relaxed),
            rejected_auth: self.rejected_auth.load(Ordering::Relaxed),
            rejected_stale_timestamp: self.rejected_stale_timestamp.load(Ordering::Relaxed),
            rejected_replay: self.rejected_replay.load(Ordering::Relaxed),
            rejected_malformed: self.rejected_malformed.load(Ordering::Relaxed),
            delivery_failures: self.delivery_failures.load(Ordering::Relaxed),
            current_seq: self.current_seq(),
            epoch: self.epoch,
        }
    }

    /// Atomically assign the next sequence number and append an invalidation
    /// event into the bounded history buffer.
    pub fn record_event(&self, scope: InvalidationScope) -> SequencedInvalidation {
        let mut hist = self.history.lock();
        let seq = self.next_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let ev = SequencedInvalidation {
            seq,
            epoch: self.epoch,
            scope,
        };
        hist.push_back(ev.clone());
        while hist.len() > self.history_len {
            hist.pop_front();
        }
        self.events_published.fetch_add(1, Ordering::Relaxed);
        ev
    }

    /// Record a table invalidation event and stream it to all peers, awaiting
    /// authenticated acknowledgements.
    pub async fn broadcast_tables(&self, tables: &[String]) -> PeerOpReport {
        if tables.is_empty() {
            return PeerOpReport::default();
        }
        let ev = self.record_event(InvalidationScope::Tables(tables.to_vec()));
        self.sync_peers_to(ev.seq).await
    }

    /// Record a full cache invalidation (`invalidate_all`) event and stream it
    /// to all peers, awaiting authenticated acknowledgements.
    pub async fn broadcast_all(&self) -> PeerOpReport {
        let ev = self.record_event(InvalidationScope::All);
        self.sync_peers_to(ev.seq).await
    }

    /// Flush every peer's outbound stream in strict `seq` order up to at least
    /// `target_seq`, returning per-peer acknowledgement status.
    pub async fn sync_peers_to(&self, target_seq: u64) -> PeerOpReport {
        let mut report = PeerOpReport::default();
        let peer_handles: Vec<(SocketAddr, Arc<tokio::sync::Mutex<PeerOutbox>>)> = self
            .peers
            .iter()
            .map(|e| (*e.key(), Arc::clone(e.value())))
            .collect();
        if peer_handles.is_empty() {
            return report;
        }

        let Some(secret) = self.secret.read().clone() else {
            for (addr, _) in peer_handles {
                report.failed.push((
                    addr,
                    "invalidation stream secret is not configured".to_string(),
                ));
            }
            self.delivery_failures
                .fetch_add(report.failed.len() as u64, Ordering::Relaxed);
            return report;
        };

        let mut joins = tokio::task::JoinSet::new();
        for (addr, handle) in peer_handles {
            let events_snapshot = self
                .collect_pending_events_for_peer(&handle, target_seq)
                .await;
            let ctx = FlushContext {
                target_seq,
                secret: secret.clone(),
                node_id: self.node_id.clone(),
                epoch: self.epoch,
                timeout: self.timeout,
                max_skew_secs: self.max_skew_secs,
            };
            joins.spawn(async move {
                let res = flush_peer_outbox(handle, events_snapshot, &ctx).await;
                (addr, res)
            });
        }

        while let Some(joined) = joins.join_next().await {
            match joined {
                Ok((addr, Ok(()))) => report.acknowledged.push(addr),
                Ok((addr, Err(reason))) => report.failed.push((addr, reason)),
                Err(e) => tracing::error!(error = %e, "invalidation stream task panicked"),
            }
        }

        if !report.failed.is_empty() {
            self.delivery_failures
                .fetch_add(report.failed.len() as u64, Ordering::Relaxed);
            tracing::warn!(
                failed = ?report.failed,
                "authenticated invalidation delivery incomplete"
            );
        }
        report
    }

    async fn collect_pending_events_for_peer(
        &self,
        handle: &Arc<tokio::sync::Mutex<PeerOutbox>>,
        target_seq: u64,
    ) -> PendingBatch {
        let acked_seq = handle.lock().await.acked_seq;
        if acked_seq >= target_seq {
            return PendingBatch::UpToDate;
        }
        let hist = self.history.lock();
        let Some(oldest) = hist.front() else {
            return PendingBatch::FullResetTo(target_seq);
        };
        let next_needed = acked_seq.saturating_add(1);
        if next_needed < oldest.seq {
            let newest_seq = hist.back().map_or(target_seq, |e| e.seq);
            return PendingBatch::FullResetTo(newest_seq);
        }
        let events: Vec<SequencedInvalidation> = hist
            .iter()
            .filter(|e| e.seq >= next_needed)
            .cloned()
            .collect();
        if events.is_empty() {
            PendingBatch::UpToDate
        } else {
            PendingBatch::Events(events)
        }
    }

    /// Reconnect catch-up: open an authenticated `Subscribe` request to `peer`,
    /// replay every missed invalidation strictly after this receiver's watermark
    /// for `peer`, or trigger a full cache generation bump (`invalidate_all`)
    /// when a gap or epoch change occurred.
    pub async fn catch_up_from(
        &self,
        peer_addr: SocketAddr,
        peer_node_id: Option<&str>,
    ) -> Result<CatchupOutcome, FrameError> {
        let secret = self
            .secret
            .read()
            .clone()
            .ok_or(FrameError::MissingSecret)?;

        let (last_epoch, since_seq) = peer_node_id
            .and_then(|id| self.replay.lock().watermark(id))
            .map_or((0, 0), |wm| (wm.epoch, wm.last_seq));

        let mut stream = tokio::time::timeout(self.timeout, TcpStream::connect(peer_addr))
            .await
            .map_err(|_| FrameError::Io("catch-up connect timeout".to_string()))?
            .map_err(|e| FrameError::Io(format!("catch-up connect failed: {e}")))?;
        let _ = stream.set_nodelay(true);

        let req = SignedFrame::new(
            FrameKind::Subscribe,
            since_seq,
            last_epoch,
            self.node_id.clone(),
            &FramePayload::Subscribe {
                last_epoch,
                since_seq,
            },
        )?;
        tokio::time::timeout(self.timeout, req.write_signed(&mut stream, &secret))
            .await
            .map_err(|_| FrameError::Io("catch-up write timeout".to_string()))??;

        let resp = tokio::time::timeout(
            self.timeout,
            SignedFrame::read_and_verify(&mut stream, &secret, unix_now_secs(), self.max_skew_secs),
        )
        .await
        .map_err(|_| FrameError::Io("catch-up read timeout".to_string()))??;

        if resp.kind != FrameKind::CatchupBatch {
            return Err(FrameError::Malformed(format!(
                "expected CatchupBatch response, got {:?}",
                resp.kind
            )));
        }

        // Enforce nonce replay protection on the response too.
        self.replay.lock().record_nonce(
            &resp.sender_id,
            resp.nonce,
            resp.timestamp_secs,
            unix_now_secs(),
            self.max_skew_secs,
        )?;

        let FramePayload::CatchupBatch {
            sender_epoch,
            current_seq,
            decision,
        } = resp.decode_payload()?
        else {
            return Err(FrameError::Malformed(
                "CatchupBatch payload variant mismatch".to_string(),
            ));
        };

        let outcome = match decision {
            CatchupDecision::Events(events) => {
                let count = events.len();
                for ev in events {
                    self.apply_scope(&ev.scope);
                }
                self.replay
                    .lock()
                    .set_watermark(resp.sender_id, sender_epoch, current_seq);
                self.catchups_completed.fetch_add(1, Ordering::Relaxed);
                CatchupOutcome {
                    events_replayed: count,
                    full_reset: false,
                    synced_seq: current_seq,
                    sender_epoch,
                }
            }
            CatchupDecision::FullReset => {
                self.trigger_full_reset();
                self.replay
                    .lock()
                    .set_watermark(resp.sender_id, sender_epoch, current_seq);
                self.catchups_completed.fetch_add(1, Ordering::Relaxed);
                CatchupOutcome {
                    events_replayed: 0,
                    full_reset: true,
                    synced_seq: current_seq,
                    sender_epoch,
                }
            }
        };

        Ok(outcome)
    }

    /// Bind and serve the authenticated invalidation stream listener on `addr`.
    ///
    /// Fails closed immediately if no shared secret is configured.
    pub async fn serve(self: Arc<Self>, addr: SocketAddr) -> std::io::Result<()> {
        if !self.has_secret() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "invalidation stream refuses to start without an HMAC-SHA256 secret",
            ));
        }
        let listener = TcpListener::bind(addr).await?;
        self.serve_on(listener).await;
        Ok(())
    }

    /// Serve authenticated invalidation frames on an already-bound listener.
    ///
    /// If no secret is configured, every accepted connection is immediately
    /// refused fail-closed and counted in `rejected_unauthenticated`.
    pub async fn serve_on(self: Arc<Self>, listener: TcpListener) {
        if !self.has_secret() {
            tracing::error!(
                "authenticated invalidation stream has no secret configured; \
                 all inbound connections will be rejected fail-closed"
            );
        }
        while let Ok((stream, peer_addr)) = listener.accept().await {
            let _ = stream.set_nodelay(true);
            let this = Arc::clone(&self);
            tokio::spawn(async move {
                this.handle_inbound_conn(stream, peer_addr).await;
            });
        }
    }

    async fn handle_inbound_conn(&self, mut stream: TcpStream, peer_addr: SocketAddr) {
        loop {
            let Some(secret) = self.secret.read().clone() else {
                self.rejected_unauthenticated
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    peer = %peer_addr,
                    "rejecting invalidation connection fail-closed: secret not configured"
                );
                return;
            };

            let now_secs = unix_now_secs();
            let frame = match SignedFrame::read_and_verify(
                &mut stream,
                &secret,
                now_secs,
                self.max_skew_secs,
            )
            .await
            {
                Ok(f) => f,
                Err(FrameError::Eof) => return,
                Err(FrameError::Io(_)) => return,
                Err(FrameError::MissingSecret) => {
                    self.rejected_unauthenticated
                        .fetch_add(1, Ordering::Relaxed);
                    return;
                }
                Err(FrameError::InvalidAuth) => {
                    self.rejected_auth.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        peer = %peer_addr,
                        "rejected invalidation frame with invalid HMAC-SHA256"
                    );
                    return;
                }
                Err(FrameError::StaleTimestamp { .. }) => {
                    self.rejected_stale_timestamp
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        peer = %peer_addr,
                        "rejected invalidation frame outside timestamp skew window"
                    );
                    return;
                }
                Err(FrameError::Replay(_)) => {
                    self.rejected_replay.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                Err(FrameError::Malformed(reason)) => {
                    self.rejected_malformed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        peer = %peer_addr,
                        reason,
                        "rejected malformed invalidation frame"
                    );
                    return;
                }
            };

            let reply = match self.process_verified_frame(frame, now_secs) {
                Ok(reply) => reply,
                Err(FrameError::Replay(reason)) => {
                    self.rejected_replay.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        peer = %peer_addr,
                        reason,
                        "rejected replayed invalidation frame fail-closed"
                    );
                    return;
                }
                Err(FrameError::Malformed(reason)) => {
                    self.rejected_malformed.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        peer = %peer_addr,
                        reason,
                        "rejected invalid invalidation payload"
                    );
                    return;
                }
                Err(_) => return,
            };

            if reply.write_signed(&mut stream, &secret).await.is_err() {
                return;
            }
        }
    }

    fn process_verified_frame(
        &self,
        frame: SignedFrame,
        now_secs: u64,
    ) -> Result<SignedFrame, FrameError> {
        match frame.kind {
            FrameKind::InvalidateTables => {
                let FramePayload::Tables(tables) = frame.decode_payload()? else {
                    return Err(FrameError::Malformed(
                        "InvalidateTables payload mismatch".to_string(),
                    ));
                };
                let plan = self.replay.lock().check_and_advance_invalidation(
                    &frame,
                    now_secs,
                    self.max_skew_secs,
                )?;
                let full_reset = matches!(plan, ApplyPlan::FullResetThenApply);
                if full_reset {
                    self.trigger_full_reset();
                }
                self.apply_scope(&InvalidationScope::Tables(tables));
                SignedFrame::new(
                    FrameKind::Ack,
                    frame.seq,
                    frame.epoch,
                    self.node_id.clone(),
                    &FramePayload::Ack {
                        acked_seq: frame.seq,
                        acked_epoch: frame.epoch,
                        full_reset_triggered: full_reset,
                    },
                )
            }
            FrameKind::InvalidateAll => {
                let FramePayload::All = frame.decode_payload()? else {
                    return Err(FrameError::Malformed(
                        "InvalidateAll payload mismatch".to_string(),
                    ));
                };
                let plan = self.replay.lock().check_and_advance_invalidation(
                    &frame,
                    now_secs,
                    self.max_skew_secs,
                )?;
                let _ = plan;
                self.trigger_full_reset();
                self.events_applied.fetch_add(1, Ordering::Relaxed);
                SignedFrame::new(
                    FrameKind::Ack,
                    frame.seq,
                    frame.epoch,
                    self.node_id.clone(),
                    &FramePayload::Ack {
                        acked_seq: frame.seq,
                        acked_epoch: frame.epoch,
                        full_reset_triggered: true,
                    },
                )
            }
            FrameKind::Subscribe => {
                let FramePayload::Subscribe {
                    last_epoch,
                    since_seq,
                } = frame.decode_payload()?
                else {
                    return Err(FrameError::Malformed(
                        "Subscribe payload mismatch".to_string(),
                    ));
                };
                self.replay.lock().record_nonce(
                    &frame.sender_id,
                    frame.nonce,
                    frame.timestamp_secs,
                    now_secs,
                    self.max_skew_secs,
                )?;
                let (current_seq, decision) = self.build_catchup(last_epoch, since_seq);
                SignedFrame::new(
                    FrameKind::CatchupBatch,
                    current_seq,
                    self.epoch,
                    self.node_id.clone(),
                    &FramePayload::CatchupBatch {
                        sender_epoch: self.epoch,
                        current_seq,
                        decision,
                    },
                )
            }
            FrameKind::Ack | FrameKind::CatchupBatch | FrameKind::Reject => Err(
                FrameError::Malformed(format!("unexpected inbound frame kind {:?}", frame.kind)),
            ),
        }
    }

    fn build_catchup(&self, last_epoch: u64, since_seq: u64) -> (u64, CatchupDecision) {
        let hist = self.history.lock();
        let current_seq = self.next_seq.load(Ordering::Acquire);
        if current_seq == 0 {
            return (0, CatchupDecision::Events(Vec::new()));
        }
        if last_epoch == 0 && since_seq == 0 {
            if let Some(oldest) = hist.front() {
                if oldest.seq == 1 {
                    return (
                        current_seq,
                        CatchupDecision::Events(hist.iter().cloned().collect()),
                    );
                }
            }
            return (current_seq, CatchupDecision::FullReset);
        }
        if last_epoch != self.epoch {
            return (current_seq, CatchupDecision::FullReset);
        }
        if since_seq == current_seq {
            return (current_seq, CatchupDecision::Events(Vec::new()));
        }
        if since_seq > current_seq {
            return (current_seq, CatchupDecision::FullReset);
        }
        let next_needed = since_seq.saturating_add(1);
        match hist.front() {
            Some(oldest) if oldest.seq <= next_needed => {
                let events = hist
                    .iter()
                    .filter(|e| e.seq >= next_needed)
                    .cloned()
                    .collect();
                (current_seq, CatchupDecision::Events(events))
            }
            _ => (current_seq, CatchupDecision::FullReset),
        }
    }

    fn apply_scope(&self, scope: &InvalidationScope) {
        match scope {
            InvalidationScope::Tables(tables) => {
                if let Some(hook) = self.on_invalidate_tables.read().as_ref() {
                    hook(tables);
                }
                self.events_applied.fetch_add(1, Ordering::Relaxed);
            }
            InvalidationScope::All => {
                self.trigger_full_reset();
                self.events_applied.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn trigger_full_reset(&self) {
        if let Some(hook) = self.on_invalidate_all.read().as_ref() {
            hook();
        }
        self.full_resets_triggered.fetch_add(1, Ordering::Relaxed);
    }
}

/// Summary returned by [`InvalidationStream::catch_up_from`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatchupOutcome {
    pub events_replayed: usize,
    pub full_reset: bool,
    pub synced_seq: u64,
    pub sender_epoch: u64,
}

enum PendingBatch {
    UpToDate,
    Events(Vec<SequencedInvalidation>),
    FullResetTo(u64),
}

struct FlushContext {
    target_seq: u64,
    secret: Vec<u8>,
    node_id: String,
    epoch: u64,
    timeout: Duration,
    max_skew_secs: u64,
}

async fn flush_peer_outbox(
    handle: Arc<tokio::sync::Mutex<PeerOutbox>>,
    batch: PendingBatch,
    ctx: &FlushContext,
) -> Result<(), String> {
    let mut peer = handle.lock().await;
    if !peer.healthy {
        return Err("peer marked unhealthy; invalidation not attempted".to_string());
    }
    if peer.acked_seq >= ctx.target_seq {
        return Ok(());
    }

    let frames: Vec<(u64, SignedFrame)> = match batch {
        PendingBatch::UpToDate => return Ok(()),
        PendingBatch::FullResetTo(seq) => {
            let f = SignedFrame::new(
                FrameKind::InvalidateAll,
                seq,
                ctx.epoch,
                ctx.node_id.clone(),
                &FramePayload::All,
            )
            .map_err(|e| e.to_string())?;
            vec![(seq, f)]
        }
        PendingBatch::Events(events) => {
            let mut out = Vec::with_capacity(events.len());
            for ev in events {
                if ev.seq <= peer.acked_seq {
                    continue;
                }
                let f = match ev.scope {
                    InvalidationScope::Tables(tables) => SignedFrame::new(
                        FrameKind::InvalidateTables,
                        ev.seq,
                        ev.epoch,
                        ctx.node_id.clone(),
                        &FramePayload::Tables(tables),
                    ),
                    InvalidationScope::All => SignedFrame::new(
                        FrameKind::InvalidateAll,
                        ev.seq,
                        ev.epoch,
                        ctx.node_id.clone(),
                        &FramePayload::All,
                    ),
                }
                .map_err(|e| e.to_string())?;
                out.push((ev.seq, f));
            }
            out
        }
    };

    for (seq, frame) in frames {
        // Retry once on a stale cached persistent TCP socket.
        let mut last_err = None;
        for attempt in 0..2 {
            if peer.stream.is_none() {
                match tokio::time::timeout(ctx.timeout, TcpStream::connect(peer.addr)).await {
                    Ok(Ok(s)) => {
                        let _ = s.set_nodelay(true);
                        peer.stream = Some(s);
                    }
                    Ok(Err(e)) => {
                        last_err = Some(format!("connect failed: {e}"));
                        break;
                    }
                    Err(_) => {
                        last_err = Some("connect timeout".to_string());
                        break;
                    }
                }
            }
            let stream = peer.stream.as_mut().expect("stream connected above");
            match send_and_read_ack(stream, &frame, &ctx.secret, ctx.timeout, ctx.max_skew_secs)
                .await
            {
                Ok(acked_seq) if acked_seq == seq => {
                    peer.acked_seq = peer.acked_seq.max(seq);
                    last_err = None;
                    break;
                }
                Ok(other) => {
                    peer.stream = None;
                    last_err = Some(format!(
                        "ack sequence mismatch: expected {seq}, got {other}"
                    ));
                    break;
                }
                Err(e) => {
                    peer.stream = None;
                    last_err = Some(e);
                    if attempt == 1 {
                        break;
                    }
                }
            }
        }
        if let Some(err) = last_err {
            return Err(err);
        }
    }
    Ok(())
}

async fn send_and_read_ack(
    stream: &mut TcpStream,
    frame: &SignedFrame,
    secret: &[u8],
    timeout: Duration,
    max_skew_secs: u64,
) -> Result<u64, String> {
    tokio::time::timeout(timeout, frame.write_signed(stream, secret))
        .await
        .map_err(|_| "write timeout".to_string())?
        .map_err(|e| e.to_string())?;

    let ack = tokio::time::timeout(
        timeout,
        SignedFrame::read_and_verify(stream, secret, unix_now_secs(), max_skew_secs),
    )
    .await
    .map_err(|_| "ack timeout".to_string())?
    .map_err(|e| e.to_string())?;

    if ack.kind != FrameKind::Ack {
        return Err(format!("expected Ack frame, got {:?}", ack.kind));
    }
    match ack.decode_payload().map_err(|e| e.to_string())? {
        FramePayload::Ack { acked_seq, .. } => Ok(acked_seq),
        other => Err(format!("unexpected Ack payload: {other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn signed_frame_roundtrip_and_tamper_detection() {
        let secret = b"super-secret-key-32bytes-minimum";
        let frame = SignedFrame::new(
            FrameKind::InvalidateTables,
            1,
            42,
            "node-a",
            &FramePayload::Tables(vec!["accounts".into()]),
        )
        .unwrap();
        let wire = frame.encode_signed(secret).unwrap();

        let mut cursor = &wire[..];
        let decoded = SignedFrame::read_and_verify(&mut cursor, secret, frame.timestamp_secs, 60)
            .await
            .unwrap();
        assert_eq!(decoded, frame);

        // Wrong secret fails closed.
        let mut cursor = &wire[..];
        assert_eq!(
            SignedFrame::read_and_verify(&mut cursor, b"wrong-secret", frame.timestamp_secs, 60)
                .await
                .unwrap_err(),
            FrameError::InvalidAuth
        );

        // Single-bit flip in payload fails closed.
        let mut tampered = wire.clone();
        let mid = tampered.len() / 2;
        tampered[mid] ^= 0x01;
        let mut cursor = &tampered[..];
        assert_eq!(
            SignedFrame::read_and_verify(&mut cursor, secret, frame.timestamp_secs, 60)
                .await
                .unwrap_err(),
            FrameError::InvalidAuth
        );

        // Expired timestamp outside skew window fails closed.
        let mut cursor = &wire[..];
        assert!(matches!(
            SignedFrame::read_and_verify(&mut cursor, secret, frame.timestamp_secs + 120, 60)
                .await
                .unwrap_err(),
            FrameError::StaleTimestamp { .. }
        ));
    }

    #[tokio::test]
    async fn server_refuses_to_start_without_secret() {
        let stream = Arc::new(InvalidationStream::new(InvalidationStreamConfig::default()));
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let err = stream.serve(addr).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    }
}
