//! Durable, segmented on-disk store for committed transactions (TR-07).
//!
//! Every transaction the journal commits is appended, in commit order, to the
//! current segment file `journal-<first-commit-seq>.log` under
//! `[journal] dir`. A segment is closed once it reaches `segment_bytes`; the
//! oldest whole segments are deleted once the directory exceeds
//! `retain_bytes`. At startup the segments are read back, each up to a torn or
//! corrupt record (the newest segment is truncated there), and the newest
//! transactions are reloaded in commit order into the journal's committed
//! store, with commit numbering continuing after the highest recovered
//! sequence.
//!
//! Records are written by one dedicated writer thread fed through a bounded
//! queue, so the data path never blocks on disk: when the queue is full the
//! record is dropped, counted (`coverage.dropped_transactions`) and logged
//! instead of stalling a client. The fsync policy (`commit` / `interval` /
//! `none`) decides when appended records reach stable storage. A record that
//! was dropped or could not be written leaves a hole in the commit numbers,
//! which shows at the next startup.
//!
//! Record layout: `MAGIC(4) | len(4, BE) | crc32(4, BE) | postcard(payload)`,
//! MAGIC = `HJ03` (carries `source.database` and `source.session_settings`).
//! `HJ02` (previous layout without `source.session_settings`) is still read
//! seamlessly on startup recovery for backward compatibility. `HJ01` (bincode 1
//! payloads) was only ever written by pre-release builds of 1.9.0; a segment
//! that starts with it is refused at startup with an explicit error instead of
//! being truncated as corrupt.
//!
//! Visible gap records are persisted durably in `gaps.log` using magic `HG01`
//! (`MAGIC(4) | len(4, BE) | crc32(4, BE) | postcard(JournalGap)`) whenever
//! recovery truncates a torn/corrupt record or the writer drops/loses a record.
//! An exclusive per-run `owner.lock` (`flock`) guards `[journal] dir` and is
//! released cleanly on shutdown or `SIGUSR2` handoff via [`JournalSink::release`].
//! Boundary: the journal is written **after** the backend reported the commit
//! (the proxy is not a participant in the backend's commit), so a crash
//! between the two loses that record; the store is a faithful log of what
//! this proxy observed, not a WAL that the backend waits on (D-02).

use crate::config::{JournalFsync, JournalToml};
use crate::transaction_journal::{
    GapKind, JournalEntry, JournalGap, JournalSink, Savepoint, SourceIdentity,
    TransactionJournalEntry,
};
use crate::NodeId;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Current record magic (includes `source.database` + `source.session_settings`).
const MAGIC: [u8; 4] = *b"HJ03";
/// Previous record magic (no `source.session_settings`); decoded transparently.
const V2_MAGIC: [u8; 4] = *b"HJ02";
/// Record magic of the pre-release bincode format (never shipped in a release).
const LEGACY_MAGIC: [u8; 4] = *b"HJ01";
/// Record magic for persistent visible gap records in `gaps.log`.
const GAP_MAGIC: [u8; 4] = *b"HG01";
const HEADER: usize = 12;
const SEGMENT_PREFIX: &str = "journal-";
const SEGMENT_SUFFIX: &str = ".log";
const OWNER_LOCK_FILE: &str = "owner.lock";
const GAP_LOG_FILE: &str = "gaps.log";
/// Dropped records are logged at most this often.
const DROP_LOG_INTERVAL: Duration = Duration::from_secs(10);

/// Exact `HJ02` wire layout of [`SourceIdentity`] (without `session_settings`).
#[derive(Deserialize)]
struct V2SourceIdentity {
    client_addr: String,
    user: String,
    database: String,
    backend: String,
    tenant: Option<String>,
}

/// Exact `HJ02` wire layout of [`TransactionJournalEntry`].
#[derive(Deserialize)]
struct V2TransactionJournalEntry {
    tx_id: Uuid,
    session_id: Uuid,
    node_id: NodeId,
    started_at: DateTime<Utc>,
    start_lsn: u64,
    entries: Vec<JournalEntry>,
    current_sequence: u64,
    active: bool,
    has_mutations: bool,
    savepoints: Vec<Savepoint>,
    source: V2SourceIdentity,
    commit_seq: Option<u64>,
    committed_at: Option<DateTime<Utc>>,
    commit_tag: Option<Cow<'static, str>>,
    incomplete_reason: Option<String>,
}

impl From<V2TransactionJournalEntry> for TransactionJournalEntry {
    fn from(v2: V2TransactionJournalEntry) -> Self {
        let mut tx =
            TransactionJournalEntry::new(v2.tx_id, v2.session_id, v2.node_id, v2.start_lsn)
                .with_source(SourceIdentity {
                    client_addr: v2.source.client_addr,
                    user: v2.source.user,
                    database: v2.source.database,
                    backend: v2.source.backend,
                    tenant: v2.source.tenant,
                    session_settings: Default::default(),
                });
        tx.started_at = v2.started_at;
        tx.entries = v2.entries;
        tx.current_sequence = v2.current_sequence;
        tx.active = v2.active;
        tx.has_mutations = v2.has_mutations;
        tx.savepoints = v2.savepoints;
        tx.commit_seq = v2.commit_seq;
        tx.committed_at = v2.committed_at;
        tx.commit_tag = v2.commit_tag;
        tx.incomplete_reason = v2.incomplete_reason;
        tx
    }
}

/// Persisted metadata written into `owner.lock` while holding the exclusive OS lock.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct OwnerRecord {
    pid: u32,
    run_id: String,
    started_at: String,
    state: String,
}

/// Exclusive per-run owner lock on `[journal] dir`.
///
/// Uses `flock(LOCK_EX | LOCK_NB)` on Unix so a crashed process's lock is
/// released automatically by the kernel while live duplicate writers fail
/// closed with `WouldBlock`. Clean shutdown or `SIGUSR2` handoff calls
/// [`OwnerLock::release`] to stamp `"state": "released"` before unlocking.
struct OwnerLock {
    file: File,
    path: PathBuf,
    record: OwnerRecord,
}

impl OwnerLock {
    fn acquire(dir: &Path) -> io::Result<Self> {
        Self::acquire_named(dir, OWNER_LOCK_FILE)
    }

    fn acquire_named(dir: &Path, lock_file: &str) -> io::Result<Self> {
        let path = dir.join(lock_file);
        let mut opts = OpenOptions::new();
        opts.create(true).read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
            match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
                Ok(()) => {}
                Err(rustix::io::Errno::WOULDBLOCK) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        format!(
                            "journal directory {} is exclusively locked by another active owner ({})",
                            dir.display(),
                            path.display()
                        ),
                    ));
                }
                Err(e) => {
                    return Err(io::Error::other(format!(
                        "cannot acquire exclusive lock on {}: {}",
                        path.display(),
                        e
                    )));
                }
            }
        }
        // Inspect prior owner record once we hold the exclusive lock.
        let mut prev = String::new();
        file.seek(SeekFrom::Start(0))?;
        let _ = file.read_to_string(&mut prev);
        if let Ok(prior) = serde_json::from_str::<OwnerRecord>(&prev) {
            if prior.state == "active" {
                tracing::warn!(
                    path = %path.display(),
                    prior_pid = prior.pid,
                    prior_run_id = %prior.run_id,
                    "previous journal owner did not release lock cleanly; running crash recovery"
                );
            }
        }
        let record = OwnerRecord {
            pid: std::process::id(),
            run_id: Uuid::new_v4().to_string(),
            started_at: Utc::now().to_rfc3339(),
            state: "active".to_string(),
        };
        Self::write_record(&mut file, &record)?;
        Ok(Self { file, path, record })
    }

    fn write_record(file: &mut File, record: &OwnerRecord) -> io::Result<()> {
        let bytes = serde_json::to_vec(record)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        file.set_len(0)?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&bytes)?;
        file.sync_data()
    }

    fn release(mut self) {
        self.record.state = "released".to_string();
        if let Err(e) = Self::write_record(&mut self.file, &self.record) {
            tracing::warn!(path = %self.path.display(), error = %e, "failed to mark journal owner lock released");
        }
        // Dropping `self.file` releases the OS flock immediately.
    }
}

fn gap_log_path(dir: &Path) -> PathBuf {
    dir.join(GAP_LOG_FILE)
}

fn append_gap(dir: &Path, gap: &JournalGap, sync: bool) -> io::Result<()> {
    let payload = postcard::to_stdvec(gap)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let path = gap_log_path(dir);
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(&path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    let mut buf = Vec::with_capacity(HEADER + payload.len());
    buf.extend_from_slice(&GAP_MAGIC);
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(&crc32(&payload).to_be_bytes());
    buf.extend_from_slice(&payload);
    file.write_all(&buf)?;
    if sync {
        file.sync_all()?;
    }
    Ok(())
}

/// Read all persisted visible gap records from `gaps.log` without acquiring
/// the exclusive writer lock.
pub fn read_gaps(dir: &Path) -> io::Result<Vec<JournalGap>> {
    let path = gap_log_path(dir);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut reader = BufReader::new(file);
    let mut out = Vec::new();
    loop {
        let mut header = [0u8; HEADER];
        match reader.read_exact(&mut header[..1]) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e),
        }
        if reader.read_exact(&mut header[1..]).is_err() {
            break;
        }
        if header[..4] != GAP_MAGIC {
            break;
        }
        let len = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
        let crc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        if len == 0 || len > 16 * 1024 * 1024 {
            break;
        }
        let mut payload = vec![0u8; len];
        if reader.read_exact(&mut payload).is_err() || crc32(&payload) != crc {
            break;
        }
        match postcard::from_bytes::<JournalGap>(&payload) {
            Ok(gap) => out.push(gap),
            Err(_) => break,
        }
    }
    Ok(out)
}

/// CRC-32 (IEEE 802.3), table-driven; no extra dependency.
fn crc32(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, slot) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 != 0 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
            }
            *slot = c;
        }
        t
    });
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

/// Store settings (from `[journal]`).
#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub dir: PathBuf,
    pub segment_bytes: u64,
    pub retain_bytes: u64,
    pub fsync: JournalFsync,
    pub fsync_interval: Duration,
    pub queue: usize,
}

impl StoreConfig {
    /// Settings from a `[journal]` section with a configured `dir`.
    pub fn from_toml(j: &JournalToml) -> Option<Self> {
        let dir = j.dir()?;
        Some(Self {
            dir: PathBuf::from(dir),
            segment_bytes: j.segment_bytes.max(1),
            retain_bytes: j.retain_bytes.max(1),
            fsync: j.fsync_policy(),
            fsync_interval: Duration::from_millis(j.fsync_interval_ms.max(1)),
            queue: j.writer_queue.max(1),
        })
    }
}

/// What startup recovery found.
#[derive(Debug, Default)]
pub struct Recovered {
    /// The newest transactions in commit order, bounded by the caller's caps.
    pub transactions: Vec<TransactionJournalEntry>,
    /// Records read across all segments (including ones not retained).
    pub records_read: u64,
    /// Highest commit sequence seen (`0` = none).
    pub commit_seq_high: u64,
    /// Bytes truncated from a torn/corrupt segment tail.
    pub truncated_bytes: u64,
    /// Segments found.
    pub segments: usize,
    /// Explicit visible gap records recovered from `gaps.log` plus any new
    /// torn/corrupt segment gaps emitted during this open.
    pub gaps: Vec<JournalGap>,
}

enum Msg {
    Record(Arc<TransactionJournalEntry>),
    Flush(mpsc::Sender<()>),
    Release(mpsc::Sender<()>),
}

/// The `JournalSink` half: hands records to the writer thread.
pub struct SegmentSink {
    tx: SyncSender<Msg>,
    dropped: Arc<AtomicU64>,
    /// Records taken from the queue that could not be written.
    lost: Arc<AtomicU64>,
    healthy: Arc<AtomicBool>,
    dir: PathBuf,
}

impl SegmentSink {
    /// Wait until every record accepted so far is written (and fsync'ed under
    /// the `commit`/`interval` policies). Used by tests and shutdown.
    pub fn flush(&self) {
        let (tx, rx) = mpsc::channel();
        if self.tx.send(Msg::Flush(tx)).is_ok() {
            let _ = rx.recv_timeout(Duration::from_secs(30));
        }
    }

    /// Flush accepted records and release the exclusive `owner.lock` so a
    /// successor process (for example during `SIGUSR2` handoff) can take over.
    pub fn release(&self) {
        let (tx, rx) = mpsc::channel();
        if self.tx.send(Msg::Release(tx)).is_ok() {
            let _ = rx.recv_timeout(Duration::from_secs(30));
        }
    }

    /// Records the queue refused (full or writer gone).
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Directory the segments live in.
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl JournalSink for SegmentSink {
    fn append(&self, tx: &Arc<TransactionJournalEntry>) -> bool {
        match self.tx.try_send(Msg::Record(tx.clone())) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    fn durable(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
    }

    fn flush(&self) {
        // The inherent method: queue a flush marker and wait for the writer.
        SegmentSink::flush(self);
    }

    fn release(&self) {
        SegmentSink::release(self);
    }

    fn lost(&self) -> u64 {
        self.lost.load(Ordering::Relaxed)
    }
}

/// Logs the records the full queue refused.
struct DropLog {
    dropped: Arc<AtomicU64>,
    logged: u64,
    logged_at: Option<Instant>,
}

impl DropLog {
    /// Log what was dropped since the last time, if that is long enough ago
    /// or `now` is set, and persist a visible `QueueDropped` gap record.
    fn log(&mut self, now: bool, dir: Option<&Path>, after_commit_seq: u64) {
        let dropped = self.dropped.load(Ordering::Relaxed);
        let due = |at: Instant| at.elapsed() >= DROP_LOG_INTERVAL;
        if dropped == self.logged || !(now || self.logged_at.is_none_or(due)) {
            return;
        }
        let delta = dropped - self.logged;
        tracing::warn!(
            dropped = delta,
            total = dropped,
            "journal writer queue was full: committed transactions are missing from the \
             journal directory. Raise [journal] writer_queue or use faster storage"
        );
        if let Some(dir) = dir {
            let gap = JournalGap {
                kind: GapKind::QueueDropped,
                recorded_at: Utc::now(),
                after_commit_seq,
                segment: None,
                offset: None,
                lost_bytes: None,
                count: delta,
                detail: format!(
                    "{delta} committed transaction(s) dropped because writer queue was full"
                ),
            };
            if let Err(e) = append_gap(dir, &gap, false) {
                tracing::debug!(error = %e, "failed to persist QueueDropped gap record");
            }
        }
        self.logged = dropped;
        self.logged_at = Some(Instant::now());
    }
}

/// The segmented store: exclusive owner lock, recovery at open, then a writer thread.
pub struct SegmentStore {
    cfg: StoreConfig,
    owner_lock: Option<OwnerLock>,
    last_commit_seq: u64,
}

fn segment_path(dir: &Path, first_seq: u64) -> PathBuf {
    dir.join(format!("{SEGMENT_PREFIX}{first_seq:020}{SEGMENT_SUFFIX}"))
}

/// Sorted `(first_seq, path, len)` of the segments in `dir`.
fn list_segments(dir: &Path) -> io::Result<Vec<(u64, PathBuf, u64)>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(stem) = name
            .strip_prefix(SEGMENT_PREFIX)
            .and_then(|s| s.strip_suffix(SEGMENT_SUFFIX))
        else {
            continue;
        };
        let Ok(seq) = stem.parse::<u64>() else {
            continue;
        };
        let len = entry.metadata()?.len();
        out.push((seq, entry.path(), len));
    }
    out.sort_by_key(|(seq, _, _)| *seq);
    Ok(out)
}

/// Read one record at the reader's position. `Ok(None)` at a clean end,
/// `Err` on a torn or corrupt record.
fn read_record(r: &mut BufReader<File>) -> io::Result<Option<TransactionJournalEntry>> {
    let mut header = [0u8; HEADER];
    // The file may only end before the first byte of a record.
    match r.read_exact(&mut header[..1]) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    r.read_exact(&mut header[1..])?;
    if header[..4] == LEGACY_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "segment written by a pre-release build (record format HJ01, bincode); \
             this version reads HJ02/HJ03 only: move the journal directory aside to start fresh",
        ));
    }
    if header[..4] != MAGIC && header[..4] != V2_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad record magic",
        ));
    }
    let len = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
    let crc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
    if len == 0 || len > 256 * 1024 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("implausible record length {len}"),
        ));
    }
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload)
        .map_err(|e| io::Error::new(io::ErrorKind::UnexpectedEof, e))?;
    if crc32(&payload) != crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "record crc mismatch",
        ));
    }
    if header[..4] == V2_MAGIC {
        postcard::from_bytes::<V2TransactionJournalEntry>(&payload)
            .map(|v2| Some(v2.into()))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
    } else {
        postcard::from_bytes::<TransactionJournalEntry>(&payload)
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
    }
}

#[cfg(unix)]
fn ensure_journal_dir(dir: &Path) -> io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    let mut builder = fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(dir)?;
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn ensure_journal_dir(dir: &Path) -> io::Result<()> {
    fs::create_dir_all(dir)
}

/// Open a segment for appending; with `create`, one that does not exist yet.
fn open_segment_append(path: &Path, create: bool) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create_new(create).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Create the segment for the records from `first_seq` on. If another process
/// that writes to the same directory took its name, the next free one is used.
fn create_segment(dir: &Path, first_seq: u64) -> io::Result<(PathBuf, File)> {
    let mut seq = first_seq;
    loop {
        let path = segment_path(dir, seq);
        match open_segment_append(&path, true) {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => seq += 1,
            opened => return opened.map(|file| (path, file)),
        }
    }
}

impl SegmentStore {
    /// Open (creating the directory), acquire the exclusive per-run owner lock,
    /// and recover the newest transactions and gap records, bounded by
    /// `max_txs` / `max_bytes` (the journal's committed caps).
    pub fn open(
        cfg: StoreConfig,
        max_txs: usize,
        max_bytes: usize,
    ) -> io::Result<(Self, Recovered)> {
        Self::open_with_lock_wait(cfg, max_txs, max_bytes, Duration::ZERO)
    }

    /// [`Self::open`], retrying the exclusive owner lock for up to `wait` so
    /// a new binary started during a `SIGUSR2` handoff can take over once the
    /// old owner calls [`TransactionJournal::release_sink`].
    pub fn open_with_lock_wait(
        cfg: StoreConfig,
        max_txs: usize,
        max_bytes: usize,
        wait: Duration,
    ) -> io::Result<(Self, Recovered)> {
        ensure_journal_dir(&cfg.dir)?;
        let deadline = Instant::now() + wait;
        let owner_lock = loop {
            match OwnerLock::acquire(&cfg.dir) {
                Ok(lock) => break lock,
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        && !wait.is_zero()
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => return Err(e),
            }
        };
        let rec = Self::recover_dir(&cfg.dir, max_txs, max_bytes, true)?;
        let last_commit_seq = rec.commit_seq_high;
        Ok((
            Self {
                cfg,
                owner_lock: Some(owner_lock),
                last_commit_seq,
            },
            rec,
        ))
    }

    /// Read-only inspection of segments and gap records without acquiring the
    /// exclusive writer lock or truncating tails.
    #[cfg(test)]
    fn inspect(cfg: StoreConfig, max_txs: usize, max_bytes: usize) -> io::Result<Recovered> {
        Self::recover_dir(&cfg.dir, max_txs, max_bytes, false)
    }

    fn recover_dir(
        dir: &Path,
        max_txs: usize,
        max_bytes: usize,
        repair: bool,
    ) -> io::Result<Recovered> {
        let mut rec = Recovered {
            gaps: read_gaps(dir)?,
            ..Recovered::default()
        };
        let segments = list_segments(dir)?;
        rec.segments = segments.len();
        // By commit sequence, then file position: sessions that commit at the
        // same time may reach the writer queue in another order.
        let mut ring: BTreeMap<(Option<u64>, u64), TransactionJournalEntry> = BTreeMap::new();
        let mut ring_bytes = 0usize;
        let last_idx = segments.len().saturating_sub(1);
        for (i, (_, path, _)) in segments.iter().enumerate() {
            let file = File::open(path)?;
            let mut reader = BufReader::new(file);
            let mut good_end: u64 = 0;
            loop {
                match read_record(&mut reader) {
                    Ok(Some(tx)) => {
                        good_end = reader.stream_position()?;
                        rec.records_read += 1;
                        if let Some(seq) = tx.commit_seq {
                            rec.commit_seq_high = rec.commit_seq_high.max(seq);
                        }
                        ring_bytes += tx.total_size();
                        ring.insert((tx.commit_seq, rec.records_read), tx);
                        while ring.len() > max_txs.max(1)
                            || (ring_bytes > max_bytes && ring.len() > 1)
                        {
                            if let Some((_, old)) = ring.pop_first() {
                                ring_bytes = ring_bytes.saturating_sub(old.total_size());
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                        // A format this build cannot read is not corruption:
                        // refuse to start rather than truncate someone's log.
                        return Err(io::Error::new(
                            io::ErrorKind::Unsupported,
                            format!("{}: {}", path.display(), e),
                        ));
                    }
                    Err(e) => {
                        let total = fs::metadata(path)?.len();
                        let torn = total.saturating_sub(good_end);
                        let is_tail = i == last_idx;
                        tracing::warn!(
                            segment = %path.display(),
                            offset = good_end,
                            bytes = torn,
                            error = %e,
                            "journal segment ends in a torn/corrupt record; {}",
                            if repair && is_tail { "truncating" } else { "ignoring the tail" }
                        );
                        rec.truncated_bytes += torn;
                        if repair {
                            let seg_name =
                                path.file_name().map(|n| n.to_string_lossy().into_owned());
                            let already_recorded = !is_tail
                                && rec.gaps.iter().any(|g| {
                                    g.segment == seg_name
                                        && g.offset == Some(good_end)
                                        && g.lost_bytes == Some(torn)
                                });
                            if !already_recorded {
                                let gap = JournalGap {
                                    kind: if e.kind() == io::ErrorKind::UnexpectedEof {
                                        GapKind::TornTail
                                    } else {
                                        GapKind::CorruptRecord
                                    },
                                    recorded_at: Utc::now(),
                                    after_commit_seq: rec.commit_seq_high,
                                    segment: seg_name,
                                    offset: Some(good_end),
                                    lost_bytes: Some(torn),
                                    count: 1,
                                    detail: format!("{e} at byte {good_end} ({torn} bytes lost)"),
                                };
                                append_gap(dir, &gap, true)?;
                                rec.gaps.push(gap);
                            }
                            if is_tail {
                                let f = OpenOptions::new().write(true).open(path)?;
                                f.set_len(good_end)?;
                                f.sync_all()?;
                            }
                        }
                        break;
                    }
                }
            }
        }
        rec.transactions = ring.into_values().collect();
        Ok(rec)
    }

    /// Start the writer thread and return the sink to attach to the journal.
    pub fn spawn_writer(mut self) -> io::Result<Arc<SegmentSink>> {
        let (tx, rx) = mpsc::sync_channel::<Msg>(self.cfg.queue);
        let healthy = Arc::new(AtomicBool::new(true));
        let lost = Arc::new(AtomicU64::new(0));
        let mut drops = DropLog {
            dropped: Arc::new(AtomicU64::new(0)),
            logged: 0,
            logged_at: None,
        };
        let sink = Arc::new(SegmentSink {
            tx,
            dropped: drops.dropped.clone(),
            lost: lost.clone(),
            healthy: healthy.clone(),
            dir: self.cfg.dir.clone(),
        });
        let cfg = self.cfg;
        let mut owner_lock = self.owner_lock.take();
        let mut last_commit_seq = self.last_commit_seq;
        let mut writer = Writer::open(cfg.clone())?;
        std::thread::Builder::new()
            .name("helios-journal-writer".into())
            .spawn(move || {
                let mut dirty = false;
                let mut last_sync = Instant::now();
                loop {
                    let wait = match cfg.fsync {
                        JournalFsync::Interval => cfg.fsync_interval,
                        _ => Duration::from_secs(1),
                    };
                    match rx.recv_timeout(wait) {
                        Ok(Msg::Record(tx)) => {
                            if owner_lock.is_none() {
                                tracing::error!(
                                    commit_seq = tx.commit_seq.unwrap_or(0),
                                    "journal append refused after owner lock release"
                                );
                                lost.fetch_add(1, Ordering::Relaxed);
                                healthy.store(false, Ordering::Relaxed);
                                continue;
                            }
                            match writer.append(&tx) {
                                Ok(()) => {
                                    if let Some(seq) = tx.commit_seq {
                                        last_commit_seq = last_commit_seq.max(seq);
                                    }
                                    dirty = true;
                                    if cfg.fsync == JournalFsync::Commit {
                                        if let Err(e) = writer.sync() {
                                            tracing::error!(error = %e, "journal fsync failed");
                                            healthy.store(false, Ordering::Relaxed);
                                        }
                                        dirty = false;
                                    }
                                }
                                Err(e) => {
                                    let seq = tx.commit_seq.unwrap_or(last_commit_seq);
                                    tracing::error!(
                                        error = %e,
                                        commit_seq = tx.commit_seq.unwrap_or(0),
                                        "journal append failed"
                                    );
                                    lost.fetch_add(1, Ordering::Relaxed);
                                    healthy.store(false, Ordering::Relaxed);
                                    let gap = JournalGap {
                                        kind: GapKind::WriteLost,
                                        recorded_at: Utc::now(),
                                        after_commit_seq: seq.saturating_sub(1),
                                        segment: writer
                                            .path
                                            .file_name()
                                            .map(|n| n.to_string_lossy().into_owned()),
                                        offset: Some(writer.len),
                                        lost_bytes: None,
                                        count: 1,
                                        detail: format!("journal append failed: {e}"),
                                    };
                                    if let Err(ge) = append_gap(&cfg.dir, &gap, false) {
                                        tracing::debug!(error = %ge, "failed to persist WriteLost gap record");
                                    }
                                }
                            }
                        }
                        Ok(Msg::Flush(done)) => {
                            drops.log(true, Some(&cfg.dir), last_commit_seq);
                            if let Err(e) = writer.flush_all() {
                                tracing::error!(error = %e, "journal flush failed");
                                healthy.store(false, Ordering::Relaxed);
                            }
                            dirty = false;
                            last_sync = Instant::now();
                            let _ = done.send(());
                        }
                        Ok(Msg::Release(done)) => {
                            drops.log(true, Some(&cfg.dir), last_commit_seq);
                            if let Err(e) = writer.flush_all() {
                                tracing::error!(error = %e, "journal flush on release failed");
                                healthy.store(false, Ordering::Relaxed);
                            }
                            dirty = false;
                            if let Some(lock) = owner_lock.take() {
                                lock.release();
                            }
                            healthy.store(false, Ordering::Relaxed);
                            let _ = done.send(());
                        }
                        Err(RecvTimeoutError::Timeout) => {}
                        Err(RecvTimeoutError::Disconnected) => {
                            drops.log(true, Some(&cfg.dir), last_commit_seq);
                            let _ = writer.flush_all();
                            if let Some(lock) = owner_lock.take() {
                                lock.release();
                            }
                            return;
                        }
                    }
                    drops.log(false, Some(&cfg.dir), last_commit_seq);
                    if dirty
                        && cfg.fsync == JournalFsync::Interval
                        && last_sync.elapsed() >= cfg.fsync_interval
                    {
                        if let Err(e) = writer.sync() {
                            tracing::error!(error = %e, "journal fsync failed");
                            healthy.store(false, Ordering::Relaxed);
                        }
                        dirty = false;
                        last_sync = Instant::now();
                    }
                }
            })?;
        Ok(sink)
    }
}

/// The writer thread's file state.
struct Writer {
    cfg: StoreConfig,
    file: File,
    path: PathBuf,
    /// Where the last complete record ends.
    len: u64,
    /// The segment ends in a partial record that could not be cut off.
    torn: bool,
    /// Tests: fail the next write after this many bytes.
    #[cfg(test)]
    fail_after: Option<usize>,
}

impl Writer {
    fn open(cfg: StoreConfig) -> io::Result<Self> {
        ensure_journal_dir(&cfg.dir)?;
        let segments = list_segments(&cfg.dir)?;
        // Continue the newest segment when it has room; else start a new one
        // named after the next sequence (unknown here: use high+1 of the
        // file names, refined on the first append).
        let (path, file, len) = match segments.last() {
            Some((_, path, len)) if *len < cfg.segment_bytes => {
                (path.clone(), open_segment_append(path, false)?, *len)
            }
            newest => {
                let next = newest.map_or(1, |(seq, _, _)| seq + 1);
                let (path, file) = create_segment(&cfg.dir, next)?;
                (path, file, 0)
            }
        };
        Ok(Self {
            cfg,
            file,
            path,
            len,
            torn: false,
            #[cfg(test)]
            fail_after: None,
        })
    }

    fn rotate(&mut self, first_seq: u64) -> io::Result<()> {
        self.file.sync_all()?;
        (self.path, self.file) = create_segment(&self.cfg.dir, first_seq)?;
        self.len = 0;
        self.torn = false;
        self.enforce_retention()
    }

    fn enforce_retention(&self) -> io::Result<()> {
        let mut segments = list_segments(&self.cfg.dir)?;
        let mut total: u64 = segments.iter().map(|(_, _, l)| *l).sum();
        while total > self.cfg.retain_bytes && segments.len() > 1 {
            let (_, path, len) = segments.remove(0);
            if path == self.path {
                break;
            }
            match fs::remove_file(&path) {
                Ok(()) => {
                    tracing::info!(segment = %path.display(), "journal segment retired (retain_bytes)");
                    total = total.saturating_sub(len);
                }
                Err(e) => {
                    tracing::warn!(segment = %path.display(), error = %e, "journal segment retire failed");
                    break;
                }
            }
        }
        Ok(())
    }

    fn append(&mut self, tx: &TransactionJournalEntry) -> io::Result<()> {
        let payload = postcard::to_stdvec(tx)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        if self.torn || (self.len >= self.cfg.segment_bytes && self.len > 0) {
            self.rotate(tx.commit_seq.unwrap_or(0))?;
        } else if self.len == 0 {
            // A fresh segment carries the first record's sequence in its name.
            let want = segment_path(&self.cfg.dir, tx.commit_seq.unwrap_or(0));
            if want != self.path && !want.exists() && fs::rename(&self.path, &want).is_ok() {
                self.path = want;
            }
        }
        let mut buf = Vec::with_capacity(HEADER + payload.len());
        buf.extend_from_slice(&MAGIC);
        buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        buf.extend_from_slice(&crc32(&payload).to_be_bytes());
        buf.extend_from_slice(&payload);
        let mut written = 0;
        while written < buf.len() {
            let error: io::Error = match self.write(&buf[written..]) {
                Ok(0) => io::ErrorKind::WriteZero.into(),
                Ok(n) => {
                    written += n;
                    continue;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => e,
            };
            self.cut_back(written as u64);
            return Err(error);
        }
        self.len += buf.len() as u64;
        Ok(())
    }

    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        #[cfg(test)]
        if let Some(left) = self.fail_after.take() {
            if left == 0 {
                return Err(io::Error::other("injected write error"));
            }
            self.fail_after = Some(0);
            return self.file.write(&buf[..left]);
        }
        self.file.write(buf)
    }

    /// Cut off a record of which only `written` bytes were written: recovery
    /// reads a segment up to the first torn record, so nothing may follow it.
    /// If that fails, or another process appended to the segment as well, the
    /// next record starts a new segment.
    fn cut_back(&mut self, written: u64) {
        let ours = self
            .file
            .metadata()
            .is_ok_and(|meta| meta.len() == self.len + written);
        self.torn = !ours || self.file.set_len(self.len).is_err();
    }

    fn sync(&mut self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn flush_all(&mut self) -> io::Result<()> {
        self.file.flush()?;
        if self.cfg.fsync != JournalFsync::None {
            self.file.sync_data()?;
        }
        Ok(())
    }
}

/// Truncate a file to `len` (test helper for torn-tail scenarios).
#[cfg(test)]
fn truncate_file(path: &Path, len: u64) -> io::Result<()> {
    let mut f = OpenOptions::new().write(true).open(path)?;
    f.set_len(len)?;
    f.seek(std::io::SeekFrom::End(0)).map(|_| ())
}

/// Durable, fsync-backed, SHA-256 hash-chained append-only audit trail built on
/// the journal store's segment, CRC-32, and exclusive owner-lock primitives
/// (Row 30).
///
/// Unlike an asynchronous in-memory plugin buffer that can drop tail records on
/// crash or hot-reload, [`AuditTrail::record_matching`] writes and `fsync`s
/// every policy-matching statement BEFORE returning `Ok(Some(AuditReceipt))`.
/// Callers answer OK to the client only after `record_matching` succeeds.
pub mod audit {
    use super::{crc32, ensure_journal_dir, open_segment_append, OwnerLock, HEADER};
    use chrono::{DateTime, Utc};
    use hmac::{Hmac, Mac};
    use parking_lot::Mutex;
    use serde::{Deserialize, Serialize};
    use sha2::{Digest, Sha256};
    use std::fs::{self, File, OpenOptions};
    use std::io::{self, BufReader, Read, Seek, Write};
    use std::path::{Path, PathBuf};

    type HmacSha256 = Hmac<Sha256>;

    /// Binary record magic for durable audit segments (`HA01`).
    pub const AUDIT_MAGIC: [u8; 4] = *b"HA01";
    /// Domain separation prefix for audit record SHA-256 chain hashes.
    const AUDIT_HASH_DOMAIN: &[u8] = b"helios-audit-v1\0";
    /// Prefix for segmented audit log files.
    const AUDIT_SEGMENT_PREFIX: &str = "audit-";
    /// Suffix for segmented audit log files.
    const AUDIT_SEGMENT_SUFFIX: &str = ".log";
    /// Exclusive per-run owner lock file for the audit directory.
    const AUDIT_OWNER_LOCK_FILE: &str = "audit-owner.lock";
    /// Genesis `prev_hash` for sequence number 1.
    pub const GENESIS_HASH: [u8; 32] = [0u8; 32];
    /// Maximum plausible encoded audit record payload (64 MiB).
    const MAX_AUDIT_RECORD_BYTES: usize = 64 * 1024 * 1024;
    /// Default segment rotation threshold (64 MiB).
    pub const DEFAULT_AUDIT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

    /// Durability sync mode enforced before acknowledging a matching statement.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum AuditDurability {
        /// Call `File::sync_data()` (`fdatasync`) on every matching record
        /// before returning `Ok` to the caller.
        #[default]
        FsyncBeforeOk,
        /// Call `File::sync_all()` (`fsync`, data + file metadata) on every
        /// matching record before returning `Ok`.
        FsyncAll,
    }

    /// How statement SQL text is persisted inside each audit record so personal
    /// data is not leaked when redaction is enabled.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum RedactionMode {
        /// Persist verbatim SQL text alongside its SHA-256 digest.
        Full,
        /// Replace string, dollar-quoted, hex/bit, numeric literals, and SQL
        /// comments with `$?` while preserving statement structure and table/column
        /// names (safe default).
        #[default]
        LiteralsMasked,
        /// Omit SQL text (`sql_text = None`); keep only the SHA-256 / keyed
        /// HMAC-SHA256 digest (`sql_digest`) and metadata.
        HashedOnly,
        /// Omit SQL text (`sql_text = None`) and zero `sql_digest`.
        Omitted,
    }

    /// Coarse statement category used by [`AuditPolicy`] filtering.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum AuditStatementKind {
        Select,
        Insert,
        Update,
        Delete,
        Ddl,
        Dcl,
        Transaction,
        Utility,
        Other,
    }

    impl AuditStatementKind {
        /// Classify a SQL statement by its first keyword (skipping leading
        /// whitespace and `--` / `/* ... */` comments).
        pub fn from_sql(sql: &str) -> Self {
            let trimmed = skip_leading_ws_and_comments(sql);
            let word: String = trimmed
                .chars()
                .take_while(|c| c.is_ascii_alphabetic() || *c == '_')
                .map(|c| c.to_ascii_uppercase())
                .collect();
            match word.as_str() {
                "SELECT" | "VALUES" | "TABLE" | "SHOW" | "EXPLAIN" => Self::Select,
                "INSERT" | "COPY" | "MERGE" => Self::Insert,
                "UPDATE" => Self::Update,
                "DELETE" => Self::Delete,
                "CREATE" | "ALTER" | "DROP" | "TRUNCATE" | "COMMENT" | "REINDEX" | "REFRESH" => {
                    Self::Ddl
                }
                "GRANT" | "REVOKE" | "SECURITY" => Self::Dcl,
                "BEGIN" | "START" | "COMMIT" | "ROLLBACK" | "SAVEPOINT" | "PREPARE" | "RELEASE" => {
                    Self::Transaction
                }
                "SET" | "RESET" | "DISCARD" | "VACUUM" | "ANALYZE" | "CLUSTER" | "CHECKPOINT"
                | "LISTEN" | "NOTIFY" | "UNLISTEN" | "LOCK" => Self::Utility,
                "WITH" => {
                    // Check if a CTE contains a modifying statement.
                    let upper = trimmed.to_ascii_uppercase();
                    if upper.contains("DELETE") {
                        Self::Delete
                    } else if upper.contains("UPDATE") {
                        Self::Update
                    } else if upper.contains("INSERT") {
                        Self::Insert
                    } else {
                        Self::Select
                    }
                }
                _ => Self::Other,
            }
        }
    }

    /// Observed execution/admission outcome persisted in the audit record.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub enum AuditOutcome {
        Allowed,
        Executed {
            rows_affected: Option<u64>,
            tag: Option<String>,
        },
        Denied {
            reason: String,
        },
        Error {
            sqlstate: String,
        },
    }

    /// Named override rule evaluated inside [`AuditPolicy`].
    #[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(default)]
    pub struct AuditRule {
        pub name: String,
        pub enabled: bool,
        pub users: Vec<String>,
        pub databases: Vec<String>,
        pub tables: Vec<String>,
        pub kinds: Vec<AuditStatementKind>,
        pub redaction: Option<RedactionMode>,
    }

    /// Declarative audit policy layered on top of [`AuditTrail`].
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(default)]
    pub struct AuditPolicy {
        /// Master enable switch (off by default).
        pub enabled: bool,
        /// Directory holding `audit-*.log` segments and `audit-owner.lock`.
        pub dir: PathBuf,
        /// Rotation threshold per segment file in bytes.
        pub segment_bytes: u64,
        /// Durability barrier applied before returning `Ok`.
        pub durability: AuditDurability,
        /// Fail closed (refuse the statement) if audit persistence fails.
        pub fail_closed: bool,
        /// Default SQL text redaction / PII handling mode.
        pub default_redaction: RedactionMode,
        /// Optional HMAC key/pepper applied when computing `sql_digest` so
        /// low-entropy personal data cannot be reversed via unsalted SHA-256.
        #[serde(default, skip_serializing)]
        pub redaction_pepper: Option<String>,
        /// Audit read statements (`SELECT`, `SHOW`, `EXPLAIN`).
        pub include_reads: bool,
        /// Audit DML write statements (`INSERT`, `UPDATE`, `DELETE`).
        pub include_writes: bool,
        /// Audit DDL statements (`CREATE`, `ALTER`, `DROP`, `TRUNCATE`).
        pub include_ddl: bool,
        /// Audit privilege/security statements (`GRANT`, `REVOKE`).
        pub include_dcl: bool,
        /// Audit denied/blocked statements regardless of statement kind.
        pub include_denied: bool,
        /// Optional allow-list of users to audit (empty = all users).
        pub users: Vec<String>,
        /// Optional allow-list of databases to audit (empty = all databases).
        pub databases: Vec<String>,
        /// Optional allow-list of tables to audit (empty = all tables).
        pub tables: Vec<String>,
        /// Optional named fine-grained rules (first matching enabled rule wins).
        pub rules: Vec<AuditRule>,
    }

    impl Default for AuditPolicy {
        fn default() -> Self {
            Self {
                enabled: false,
                dir: PathBuf::new(),
                segment_bytes: DEFAULT_AUDIT_SEGMENT_BYTES,
                durability: AuditDurability::FsyncBeforeOk,
                fail_closed: true,
                default_redaction: RedactionMode::LiteralsMasked,
                redaction_pepper: None,
                include_reads: false,
                include_writes: true,
                include_ddl: true,
                include_dcl: true,
                include_denied: true,
                users: Vec::new(),
                databases: Vec::new(),
                tables: Vec::new(),
                rules: Vec::new(),
            }
        }
    }

    /// Match result returned by [`AuditPolicy::evaluate`].
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct AuditMatch {
        pub rule_name: Option<String>,
        pub redaction: RedactionMode,
    }

    impl AuditPolicy {
        /// Decide whether `event` must be durably audited under this policy and
        /// which redaction mode applies.
        pub fn evaluate(&self, event: &AuditEvent) -> Option<AuditMatch> {
            if !self.enabled {
                return None;
            }
            let kind = AuditStatementKind::from_sql(&event.sql);

            // Check explicit named rules first.
            for rule in &self.rules {
                if !rule.enabled {
                    continue;
                }
                if !list_matches_ci(&rule.users, &event.user) {
                    continue;
                }
                if !list_matches_ci(&rule.databases, &event.database) {
                    continue;
                }
                if !rule.tables.is_empty() && !tables_intersect_ci(&rule.tables, &event.tables) {
                    continue;
                }
                if !rule.kinds.is_empty() && !rule.kinds.contains(&kind) {
                    continue;
                }
                return Some(AuditMatch {
                    rule_name: Some(rule.name.clone()),
                    redaction: rule.redaction.unwrap_or(self.default_redaction),
                });
            }

            if !list_matches_ci(&self.users, &event.user) {
                return None;
            }
            if !list_matches_ci(&self.databases, &event.database) {
                return None;
            }
            if !self.tables.is_empty() && !tables_intersect_ci(&self.tables, &event.tables) {
                return None;
            }

            let matched_by_outcome =
                self.include_denied && matches!(event.outcome, AuditOutcome::Denied { .. });
            let matched_by_kind = match kind {
                AuditStatementKind::Select => self.include_reads,
                AuditStatementKind::Insert
                | AuditStatementKind::Update
                | AuditStatementKind::Delete => self.include_writes,
                AuditStatementKind::Ddl => self.include_ddl,
                AuditStatementKind::Dcl => self.include_dcl,
                AuditStatementKind::Transaction
                | AuditStatementKind::Utility
                | AuditStatementKind::Other => self.include_reads && self.include_writes,
            };

            if matched_by_outcome || matched_by_kind {
                Some(AuditMatch {
                    rule_name: None,
                    redaction: self.default_redaction,
                })
            } else {
                None
            }
        }
    }

    fn list_matches_ci(filter: &[String], value: &str) -> bool {
        filter.is_empty() || filter.iter().any(|f| f.eq_ignore_ascii_case(value))
    }

    fn tables_intersect_ci(filter: &[String], tables: &[String]) -> bool {
        tables
            .iter()
            .any(|t| filter.iter().any(|f| f.eq_ignore_ascii_case(t)))
    }

    /// Input statement event offered to [`AuditTrail`].
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct AuditEvent {
        pub session_id: String,
        pub client_addr: String,
        pub user: String,
        pub database: String,
        pub tenant: Option<String>,
        pub backend: String,
        pub sql: String,
        pub tables: Vec<String>,
        pub outcome: AuditOutcome,
    }

    /// Canonical hash-covered body of one persisted audit record.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct AuditRecordBody {
        pub seq: u64,
        pub recorded_at: DateTime<Utc>,
        pub session_id: String,
        pub client_addr: String,
        pub user: String,
        pub database: String,
        pub tenant: Option<String>,
        pub backend: String,
        pub statement_kind: AuditStatementKind,
        pub tables: Vec<String>,
        pub redaction: RedactionMode,
        pub sql_text: Option<String>,
        pub sql_digest: [u8; 32],
        pub outcome: AuditOutcome,
        pub policy_rule: Option<String>,
        pub prev_hash: [u8; 32],
    }

    /// Persisted hash-chained audit record.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct AuditRecord {
        pub body: AuditRecordBody,
        pub record_hash: [u8; 32],
    }

    impl AuditRecord {
        /// Compute the deterministic SHA-256 chain hash for `body`.
        pub fn hash_body(body: &AuditRecordBody) -> Result<[u8; 32], AuditError> {
            let encoded =
                postcard::to_stdvec(body).map_err(|e| AuditError::Serialization(e.to_string()))?;
            let mut hasher = Sha256::new();
            hasher.update(AUDIT_HASH_DOMAIN);
            hasher.update(&encoded);
            let digest = hasher.finalize();
            let mut out = [0u8; 32];
            out.copy_from_slice(&digest);
            Ok(out)
        }

        /// Verify that `self.record_hash` matches the recomputed SHA-256 digest
        /// of `self.body`.
        pub fn verify_hash(&self) -> Result<bool, AuditError> {
            Ok(Self::hash_body(&self.body)? == self.record_hash)
        }
    }

    /// Durable persistence receipt returned only after write + fsync succeeded.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct AuditReceipt {
        pub seq: u64,
        pub record_hash: [u8; 32],
    }

    /// Summary of startup recovery when opening an [`AuditTrail`].
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct AuditRecoveryReport {
        pub records_verified: u64,
        pub segments: usize,
        pub head_seq: u64,
        pub head_hash: [u8; 32],
        pub truncated_torn_bytes: u64,
    }

    /// Full verification result returned by [`verify_audit_dir`].
    #[derive(Debug, Clone)]
    pub struct AuditVerificationReport {
        pub total_records: u64,
        pub segments: usize,
        pub head_seq: u64,
        pub head_hash: [u8; 32],
        pub records: Vec<AuditRecord>,
    }

    /// Errors returned by durable audit persistence and verification.
    #[derive(Debug, thiserror::Error)]
    pub enum AuditError {
        #[error("audit I/O error: {0}")]
        Io(#[from] io::Error),
        #[error("audit serialization error: {0}")]
        Serialization(String),
        #[error("audit directory lock held by another active writer: {0}")]
        LockHeld(String),
        #[error("audit tamper detected in {segment} at seq {seq}: {detail}")]
        TamperDetected {
            segment: String,
            seq: u64,
            detail: String,
        },
        #[error("audit hash chain broken in {segment} at seq {seq}: expected prev {expected_prev}, found {found_prev}")]
        ChainBroken {
            segment: String,
            seq: u64,
            expected_prev: String,
            found_prev: String,
        },
        #[error("audit sequence gap in {segment}: expected seq {expected_seq}, found {found_seq}")]
        SequenceGap {
            segment: String,
            expected_seq: u64,
            found_seq: u64,
        },
        #[error("corrupt audit segment {segment} at byte {offset}: {detail}")]
        CorruptSegment {
            segment: String,
            offset: u64,
            detail: String,
        },
    }

    struct AuditWriterState {
        dir: PathBuf,
        segment_bytes: u64,
        durability: AuditDurability,
        file: File,
        path: PathBuf,
        len: u64,
        head_seq: u64,
        head_hash: [u8; 32],
        owner_lock: Option<OwnerLock>,
    }

    /// Crash-safe, synchronously fsynced, SHA-256 hash-chained audit trail.
    pub struct AuditTrail {
        state: Mutex<AuditWriterState>,
    }

    impl AuditTrail {
        /// Open or create an audit trail directory, acquire the exclusive
        /// `audit-owner.lock`, verify every existing segment and SHA-256 chain
        /// link, cleanly truncate an unacknowledged torn tail on the newest
        /// segment (if any), and position the writer for synchronous appends.
        pub fn open(
            dir: impl AsRef<Path>,
            segment_bytes: u64,
            durability: AuditDurability,
        ) -> Result<(Self, AuditRecoveryReport), AuditError> {
            let dir = dir.as_ref().to_path_buf();
            ensure_journal_dir(&dir)?;
            let owner_lock = match OwnerLock::acquire_named(&dir, AUDIT_OWNER_LOCK_FILE) {
                Ok(lock) => lock,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return Err(AuditError::LockHeld(e.to_string()));
                }
                Err(e) => return Err(AuditError::Io(e)),
            };

            let scan = scan_audit_dir(&dir, true, false)?;
            let rec = scan.report;
            let last_seg_info = scan.last_segment;
            let segment_bytes = segment_bytes.max(1);
            let (path, file, len) = match last_seg_info {
                Some((path, len)) if len < segment_bytes => {
                    let f = open_segment_append(&path, false)?;
                    (path, f, len)
                }
                _ => {
                    let next_seq = rec.head_seq.saturating_add(1);
                    let (p, f) = create_audit_segment(&dir, next_seq)?;
                    (p, f, 0)
                }
            };

            let trail = Self {
                state: Mutex::new(AuditWriterState {
                    dir,
                    segment_bytes,
                    durability,
                    file,
                    path,
                    len,
                    head_seq: rec.head_seq,
                    head_hash: rec.head_hash,
                    owner_lock: Some(owner_lock),
                }),
            };
            Ok((trail, rec))
        }

        /// Current `(head_seq, head_hash)` of the durable hash chain.
        pub fn head(&self) -> (u64, [u8; 32]) {
            let st = self.state.lock();
            (st.head_seq, st.head_hash)
        }

        /// Evaluate `policy` against `event`; if it matches, synchronously
        /// write and `fsync` a hash-chained audit record BEFORE returning
        /// `Ok(Some(AuditReceipt))`.
        pub fn record_matching(
            &self,
            policy: &AuditPolicy,
            event: &AuditEvent,
        ) -> Result<Option<AuditReceipt>, AuditError> {
            let Some(matched) = policy.evaluate(event) else {
                return Ok(None);
            };
            let receipt = self.record_unconditional(
                event,
                matched.redaction,
                policy.redaction_pepper.as_deref(),
                matched.rule_name,
            )?;
            Ok(Some(receipt))
        }

        /// Synchronously persist and `fsync` an audit record for `event`.
        pub fn record_unconditional(
            &self,
            event: &AuditEvent,
            redaction: RedactionMode,
            pepper: Option<&str>,
            policy_rule: Option<String>,
        ) -> Result<AuditReceipt, AuditError> {
            let mut st = self.state.lock();
            if st.owner_lock.is_none() {
                return Err(AuditError::LockHeld(
                    "audit trail owner lock already released".to_string(),
                ));
            }

            let next_seq = st.head_seq.saturating_add(1);
            let sql_text = redact_sql(&event.sql, redaction);
            let sql_digest = compute_sql_digest(&event.sql, redaction, pepper);
            let body = AuditRecordBody {
                seq: next_seq,
                recorded_at: Utc::now(),
                session_id: event.session_id.clone(),
                client_addr: event.client_addr.clone(),
                user: event.user.clone(),
                database: event.database.clone(),
                tenant: event.tenant.clone(),
                backend: event.backend.clone(),
                statement_kind: AuditStatementKind::from_sql(&event.sql),
                tables: event.tables.clone(),
                redaction,
                sql_text,
                sql_digest,
                outcome: event.outcome.clone(),
                policy_rule,
                prev_hash: st.head_hash,
            };
            let record_hash = AuditRecord::hash_body(&body)?;
            let record = AuditRecord { body, record_hash };
            let payload = postcard::to_stdvec(&record)
                .map_err(|e| AuditError::Serialization(e.to_string()))?;

            if st.len >= st.segment_bytes && st.len > 0 {
                st.file.sync_all()?;
                let (new_path, new_file) = create_audit_segment(&st.dir, next_seq)?;
                st.path = new_path;
                st.file = new_file;
                st.len = 0;
            }

            let mut frame = Vec::with_capacity(HEADER + payload.len());
            frame.extend_from_slice(&AUDIT_MAGIC);
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(&crc32(&payload).to_be_bytes());
            frame.extend_from_slice(&payload);

            let prev_len = st.len;
            if let Err(e) = st.file.write_all(&frame) {
                let _ = st.file.set_len(prev_len);
                let _ = st.file.sync_all();
                return Err(AuditError::Io(e));
            }
            let sync_res = match st.durability {
                AuditDurability::FsyncBeforeOk => st.file.sync_data(),
                AuditDurability::FsyncAll => st.file.sync_all(),
            };
            if let Err(e) = sync_res {
                return Err(AuditError::Io(e));
            }

            st.len = prev_len + frame.len() as u64;
            st.head_seq = next_seq;
            st.head_hash = record_hash;
            Ok(AuditReceipt {
                seq: next_seq,
                record_hash,
            })
        }

        /// Flush active segment and cleanly release `audit-owner.lock`.
        pub fn release(self) {
            let mut st = self.state.lock();
            let _ = st.file.sync_all();
            if let Some(lock) = st.owner_lock.take() {
                lock.release();
            }
        }
    }

    /// Read-only verification of every `audit-*.log` segment and the complete
    /// SHA-256 hash chain under `dir`. Fails closed on any tamper, CRC mismatch,
    /// broken hash link, sequence gap, or corrupt record.
    pub fn verify_audit_dir(dir: &Path) -> Result<AuditVerificationReport, AuditError> {
        let scan = scan_audit_dir(dir, false, true)?;
        let rec = scan.report;
        Ok(AuditVerificationReport {
            total_records: rec.records_verified,
            segments: rec.segments,
            head_seq: rec.head_seq,
            head_hash: rec.head_hash,
            records: scan.records,
        })
    }

    /// Compute the SHA-256 (or keyed HMAC-SHA256 when `pepper` is set) digest
    /// of `sql`. Returns all zeros for [`RedactionMode::Omitted`].
    pub fn compute_sql_digest(sql: &str, mode: RedactionMode, pepper: Option<&str>) -> [u8; 32] {
        if mode == RedactionMode::Omitted {
            return [0u8; 32];
        }
        let mut out = [0u8; 32];
        if let Some(key) = pepper.filter(|k| !k.is_empty()) {
            let mut mac = HmacSha256::new_from_slice(key.as_bytes())
                .expect("HMAC-SHA256 accepts arbitrary key length");
            mac.update(b"helios-audit-sql-v1\0");
            mac.update(sql.as_bytes());
            out.copy_from_slice(&mac.finalize().into_bytes());
        } else {
            let mut hasher = Sha256::new();
            hasher.update(sql.as_bytes());
            out.copy_from_slice(&hasher.finalize());
        }
        out
    }

    /// Redact SQL text according to `mode` so personal data in literals and
    /// comments is never persisted when redaction is enabled.
    pub fn redact_sql(sql: &str, mode: RedactionMode) -> Option<String> {
        match mode {
            RedactionMode::Full => Some(sql.to_string()),
            RedactionMode::HashedOnly | RedactionMode::Omitted => None,
            RedactionMode::LiteralsMasked => Some(mask_sql_literals(sql)),
        }
    }

    fn skip_leading_ws_and_comments(sql: &str) -> &str {
        let bytes = sql.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() {
            if bytes[i].is_ascii_whitespace() {
                i += 1;
            } else if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                i += 2;
                let mut depth = 1usize;
                while i + 1 < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                if depth > 0 {
                    return "";
                }
            } else {
                break;
            }
        }
        &sql[i..]
    }

    fn is_ident_char(b: u8) -> bool {
        b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
    }

    fn parse_dollar_tag(bytes: &[u8], start: usize) -> Option<usize> {
        if bytes.get(start) != Some(&b'$') {
            return None;
        }
        let mut i = start + 1;
        if bytes.get(i) == Some(&b'$') {
            return Some(i + 1);
        }
        if !bytes
            .get(i)
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
        {
            return None;
        }
        i += 1;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        if bytes.get(i) == Some(&b'$') {
            Some(i + 1)
        } else {
            None
        }
    }

    /// Quote- and comment-aware SQL scrubber replacing string literals
    /// (`'...'`, `E'...'`, `X'...'`, `B'...'`, `$tag$...$tag$`), standalone
    /// numeric literals, and SQL comments with `$?` / spaces while preserving
    /// identifiers, double-quoted names, and positional `$1` parameters.
    fn mask_sql_literals(sql: &str) -> String {
        let bytes = sql.as_bytes();
        let mut out = String::with_capacity(sql.len());
        let mut i = 0usize;

        while i < bytes.len() {
            // Line comment `-- ...\n` -> strip comment contents.
            if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                if !out.ends_with(' ') && !out.is_empty() {
                    out.push(' ');
                }
                continue;
            }
            // Nested block comment `/* ... */` -> strip comment contents.
            if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                if !out.ends_with(' ') && !out.is_empty() {
                    out.push(' ');
                }
                continue;
            }
            // Double-quoted identifier `"..."` -> preserve verbatim.
            if bytes[i] == b'"' {
                let start = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'"' {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                out.push_str(&sql[start..i]);
                continue;
            }
            // Prefixed string literals: E'...', X'...', B'...', N'...'
            if i + 1 < bytes.len()
                && matches!(
                    bytes[i],
                    b'e' | b'E' | b'x' | b'X' | b'b' | b'B' | b'n' | b'N'
                )
                && bytes[i + 1] == b'\''
                && (i == 0 || !is_ident_char(bytes[i - 1]))
            {
                let backslash_escapes = matches!(bytes[i], b'e' | b'E');
                i += 2;
                while i < bytes.len() {
                    if backslash_escapes && bytes[i] == b'\\' && i + 1 < bytes.len() {
                        i += 2;
                        continue;
                    }
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'\'' {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                out.push_str("$?");
                continue;
            }
            // Standard single-quoted literal `'...'`
            if bytes[i] == b'\'' {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'\'' {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                out.push_str("$?");
                continue;
            }
            // Dollar-quoted literal `$$...$$` or `$tag$...$tag$`
            if let Some(tag_end) = parse_dollar_tag(bytes, i) {
                let tag = &bytes[i..tag_end];
                i = tag_end;
                while i < bytes.len() {
                    if bytes[i..].starts_with(tag) {
                        i += tag.len();
                        break;
                    }
                    i += 1;
                }
                out.push_str("$?");
                continue;
            }
            // Standalone numeric literal (not part of an identifier or `$1`).
            if bytes[i].is_ascii_digit() && (i == 0 || !is_ident_char(bytes[i - 1])) {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                if i + 1 < bytes.len() && bytes[i] == b'.' && bytes[i + 1].is_ascii_digit() {
                    i += 1;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
                    let mut j = i + 1;
                    if j < bytes.len() && matches!(bytes[j], b'+' | b'-') {
                        j += 1;
                    }
                    if j < bytes.len() && bytes[j].is_ascii_digit() {
                        i = j + 1;
                        while i < bytes.len() && bytes[i].is_ascii_digit() {
                            i += 1;
                        }
                    }
                }
                out.push_str("$?");
                continue;
            }

            // Copy one UTF-8 char verbatim.
            let ch = sql[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
        out.trim_end().to_string()
    }

    fn audit_segment_path(dir: &Path, first_seq: u64) -> PathBuf {
        dir.join(format!(
            "{AUDIT_SEGMENT_PREFIX}{first_seq:020}{AUDIT_SEGMENT_SUFFIX}"
        ))
    }

    fn list_audit_segments(dir: &Path) -> io::Result<Vec<(u64, PathBuf, u64)>> {
        let mut out = Vec::new();
        let entries = match fs::read_dir(dir) {
            Ok(e) => e,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let Some(stem) = name
                .strip_prefix(AUDIT_SEGMENT_PREFIX)
                .and_then(|s| s.strip_suffix(AUDIT_SEGMENT_SUFFIX))
            else {
                continue;
            };
            let Ok(seq) = stem.parse::<u64>() else {
                continue;
            };
            let len = entry.metadata()?.len();
            out.push((seq, entry.path(), len));
        }
        out.sort_by_key(|(seq, _, _)| *seq);
        Ok(out)
    }

    fn sync_dir(dir: &Path) -> io::Result<()> {
        #[cfg(unix)]
        {
            if let Ok(d) = File::open(dir) {
                let _ = d.sync_all();
            }
        }
        #[cfg(not(unix))]
        let _ = dir;
        Ok(())
    }

    fn create_audit_segment(dir: &Path, first_seq: u64) -> io::Result<(PathBuf, File)> {
        let mut seq = first_seq.max(1);
        loop {
            let path = audit_segment_path(dir, seq);
            match open_segment_append(&path, true) {
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => seq += 1,
                Ok(file) => {
                    sync_dir(dir)?;
                    return Ok((path, file));
                }
                Err(e) => return Err(e),
            }
        }
    }

    enum ReadAuditRecord {
        Eof,
        Record(Box<AuditRecord>),
        TornTail(String),
        Corrupt(String),
    }

    struct AuditScan {
        report: AuditRecoveryReport,
        last_segment: Option<(PathBuf, u64)>,
        records: Vec<AuditRecord>,
    }

    fn read_audit_record(r: &mut BufReader<File>) -> io::Result<ReadAuditRecord> {
        let mut header = [0u8; HEADER];
        match r.read_exact(&mut header[..1]) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(ReadAuditRecord::Eof),
            Err(e) => return Err(e),
        }
        if let Err(e) = r.read_exact(&mut header[1..]) {
            return if e.kind() == io::ErrorKind::UnexpectedEof {
                Ok(ReadAuditRecord::TornTail(
                    "truncated record header".to_string(),
                ))
            } else {
                Err(e)
            };
        }
        if header[..4] != AUDIT_MAGIC {
            return Ok(ReadAuditRecord::Corrupt(
                "bad audit record magic".to_string(),
            ));
        }
        let len = u32::from_be_bytes([header[4], header[5], header[6], header[7]]) as usize;
        let crc = u32::from_be_bytes([header[8], header[9], header[10], header[11]]);
        if len == 0 || len > MAX_AUDIT_RECORD_BYTES {
            return Ok(ReadAuditRecord::Corrupt(format!(
                "implausible audit record length {len}"
            )));
        }
        let mut payload = vec![0u8; len];
        if let Err(e) = r.read_exact(&mut payload) {
            return if e.kind() == io::ErrorKind::UnexpectedEof {
                Ok(ReadAuditRecord::TornTail(
                    "truncated record payload".to_string(),
                ))
            } else {
                Err(e)
            };
        }
        if crc32(&payload) != crc {
            return Ok(ReadAuditRecord::Corrupt(
                "audit record CRC-32 mismatch".to_string(),
            ));
        }
        match postcard::from_bytes::<AuditRecord>(&payload) {
            Ok(rec) => Ok(ReadAuditRecord::Record(Box::new(rec))),
            Err(e) => Ok(ReadAuditRecord::Corrupt(format!(
                "audit record decode failed: {e}"
            ))),
        }
    }

    fn hex_hash(h: &[u8; 32]) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(64);
        for &b in h {
            s.push(HEX[(b >> 4) as usize] as char);
            s.push(HEX[(b & 0x0f) as usize] as char);
        }
        s
    }

    fn scan_audit_dir(
        dir: &Path,
        repair_tail: bool,
        collect: bool,
    ) -> Result<AuditScan, AuditError> {
        let segments = list_audit_segments(dir)?;
        let last_idx = segments.len().saturating_sub(1);
        let mut head_seq: u64 = 0;
        let mut head_hash: [u8; 32] = GENESIS_HASH;
        let mut records_verified: u64 = 0;
        let mut truncated_torn_bytes: u64 = 0;
        let mut collected = Vec::new();
        let mut last_seg_info: Option<(PathBuf, u64)> = None;

        for (idx, (_, path, _)) in segments.iter().enumerate() {
            let seg_name = path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let file = File::open(path)?;
            let mut reader = BufReader::new(file);
            let mut good_end: u64 = 0;
            let is_tail = idx == last_idx;

            loop {
                match read_audit_record(&mut reader)? {
                    ReadAuditRecord::Eof => break,
                    ReadAuditRecord::Record(record) => {
                        let expected_seq = head_seq.saturating_add(1);
                        if record.body.seq != expected_seq {
                            return Err(AuditError::SequenceGap {
                                segment: seg_name,
                                expected_seq,
                                found_seq: record.body.seq,
                            });
                        }
                        if record.body.prev_hash != head_hash {
                            return Err(AuditError::ChainBroken {
                                segment: seg_name,
                                seq: record.body.seq,
                                expected_prev: hex_hash(&head_hash),
                                found_prev: hex_hash(&record.body.prev_hash),
                            });
                        }
                        if !record.verify_hash()? {
                            return Err(AuditError::TamperDetected {
                                segment: seg_name,
                                seq: record.body.seq,
                                detail: "record_hash does not match SHA-256 of record body"
                                    .to_string(),
                            });
                        }
                        good_end = reader.stream_position()?;
                        head_seq = record.body.seq;
                        head_hash = record.record_hash;
                        records_verified += 1;
                        if collect {
                            collected.push(*record);
                        }
                    }
                    ReadAuditRecord::TornTail(detail) if repair_tail && is_tail => {
                        let total = fs::metadata(path)?.len();
                        let torn = total.saturating_sub(good_end);
                        tracing::warn!(
                            segment = %path.display(),
                            offset = good_end,
                            bytes = torn,
                            detail,
                            "truncating unacknowledged torn tail at end of newest audit segment"
                        );
                        let f = OpenOptions::new().write(true).open(path)?;
                        f.set_len(good_end)?;
                        f.sync_all()?;
                        truncated_torn_bytes += torn;
                        break;
                    }
                    ReadAuditRecord::TornTail(detail) | ReadAuditRecord::Corrupt(detail) => {
                        return Err(AuditError::CorruptSegment {
                            segment: seg_name,
                            offset: good_end,
                            detail,
                        });
                    }
                }
            }
            if is_tail {
                last_seg_info = Some((path.clone(), good_end));
            }
        }

        let report = AuditRecoveryReport {
            records_verified,
            segments: segments.len(),
            head_seq,
            head_hash,
            truncated_torn_bytes,
        };
        Ok(AuditScan {
            report,
            last_segment: last_seg_info,
            records: collected,
        })
    }
}

pub use audit::{
    redact_sql, verify_audit_dir, AuditDurability, AuditError, AuditEvent, AuditMatch,
    AuditOutcome, AuditPolicy, AuditReceipt, AuditRecord, AuditRecordBody, AuditRecoveryReport,
    AuditRule, AuditStatementKind, AuditTrail, AuditVerificationReport, RedactionMode, AUDIT_MAGIC,
    GENESIS_HASH,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transaction_journal::{
        JournalValue, NewEntry, SourceIdentity, StatementOutcome, TransactionJournal,
        TransactionJournalEntry, WireProtocol,
    };
    use crate::NodeId;
    use uuid::Uuid;

    fn cfg(dir: &Path) -> StoreConfig {
        StoreConfig {
            dir: dir.to_path_buf(),
            segment_bytes: 64 * 1024 * 1024,
            retain_bytes: 1024 * 1024 * 1024,
            fsync: JournalFsync::None,
            fsync_interval: Duration::from_millis(10),
            queue: 64,
        }
    }

    fn tx(seq: u64, sql: &str) -> TransactionJournalEntry {
        let mut t = TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0)
            .with_source(SourceIdentity {
                client_addr: "10.0.0.1:1".into(),
                user: "u".into(),
                database: "d".into(),
                backend: "b:5432".into(),
                tenant: Some("t".into()),
                session_settings: Default::default(),
            });
        t.add_entry(
            NewEntry {
                statement: sql.to_string(),
                parameters: vec![
                    JournalValue::Text("x".into()),
                    JournalValue::Binary(vec![0, 1, 2]),
                    JournalValue::Null,
                ],
                param_types: vec![25, 17, 0],
                result_checksum: None,
                rows_affected: Some(1),
                duration_ms: 3,
                outcome: StatementOutcome::Succeeded {
                    tag: "INSERT 0 1".into(),
                },
                protocol: WireProtocol::Extended,
            }
            .into_journal_entry(1),
        );
        t.commit_seq = Some(seq);
        t.committed_at = Some(chrono::Utc::now());
        t.commit_tag = Some("COMMIT".into());
        t
    }

    /// Every shape a journaled transaction can take survives the segment codec
    /// unchanged (postcard is not self-describing, so a serde attribute that
    /// needs `deserialize_any` would fail here, not in production).
    #[test]
    fn every_journal_shape_round_trips_through_the_codec() {
        let mut t = tx(7, "update t set a = $1 where b = any($2)");
        t.add_entry(
            NewEntry {
                statement: "insert into u values ($1, $2, $3, $4, $5, $6)".into(),
                parameters: vec![
                    JournalValue::Bool(true),
                    JournalValue::Int64(i64::MIN),
                    JournalValue::Float64(-1.5e300),
                    JournalValue::Bytes(vec![0xde, 0xad]),
                    JournalValue::Array(vec![
                        JournalValue::Int64(1),
                        JournalValue::Array(vec![
                            JournalValue::Null,
                            JournalValue::Text("é".into()),
                        ]),
                    ]),
                    JournalValue::TextRaw(vec![0xff, 0xfe]),
                ],
                param_types: vec![16, 20, 701, 17, 1016, 25],
                result_checksum: Some(u64::MAX),
                rows_affected: None,
                duration_ms: 0,
                outcome: StatementOutcome::Failed(Box::new(
                    crate::transaction_journal::StatementFailure {
                        sqlstate: "23505".into(),
                        message: "duplicate key".into(),
                    },
                )),
                protocol: WireProtocol::Simple,
            }
            .into_journal_entry(2),
        );
        t.add_entry(
            NewEntry {
                statement: "select 1".into(),
                parameters: Vec::new(),
                param_types: Vec::new(),
                result_checksum: None,
                rows_affected: None,
                duration_ms: 1,
                outcome: StatementOutcome::Unobserved,
                protocol: WireProtocol::Extended,
            }
            .into_journal_entry(3),
        );
        t.create_savepoint("s1".into());
        t.source.tenant = None;
        t.commit_tag = Some(std::borrow::Cow::Owned("COMMIT PREPARED".into()));
        t.mark_incomplete("COPY FROM STDIN");

        let bytes = postcard::to_stdvec(&t).unwrap();
        let back: TransactionJournalEntry = postcard::from_bytes(&bytes).unwrap();
        assert_eq!(
            serde_json::to_value(&t).unwrap(),
            serde_json::to_value(&back).unwrap()
        );
    }

    /// A segment in the pre-release bincode format (`HJ01`) is refused with
    /// an explicit error and left untouched, never truncated as corrupt.
    #[test]
    fn legacy_format_segment_is_refused_not_truncated() {
        let dir = crate::test_tmp::tempdir();
        let path = segment_path(dir.path(), 1);
        let payload = b"not a postcard record";
        let mut rec = Vec::new();
        rec.extend_from_slice(&LEGACY_MAGIC);
        rec.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        rec.extend_from_slice(&crc32(payload).to_be_bytes());
        rec.extend_from_slice(payload);
        fs::write(&path, &rec).unwrap();

        let e = match SegmentStore::open(cfg(dir.path()), 1000, usize::MAX) {
            Ok(_) => panic!("a legacy segment must not open"),
            Err(e) => e,
        };
        assert_eq!(e.kind(), io::ErrorKind::Unsupported);
        let msg = e.to_string();
        assert!(
            msg.contains("HJ01") && msg.contains("move the journal directory aside"),
            "{msg}"
        );
        assert_eq!(
            fs::read(&path).unwrap(),
            rec,
            "the legacy segment must be left intact"
        );
    }

    /// The shutdown path flushes through the journal's sink trait object
    /// (`TransactionJournal::flush_sink`), not the inherent method: records
    /// accepted before it are on disk once it returns, whatever the fsync
    /// policy's interval.
    #[test]
    fn shutdown_flush_through_the_journal_writes_accepted_records() {
        let dir = crate::test_tmp::tempdir();
        let mut slow = cfg(dir.path());
        slow.fsync = JournalFsync::Interval;
        slow.fsync_interval = Duration::from_secs(3600);
        let (store, _) = SegmentStore::open(slow, 1000, usize::MAX).unwrap();
        let sink: Arc<dyn JournalSink> = store.spawn_writer().unwrap();
        let journal = TransactionJournal::new().with_sink(sink.clone());
        assert!(journal.has_sink());
        for i in 1..=3 {
            assert!(sink.append(&Arc::new(tx(i, &format!("insert {i}")))));
        }
        journal.flush_sink();
        let rec = SegmentStore::inspect(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 3, "flushed before the writer thread ends");

        // The marker of a transaction that was not captured is a record too.
        let mut incomplete =
            TransactionJournalEntry::new(Uuid::new_v4(), Uuid::new_v4(), NodeId::new(), 0);
        incomplete.mark_incomplete("tenant journal byte budget exceeded");
        journal.record_committed_sync(incomplete, "COMMIT");
        journal.flush_sink();
        let reopened = SegmentStore::inspect(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert!(
            reopened
                .transactions
                .iter()
                .any(|t| t.incomplete_reason.as_deref()
                    == Some("tenant journal byte budget exceeded"))
        );

        assert!(!TransactionJournal::new().has_sink());
        TransactionJournal::new().flush_sink(); // no sink: nothing to do
    }

    #[test]
    fn crc32_matches_reference_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn records_round_trip_through_a_segment() {
        let dir = crate::test_tmp::tempdir();
        let (store, rec) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 0);
        let sink = store.spawn_writer().unwrap();
        for i in 1..=5 {
            assert!(sink.append(&Arc::new(tx(i, &format!("insert {i}")))));
        }
        sink.flush();
        assert!(sink.durable());
        sink.release();
        drop(sink);

        let (_, rec) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 5);
        assert_eq!(rec.commit_seq_high, 5);
        assert_eq!(rec.segments, 1);
        assert_eq!(rec.truncated_bytes, 0);
        let seqs: Vec<u64> = rec
            .transactions
            .iter()
            .map(|t| t.commit_seq.unwrap())
            .collect();
        assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
        let t = &rec.transactions[2];
        assert_eq!(t.entries[0].statement, "insert 3");
        assert_eq!(
            t.entries[0].parameters[1],
            JournalValue::Binary(vec![0, 1, 2])
        );
        assert_eq!(t.entries[0].param_types, vec![25, 17, 0]);
        assert_eq!(t.source.tenant.as_deref(), Some("t"));
        assert_eq!(
            t.entries[0].outcome,
            StatementOutcome::Succeeded {
                tag: "INSERT 0 1".into()
            }
        );
        assert_eq!(t.entries[0].protocol, WireProtocol::Extended);

        // Reload into a journal: numbering continues after the recovered high.
        let journal = TransactionJournal::new();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(journal.load_committed(rec.transactions));
        assert_eq!(journal.commit_seq_high(), 5);
        let after = rt.block_on(journal.committed_after(3));
        assert_eq!(after.len(), 2);
    }

    #[test]
    fn recovery_keeps_only_the_newest_within_caps() {
        let dir = crate::test_tmp::tempdir();
        let (store, _) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        let sink = store.spawn_writer().unwrap();
        for i in 1..=10 {
            sink.append(&Arc::new(tx(i, "insert")));
        }
        sink.release();
        drop(sink);
        let (_, rec) = SegmentStore::open(cfg(dir.path()), 3, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 10);
        let seqs: Vec<u64> = rec
            .transactions
            .iter()
            .map(|t| t.commit_seq.unwrap())
            .collect();
        assert_eq!(seqs, vec![8, 9, 10]);
        assert_eq!(rec.commit_seq_high, 10);
    }

    #[test]
    fn torn_tail_is_truncated_and_earlier_records_survive() {
        let dir = crate::test_tmp::tempdir();
        let (store, _) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        let sink = store.spawn_writer().unwrap();
        for i in 1..=3 {
            sink.append(&Arc::new(tx(i, "insert")));
        }
        sink.release();
        drop(sink);
        let (_, path, len) = list_segments(dir.path()).unwrap().pop().unwrap();
        // Chop the last record in half.
        truncate_file(&path, len - 7).unwrap();
        let (_, rec) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 2);
        assert!(rec.truncated_bytes > 0);
        let fixed = fs::metadata(&path).unwrap().len();
        assert!(fixed < len - 7, "torn record removed");
        // Appending after truncation continues cleanly.
        let (store, _) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        let sink = store.spawn_writer().unwrap();
        sink.append(&Arc::new(tx(3, "insert again")));
        sink.release();
        drop(sink);
        let (_, rec) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 3);
        assert_eq!(rec.truncated_bytes, 0);

        // A corrupted byte in the middle: crc mismatch, tail ignored.
        let (_, path, _) = list_segments(dir.path()).unwrap().pop().unwrap();
        let mut bytes = fs::read(&path).unwrap();
        let mid = HEADER + 5;
        bytes[mid] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();
        let (_, rec) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(
            rec.records_read, 0,
            "first record corrupt → nothing after it is trusted"
        );
    }

    #[test]
    fn segments_rotate_and_retention_retires_the_oldest() {
        let dir = crate::test_tmp::tempdir();
        let mut c = cfg(dir.path());
        c.segment_bytes = 400; // a few records per segment
        c.retain_bytes = 1200;
        let (store, _) = SegmentStore::open(c.clone(), 1000, usize::MAX).unwrap();
        let sink = store.spawn_writer().unwrap();
        for i in 1..=40 {
            sink.append(&Arc::new(tx(i, "insert into t values (1)")));
        }
        sink.release();
        drop(sink);
        let segments = list_segments(dir.path()).unwrap();
        assert!(segments.len() > 1, "rotation happened: {:?}", segments);
        let total: u64 = segments.iter().map(|(_, _, l)| *l).sum();
        assert!(
            total <= c.retain_bytes + 2 * c.segment_bytes,
            "retention bounded: {total}"
        );
        let (_, rec) = SegmentStore::open(c, 1000, usize::MAX).unwrap();
        assert_eq!(rec.commit_seq_high, 40);
        let first = rec.transactions.first().unwrap().commit_seq.unwrap();
        assert!(
            first > 1,
            "oldest segments were retired; first kept seq = {first}"
        );
        let seqs: Vec<u64> = rec
            .transactions
            .iter()
            .map(|t| t.commit_seq.unwrap())
            .collect();
        assert!(
            seqs.windows(2).all(|w| w[0] < w[1]),
            "commit order preserved"
        );
    }

    #[test]
    fn full_queue_drops_and_counts_instead_of_blocking() {
        let dir = crate::test_tmp::tempdir();
        let mut c = cfg(dir.path());
        c.queue = 1;
        // Never spawn the writer: the queue holds one record, the next drops.
        let (tx_ch, _rx) = mpsc::sync_channel::<Msg>(1);
        let sink = SegmentSink {
            tx: tx_ch,
            dropped: Arc::new(AtomicU64::new(0)),
            lost: Arc::new(AtomicU64::new(0)),
            healthy: Arc::new(AtomicBool::new(true)),
            dir: c.dir,
        };
        assert!(sink.append(&Arc::new(tx(1, "a"))));
        assert!(!sink.append(&Arc::new(tx(2, "b"))));
        assert_eq!(sink.dropped(), 1);

        // The writer thread logs the count, but not for every record.
        let mut drops = DropLog {
            dropped: sink.dropped.clone(),
            logged: 0,
            logged_at: None,
        };
        drops.log(false, None, 0);
        assert_eq!(drops.logged, 1);
        assert!(!sink.append(&Arc::new(tx(3, "c"))));
        drops.logged_at = Some(Instant::now() + Duration::from_secs(3600));
        drops.log(false, None, 0);
        assert_eq!(drops.logged, 1, "logged a moment ago");
        drops.log(true, None, 0);
        assert_eq!(drops.logged, 2);
    }

    /// The commit sequences a restart recovers from `dir`.
    fn recovered(dir: &Path, max_txs: usize) -> Vec<u64> {
        let (_, rec) = SegmentStore::open(cfg(dir), max_txs, usize::MAX).unwrap();
        rec.transactions
            .iter()
            .map(|t| t.commit_seq.unwrap())
            .collect()
    }

    #[test]
    fn a_short_write_costs_only_its_own_record() {
        let dir = crate::test_tmp::tempdir();
        let mut writer = Writer::open(cfg(dir.path())).unwrap();
        writer.append(&tx(1, "insert")).unwrap();
        for (seq, written) in [(2, 0), (3, 5), (4, HEADER + 5)] {
            writer.fail_after = Some(written);
            assert!(writer.append(&tx(seq, "insert")).is_err());
        }
        writer.append(&tx(5, "insert")).unwrap();
        assert_eq!(list_segments(dir.path()).unwrap().len(), 1);
        assert_eq!(recovered(dir.path(), 1000), [1, 5]);
    }

    /// What another process appended is not cut off with a partial record:
    /// the segment ends there and the next record starts a new one.
    #[test]
    fn a_tear_that_cannot_be_cut_off_ends_only_its_segment() {
        let dir = crate::test_tmp::tempdir();
        let mut writer = Writer::open(cfg(dir.path())).unwrap();
        writer.append(&tx(1, "insert")).unwrap();
        let mut other = Writer::open(cfg(dir.path())).unwrap();
        other.append(&tx(2, "insert")).unwrap();
        writer.fail_after = Some(5);
        assert!(writer.append(&tx(3, "insert")).is_err());
        writer.append(&tx(4, "insert")).unwrap();
        assert_eq!(list_segments(dir.path()).unwrap().len(), 2);
        assert_eq!(recovered(dir.path(), 1000), [1, 2, 4]);
    }

    /// A crash may leave less than a record header. Records appended behind
    /// it would never be read.
    #[test]
    fn a_torn_record_header_is_cut_off_at_startup() {
        for torn in [1, HEADER as u64 - 1] {
            let dir = crate::test_tmp::tempdir();
            let mut writer = Writer::open(cfg(dir.path())).unwrap();
            writer.append(&tx(1, "insert")).unwrap();
            let end = writer.len;
            writer.append(&tx(2, "insert")).unwrap();
            truncate_file(&writer.path, end + torn).unwrap();
            assert_eq!(recovered(dir.path(), 1000), [1]);

            let mut writer = Writer::open(cfg(dir.path())).unwrap();
            writer.append(&tx(2, "insert")).unwrap();
            assert_eq!(recovered(dir.path(), 1000), [1, 2]);
        }
    }

    #[test]
    fn records_written_out_of_order_are_recovered_in_commit_order() {
        let dir = crate::test_tmp::tempdir();
        let mut writer = Writer::open(cfg(dir.path())).unwrap();
        for seq in [2, 1, 4, 3] {
            writer.append(&tx(seq, "insert")).unwrap();
        }
        assert_eq!(recovered(dir.path(), 1000), [1, 2, 3, 4]);
        assert_eq!(recovered(dir.path(), 2), [3, 4], "the newest are kept");
    }

    #[tokio::test]
    async fn a_record_that_cannot_be_written_is_counted_as_dropped() {
        let dir = crate::test_tmp::tempdir();
        let mut c = cfg(&dir.path().join("journal"));
        c.segment_bytes = 1; // every record after the first needs a new file
        let (store, _) = SegmentStore::open(c.clone(), 1000, usize::MAX).unwrap();
        let journal = TransactionJournal::new().with_sink(store.spawn_writer().unwrap());
        fs::remove_dir_all(&c.dir).unwrap();
        for _ in 0..3 {
            journal.record_committed_sync(tx(0, "insert"), "COMMIT");
        }
        journal.flush_sink();
        assert_eq!(journal.stats().await.dropped_total, 2);
        assert!(!journal.is_durable());
    }

    #[cfg(unix)]
    #[test]
    fn journal_directory_and_segments_enforce_private_unix_modes() {
        use std::os::unix::fs::PermissionsExt;

        let dir = crate::test_tmp::tempdir();
        let jdir = dir.path().join("nested").join("journal");
        let mut c = cfg(&jdir);
        c.segment_bytes = 300;
        let (store, _) = SegmentStore::open(c, 1000, usize::MAX).unwrap();
        let dir_mode = fs::metadata(&jdir).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);

        let sink = store.spawn_writer().unwrap();
        for i in 1..=12 {
            assert!(sink.append(&Arc::new(tx(i, "insert into t values (1)"))));
        }
        sink.flush();
        drop(sink);

        let segments = list_segments(&jdir).unwrap();
        assert!(segments.len() >= 2);
        for (_, seg_path, _) in segments {
            let mode = fs::metadata(&seg_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "segment {} mode", seg_path.display());
        }
    }

    #[test]
    fn exclusive_owner_lock_rejects_second_owner_and_allows_handoff_release() {
        let dir = crate::test_tmp::tempdir();
        let (store, _) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        let err = match SegmentStore::open(cfg(dir.path()), 1000, usize::MAX) {
            Ok(_) => panic!("second live owner must be refused"),
            Err(e) => e,
        };
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "{err}");

        let sink = store.spawn_writer().unwrap();
        assert!(sink.append(&Arc::new(tx(1, "insert into t values (1)"))));
        let err = match SegmentStore::open(cfg(dir.path()), 1000, usize::MAX) {
            Ok(_) => panic!("owner lock must stay held by writer thread"),
            Err(e) => e,
        };
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock, "{err}");

        // Simulate SIGUSR2 handoff: sibling waits for release while old owner flushes & releases.
        let sink_for_handoff = sink.clone();
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(25));
            sink_for_handoff.release();
        });
        let (next_store, rec) = SegmentStore::open_with_lock_wait(
            cfg(dir.path()),
            1000,
            usize::MAX,
            Duration::from_secs(2),
        )
        .unwrap();
        releaser.join().unwrap();
        assert_eq!(rec.records_read, 1);
        assert!(!sink.durable(), "released owner refuses further writes");
        assert!(sink.append(&Arc::new(tx(2, "late write"))));
        sink.flush();
        assert_eq!(sink.lost(), 1);
        drop(next_store);

        let owner_meta = fs::read_to_string(dir.path().join(OWNER_LOCK_FILE)).unwrap();
        let parsed: OwnerRecord = serde_json::from_str(&owner_meta).unwrap();
        assert_eq!(parsed.state, "active");
    }

    #[test]
    fn stale_active_owner_lock_after_crash_recovers_after_drop() {
        let dir = crate::test_tmp::tempdir();
        let lock = OwnerLock::acquire(dir.path()).unwrap();
        let first_run = lock.record.run_id.clone();
        // Dropping without calling `release()` simulates a crash: OS releases flock,
        // metadata stays `"active"`.
        drop(lock);
        let raw = fs::read_to_string(dir.path().join(OWNER_LOCK_FILE)).unwrap();
        let prior: OwnerRecord = serde_json::from_str(&raw).unwrap();
        assert_eq!(prior.state, "active");

        let (store, _) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        let after_raw = fs::read_to_string(dir.path().join(OWNER_LOCK_FILE)).unwrap();
        let after: OwnerRecord = serde_json::from_str(&after_raw).unwrap();
        assert_ne!(after.run_id, first_run);
        assert_eq!(after.state, "active");
        drop(store);
    }

    #[test]
    fn torn_tail_emits_persistent_visible_gap_record_across_reopens() {
        let dir = crate::test_tmp::tempdir();
        let (store, _) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        let sink = store.spawn_writer().unwrap();
        for i in 1..=3 {
            assert!(sink.append(&Arc::new(tx(i, "insert"))));
        }
        sink.release();
        drop(sink);

        let (_, path, len) = list_segments(dir.path()).unwrap().pop().unwrap();
        truncate_file(&path, len - 7).unwrap();

        let (store, rec) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 2);
        assert!(rec.truncated_bytes > 0);
        assert_eq!(rec.gaps.len(), 1);
        assert_eq!(rec.gaps[0].kind, GapKind::TornTail);
        assert_eq!(rec.gaps[0].after_commit_seq, 2);
        assert_eq!(rec.gaps[0].lost_bytes, Some(rec.truncated_bytes));

        let sink = store.spawn_writer().unwrap();
        assert!(sink.append(&Arc::new(tx(3, "replayed"))));
        sink.release();
        drop(sink);

        // Next clean open still surfaces the historical torn-tail gap record.
        let (_, rec2) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec2.records_read, 3);
        assert_eq!(rec2.truncated_bytes, 0);
        assert_eq!(rec2.gaps.len(), 1);
        assert_eq!(rec2.gaps[0].kind, GapKind::TornTail);
    }

    #[test]
    fn hj02_legacy_record_decodes_cleanly_alongside_hj03_source_metadata() {
        #[derive(Serialize)]
        struct LegacySource {
            client_addr: String,
            user: String,
            database: String,
            backend: String,
            tenant: Option<String>,
        }
        #[derive(Serialize)]
        struct LegacyTx {
            tx_id: Uuid,
            session_id: Uuid,
            node_id: NodeId,
            started_at: DateTime<Utc>,
            start_lsn: u64,
            entries: Vec<JournalEntry>,
            current_sequence: u64,
            active: bool,
            has_mutations: bool,
            savepoints: Vec<Savepoint>,
            source: LegacySource,
            commit_seq: Option<u64>,
            committed_at: Option<DateTime<Utc>>,
            commit_tag: Option<Cow<'static, str>>,
            incomplete_reason: Option<String>,
        }

        let dir = crate::test_tmp::tempdir();
        let legacy = LegacyTx {
            tx_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            node_id: NodeId::new(),
            started_at: Utc::now(),
            start_lsn: 0,
            entries: Vec::new(),
            current_sequence: 0,
            active: false,
            has_mutations: false,
            savepoints: Vec::new(),
            source: LegacySource {
                client_addr: "127.0.0.1:42".into(),
                user: "legacy_user".into(),
                database: "legacy_db".into(),
                backend: "pg:5432".into(),
                tenant: Some("t1".into()),
            },
            commit_seq: Some(1),
            committed_at: Some(Utc::now()),
            commit_tag: Some(Cow::Borrowed("COMMIT")),
            incomplete_reason: None,
        };
        let payload = postcard::to_stdvec(&legacy).unwrap();
        let mut raw = Vec::with_capacity(HEADER + payload.len());
        raw.extend_from_slice(&V2_MAGIC);
        raw.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        raw.extend_from_slice(&crc32(&payload).to_be_bytes());
        raw.extend_from_slice(&payload);
        fs::write(segment_path(dir.path(), 1), &raw).unwrap();

        let (store, rec) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(rec.records_read, 1);
        assert_eq!(rec.transactions[0].source.database, "legacy_db");
        assert!(rec.transactions[0].source.session_settings.is_empty());

        let mut settings = BTreeMap::new();
        settings.insert("search_path".to_string(), "tenant_a,public".to_string());
        settings.insert("TimeZone".to_string(), "UTC".to_string());
        let mut v3 = tx(2, "update accounts set balance = 1");
        v3.source.database = "billing".into();
        v3.source = v3.source.with_session_settings(settings.clone());

        let sink = store.spawn_writer().unwrap();
        assert!(sink.append(&Arc::new(v3)));
        sink.release();
        drop(sink);

        let (_, reopened) = SegmentStore::open(cfg(dir.path()), 1000, usize::MAX).unwrap();
        assert_eq!(reopened.records_read, 2);
        assert_eq!(reopened.transactions[0].source.database, "legacy_db");
        assert!(reopened.transactions[0].source.session_settings.is_empty());
        assert_eq!(reopened.transactions[1].source.database, "billing");
        assert_eq!(reopened.transactions[1].source.session_settings, settings);
    }
}
