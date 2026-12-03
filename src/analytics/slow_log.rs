//! Slow Query Log
//!
//! Track and persist slow queries for analysis.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arc_swap::ArcSwap;
use parking_lot::RwLock;

use super::config::SlowQueryConfig;
use super::fingerprinter::QueryFingerprint;
use super::statistics::QueryExecution;

/// Slow query log entry
#[derive(Debug, Clone)]
pub struct SlowQueryEntry {
    /// Timestamp (nanos since epoch)
    pub timestamp_nanos: u64,

    /// Query duration
    pub duration: Duration,

    /// Query text (possibly truncated, and normalized unless raw query exposure
    /// was explicitly enabled)
    pub query: String,

    /// Normalized/fingerprinted query
    pub fingerprint: String,

    /// Fingerprint hash
    pub fingerprint_hash: u64,

    /// User who executed the query
    pub user: String,

    /// Database name
    pub database: String,

    /// Client IP
    pub client_ip: String,

    /// Node that executed the query
    pub node: String,

    /// Rows returned/affected
    pub rows: usize,

    /// Error message (if query failed)
    pub error: Option<String>,

    /// Session ID
    pub session_id: Option<String>,

    /// Workflow ID (for agent tracing)
    pub workflow_id: Option<String>,
}

/// `text` cut to at most `max` bytes at a character boundary, marked `...`
/// when cut.
pub fn truncate_text(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

impl SlowQueryEntry {
    /// Create from execution record and fingerprint, preserving the raw query
    /// text (truncated at a UTF-8 character boundary). Prefer
    /// [`SlowQueryEntry::from_execution_redacted`] when constructing entries
    /// controlled by `[analytics] expose_query_text`.
    pub fn from_execution(
        execution: &QueryExecution,
        fingerprint: &QueryFingerprint,
        max_query_length: usize,
    ) -> Self {
        Self::from_execution_redacted(execution, fingerprint, max_query_length, true)
    }

    /// Create from execution record and fingerprint. `query` is the statement
    /// as sent (literals included) only when `expose_text`; it is the
    /// normalized form otherwise. Either is cut to `max_query_length` bytes at
    /// a character boundary.
    pub fn from_execution_redacted(
        execution: &QueryExecution,
        fingerprint: &QueryFingerprint,
        max_query_length: usize,
        expose_text: bool,
    ) -> Self {
        let text = if expose_text {
            &execution.query
        } else {
            &fingerprint.normalized
        };
        let query = truncate_text(text, max_query_length);

        Self {
            timestamp_nanos: now_nanos(),
            duration: execution.duration,
            query,
            fingerprint: fingerprint.normalized.clone(),
            fingerprint_hash: fingerprint.hash,
            user: execution.user.clone(),
            database: execution.database.clone(),
            client_ip: execution.client_ip.clone(),
            node: execution.node.clone(),
            rows: execution.rows,
            error: execution.error.clone(),
            session_id: execution.session_id.clone(),
            workflow_id: execution.workflow_id.clone(),
        }
    }

    /// Format as log line
    pub fn format_log_line(&self) -> String {
        let timestamp = format_timestamp(self.timestamp_nanos);
        let duration_ms = self.duration.as_secs_f64() * 1000.0;
        let status = if self.error.is_some() { "ERROR" } else { "OK" };

        format!(
            "{} user={} db={} client={} node={} duration={:.3}ms rows={} status={} query={}",
            timestamp,
            self.user,
            self.database,
            self.client_ip,
            self.node,
            duration_ms,
            self.rows,
            status,
            self.query.replace('\n', " ")
        )
    }

    /// Parse from log line
    pub fn parse_log_line(line: &str) -> Option<Self> {
        // Basic parser for log lines
        // Format: TIMESTAMP user=X db=X client=X node=X duration=Xms rows=X status=X query=X

        let parts: Vec<&str> = line.splitn(9, ' ').collect();
        if parts.len() < 9 {
            return None;
        }

        let timestamp = parts[0];
        let timestamp_nanos = parse_timestamp(timestamp)?;

        let mut user = String::new();
        let mut db = String::new();
        let mut client = String::new();
        let mut node = String::new();
        let mut duration_ms = 0.0f64;
        let mut rows = 0usize;
        let mut status = "OK";
        let mut query = String::new();

        for part in &parts[1..] {
            if let Some(val) = part.strip_prefix("user=") {
                user = val.to_string();
            } else if let Some(val) = part.strip_prefix("db=") {
                db = val.to_string();
            } else if let Some(val) = part.strip_prefix("client=") {
                client = val.to_string();
            } else if let Some(val) = part.strip_prefix("node=") {
                node = val.to_string();
            } else if let Some(val) = part.strip_prefix("duration=") {
                if let Some(ms_str) = val.strip_suffix("ms") {
                    duration_ms = ms_str.parse().unwrap_or(0.0);
                }
            } else if let Some(val) = part.strip_prefix("rows=") {
                rows = val.parse().unwrap_or(0);
            } else if let Some(val) = part.strip_prefix("status=") {
                status = val;
            } else if let Some(val) = part.strip_prefix("query=") {
                query = val.to_string();
            }
        }

        let error = if status == "ERROR" {
            Some("Query failed".to_string())
        } else {
            None
        };

        Some(Self {
            timestamp_nanos,
            duration: Duration::from_secs_f64(duration_ms / 1000.0),
            query,
            fingerprint: String::new(),
            fingerprint_hash: 0,
            user,
            database: db,
            client_ip: client,
            node,
            rows,
            error,
            session_id: None,
            workflow_id: None,
        })
    }
}

struct SlowQueryLive {
    config: SlowQueryConfig,
    expose_text: bool,
}

fn open_append_private(path: &Path) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(file)
}

/// Slow query log
pub struct SlowQueryLog {
    /// Live configuration (swapped atomically on SIGHUP reload)
    live: ArcSwap<SlowQueryLive>,

    /// Recent entries (in-memory)
    recent: RwLock<VecDeque<SlowQueryEntry>>,

    /// Log file path and writer
    file_writer: RwLock<(Option<PathBuf>, Option<File>)>,

    /// Total logged count
    logged_count: AtomicU64,
}

impl SlowQueryLog {
    /// Create new slow query log. A `log_file` that cannot be opened is
    /// logged and left out (the log stays in memory); use
    /// [`SlowQueryLog::open`] to refuse it instead.
    pub fn new(config: SlowQueryConfig) -> Self {
        match Self::open(config.clone(), false) {
            Ok(log) => log,
            Err(e) => {
                tracing::warn!(
                    path = ?config.log_file,
                    error = %e,
                    "slow-query log file cannot be opened; keeping the log in memory only"
                );
                let mut mem_only = config;
                mem_only.log_file = None;
                Self::open(mem_only, false).expect("no file to open")
            }
        }
    }

    /// Create a slow query log whose `log_file` (when set) is opened for
    /// appending now with private (`0o600` on Unix) permissions; an error when
    /// it cannot be. `expose_text` keeps the statement text as sent instead of
    /// its normalized form.
    pub fn open(config: SlowQueryConfig, expose_text: bool) -> std::io::Result<Self> {
        let file = match config.log_file {
            Some(ref path) => Some(open_append_private(path)?),
            None => None,
        };
        let path = config.log_file.clone();

        Ok(Self {
            live: ArcSwap::from_pointee(SlowQueryLive {
                config,
                expose_text,
            }),
            recent: RwLock::new(VecDeque::new()),
            file_writer: RwLock::new((path, file)),
            logged_count: AtomicU64::new(0),
        })
    }

    /// Reconfigure threshold, caps, `expose_text`, and `log_file` in place.
    /// Fails closed without mutating the active configuration if a new
    /// `log_file` cannot be opened.
    pub fn update_config(&self, config: SlowQueryConfig, expose_text: bool) -> std::io::Result<()> {
        let new_path = config.log_file.clone();
        let need_reopen = self.file_writer.read().0 != new_path;
        if need_reopen {
            let new_file = match new_path {
                Some(ref path) => Some(open_append_private(path)?),
                None => None,
            };
            *self.file_writer.write() = (new_path, new_file);
        }

        let max_recent = config.max_recent_entries;
        self.live.store(Arc::new(SlowQueryLive {
            config,
            expose_text,
        }));

        let mut recent = self.recent.write();
        while recent.len() > max_recent {
            recent.pop_front();
        }
        Ok(())
    }

    /// Log query if it exceeds threshold
    pub fn log_if_slow(&self, execution: &QueryExecution, fingerprint: &QueryFingerprint) {
        let live = self.live.load();
        if !live.config.enabled {
            return;
        }

        if execution.duration < live.config.threshold {
            return;
        }

        let entry = SlowQueryEntry::from_execution_redacted(
            execution,
            fingerprint,
            live.config.max_query_length,
            live.expose_text,
        );

        self.log_entry_with_max(entry, live.config.max_recent_entries);
    }

    /// Whether `execution` is slow enough for the log.
    pub fn is_slow(&self, execution: &QueryExecution) -> bool {
        execution.duration >= self.live.load().config.threshold
    }

    /// Log an entry directly
    pub fn log_entry(&self, entry: SlowQueryEntry) {
        let max_recent = self.live.load().config.max_recent_entries;
        self.log_entry_with_max(entry, max_recent);
    }

    fn log_entry_with_max(&self, entry: SlowQueryEntry, max_recent_entries: usize) {
        self.logged_count.fetch_add(1, Ordering::Relaxed);

        // Add to recent entries
        {
            let mut recent = self.recent.write();
            recent.push_back(entry.clone());

            // Trim if exceeding max
            while recent.len() > max_recent_entries {
                recent.pop_front();
            }
        }

        // Write to file if configured
        if let Some(ref mut file) = self.file_writer.write().1 {
            let line = entry.format_log_line();
            if let Err(e) = writeln!(file, "{}", line) {
                tracing::warn!(error = %e, "slow-query log file write failed");
            }
        }
    }

    /// Get recent slow queries
    pub fn recent(&self, limit: usize) -> Vec<SlowQueryEntry> {
        let recent = self.recent.read();
        recent.iter().rev().take(limit).cloned().collect()
    }

    /// Get all recent entries
    pub fn all_recent(&self) -> Vec<SlowQueryEntry> {
        self.recent.read().iter().cloned().collect()
    }

    /// Every slow query logged since start (not only the ones kept).
    pub fn count(&self) -> u64 {
        self.logged_count.load(Ordering::Relaxed)
    }

    /// Get threshold
    pub fn threshold(&self) -> Duration {
        self.live.load().config.threshold
    }

    /// Clear recent entries
    pub fn clear(&self) {
        self.recent.write().clear();
    }

    /// Check if enabled
    pub fn is_enabled(&self) -> bool {
        self.live.load().config.enabled
    }
}

/// Reader for slow query log files
pub struct SlowQueryReader {
    /// Path to log file
    path: PathBuf,
}

impl SlowQueryReader {
    /// Create reader for log file
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Read all entries from file
    pub fn read_all(&self) -> std::io::Result<Vec<SlowQueryEntry>> {
        let file = File::open(&self.path)?;
        let reader = BufReader::new(file);
        let mut entries = Vec::new();

        for line in reader.lines() {
            let line = line?;
            if let Some(entry) = SlowQueryEntry::parse_log_line(&line) {
                entries.push(entry);
            }
        }

        Ok(entries)
    }

    /// Read entries within time range
    pub fn read_range(
        &self,
        start_nanos: u64,
        end_nanos: u64,
    ) -> std::io::Result<Vec<SlowQueryEntry>> {
        let all = self.read_all()?;
        Ok(all
            .into_iter()
            .filter(|e| e.timestamp_nanos >= start_nanos && e.timestamp_nanos <= end_nanos)
            .collect())
    }

    /// Read entries slower than threshold
    pub fn read_slower_than(&self, threshold: Duration) -> std::io::Result<Vec<SlowQueryEntry>> {
        let all = self.read_all()?;
        Ok(all.into_iter().filter(|e| e.duration > threshold).collect())
    }

    /// Read last N entries
    pub fn read_last(&self, n: usize) -> std::io::Result<Vec<SlowQueryEntry>> {
        let all = self.read_all()?;
        Ok(all.into_iter().rev().take(n).collect())
    }
}

fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

fn format_timestamp(nanos: u64) -> String {
    // Simple ISO 8601-like format
    let secs = nanos / 1_000_000_000;
    let ms = (nanos % 1_000_000_000) / 1_000_000;

    // Use chrono if available, otherwise basic format
    format!("{}:{:03}", secs, ms)
}

fn parse_timestamp(s: &str) -> Option<u64> {
    let parts: Vec<&str> = s.split(':').collect();
    if parts.len() >= 2 {
        let secs: u64 = parts[0].parse().ok()?;
        let ms: u64 = parts[1].parse().ok()?;
        Some(secs * 1_000_000_000 + ms * 1_000_000)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slow_query_entry_format() {
        let entry = SlowQueryEntry {
            timestamp_nanos: 1_704_067_200_000_000_000,
            duration: Duration::from_millis(1500),
            query: "SELECT * FROM users WHERE id = 1".to_string(),
            fingerprint: "select * from users where id = ?".to_string(),
            fingerprint_hash: 12345,
            user: "alice".to_string(),
            database: "mydb".to_string(),
            client_ip: "192.168.1.100".to_string(),
            node: "primary".to_string(),
            rows: 1,
            error: None,
            session_id: None,
            workflow_id: None,
        };

        let line = entry.format_log_line();
        assert!(line.contains("user=alice"));
        assert!(line.contains("db=mydb"));
        assert!(line.contains("duration=1500.000ms"));
        assert!(line.contains("status=OK"));
    }

    #[test]
    fn test_slow_query_log_enabled() {
        let config = SlowQueryConfig::default()
            .with_enabled(true)
            .with_threshold_ms(100)
            .with_max_query_length(1000)
            .with_max_recent(10);

        let log = SlowQueryLog::new(config);
        assert!(log.is_enabled());
        assert_eq!(log.threshold(), Duration::from_millis(100));
    }

    #[test]
    fn test_slow_query_log_threshold() {
        let config = SlowQueryConfig::default()
            .with_enabled(true)
            .with_threshold_ms(100)
            .with_max_query_length(1000)
            .with_max_recent(10);

        let log = SlowQueryLog::new(config);

        // Fast query - should not be logged
        let fast_exec = QueryExecution::new("SELECT 1", Duration::from_millis(50));
        let fingerprint =
            super::super::fingerprinter::QueryFingerprinter::new().fingerprint("SELECT 1");
        log.log_if_slow(&fast_exec, &fingerprint);
        assert_eq!(log.count(), 0);

        // Slow query - should be logged
        let slow_exec = QueryExecution::new("SELECT * FROM users", Duration::from_millis(150));
        let fingerprint = super::super::fingerprinter::QueryFingerprinter::new()
            .fingerprint("SELECT * FROM users");
        log.log_if_slow(&slow_exec, &fingerprint);
        assert_eq!(log.count(), 1);
    }

    #[test]
    fn test_slow_query_log_recent() {
        let config = SlowQueryConfig::default()
            .with_enabled(true)
            .with_threshold_ms(100)
            .with_max_query_length(1000)
            .with_max_recent(5);

        let log = SlowQueryLog::new(config);
        let fp = super::super::fingerprinter::QueryFingerprinter::new();

        // Log 10 slow queries
        for i in 0..10 {
            let exec = QueryExecution::new(
                format!("SELECT * FROM table_{}", i),
                Duration::from_millis(150),
            );
            let fingerprint = fp.fingerprint(&exec.query);
            log.log_if_slow(&exec, &fingerprint);
        }

        // Should only keep last 5
        let recent = log.recent(10);
        assert_eq!(recent.len(), 5);
        assert!(recent[0].query.contains("table_9")); // Most recent first
    }

    #[test]
    fn test_slow_query_entry_parse() {
        let line = "1704067200:000 user=alice db=mydb client=127.0.0.1 node=primary duration=1500.000ms rows=1 status=OK query=SELECT 1";
        let entry = SlowQueryEntry::parse_log_line(line);

        assert!(entry.is_some());
        let entry = entry.unwrap();
        assert_eq!(entry.user, "alice");
        assert_eq!(entry.database, "mydb");
        assert_eq!(entry.rows, 1);
    }

    #[test]
    fn test_query_truncation() {
        let config = SlowQueryConfig::default()
            .with_enabled(true)
            .with_threshold_ms(100)
            .with_max_query_length(20)
            .with_max_recent(10);

        let log = SlowQueryLog::new(config);
        let fp = super::super::fingerprinter::QueryFingerprinter::new();

        let long_query = "SELECT * FROM users WHERE name = 'this is a very long query'";
        let exec = QueryExecution::new(long_query, Duration::from_millis(150));
        let fingerprint = fp.fingerprint(long_query);
        log.log_if_slow(&exec, &fingerprint);

        let recent = log.recent(1);
        assert_eq!(recent.len(), 1);
        assert!(recent[0].query.len() <= 23); // 20 + "..."
        assert!(recent[0].query.ends_with("..."));
    }

    /// Truncation cuts at a character boundary: a multi-byte character
    /// straddling the limit is dropped whole (slicing at the byte index
    /// used to panic, losing the sample).
    #[test]
    fn truncation_respects_utf8_boundaries() {
        let text = "SELECT 'ééé'";
        // "SELECT '" is 8 bytes; each 'é' is two bytes (8..10, 10..12, 12..14):
        // byte 9 falls inside the first 'é' and byte 11 falls inside the second.
        assert_eq!(truncate_text(text, 9), "SELECT '...");
        assert_eq!(truncate_text(text, 11), "SELECT 'é...");
        assert_eq!(truncate_text(text, 100), text);
        let log = SlowQueryLog::open(
            SlowQueryConfig::default()
                .with_threshold_ms(0)
                .with_max_query_length(11),
            true,
        )
        .unwrap();
        let exec = QueryExecution::new(text, Duration::from_millis(1));
        let fingerprint = super::super::fingerprinter::QueryFingerprinter::new().fingerprint(text);
        log.log_if_slow(&exec, &fingerprint);
        assert_eq!(log.recent(1)[0].query, "SELECT 'é...");

        // 3-arg SemVer constructor also truncates safely at a UTF-8 boundary.
        assert_eq!(
            SlowQueryEntry::from_execution(&exec, &fingerprint, 9).query,
            "SELECT '..."
        );
        let direct = SlowQueryEntry::from_execution(&exec, &fingerprint, 11);
        assert_eq!(direct.query, "SELECT 'é...");
    }

    /// By default an entry holds the normalized form (no literal value);
    /// the raw text only with `expose_query_text`.
    #[test]
    fn literals_are_hidden_by_default() {
        let sql = "SELECT * FROM users WHERE ssn = '123-45-6789'";
        let fingerprint = super::super::fingerprinter::QueryFingerprinter::new().fingerprint(sql);
        let exec = QueryExecution::new(sql, Duration::from_secs(2));
        let config = SlowQueryConfig::default();
        let hidden = SlowQueryLog::open(config.clone(), false).unwrap();
        hidden.log_if_slow(&exec, &fingerprint);
        let entry = &hidden.recent(1)[0];
        assert!(!entry.query.contains("123-45-6789"), "{}", entry.query);
        assert_eq!(entry.query, fingerprint.normalized);
        assert!(!entry.format_log_line().contains("123-45-6789"));
        let exposed = SlowQueryLog::open(config, true).unwrap();
        exposed.log_if_slow(&exec, &fingerprint);
        assert!(exposed.recent(1)[0].query.contains("123-45-6789"));
    }

    /// The count is every slow query logged, not the ones kept.
    #[test]
    fn the_count_is_the_total() {
        let log = SlowQueryLog::open(
            SlowQueryConfig::default()
                .with_threshold_ms(0)
                .with_max_recent(2),
            false,
        )
        .unwrap();
        let fp = super::super::fingerprinter::QueryFingerprinter::new();
        for i in 0..5 {
            let sql = format!("SELECT {i}");
            log.log_if_slow(
                &QueryExecution::new(sql.clone(), Duration::from_millis(1)),
                &fp.fingerprint(&sql),
            );
        }
        assert_eq!(log.count(), 5);
        assert_eq!(log.all_recent().len(), 2);
    }

    /// A configured file gets one line per entry with private (0o600) Unix
    /// permissions; one that cannot be opened is an error from `open`.
    #[test]
    fn the_log_file_gets_each_entry_with_private_permissions() {
        let dir = crate::test_tmp::tempdir();
        let path = dir.path().join("slow.log");
        let log = SlowQueryLog::open(
            SlowQueryConfig::default()
                .with_threshold_ms(0)
                .with_log_file(&path),
            false,
        )
        .unwrap();
        let sql = "SELECT * FROM t WHERE id = 42";
        let fingerprint = super::super::fingerprinter::QueryFingerprinter::new().fingerprint(sql);
        log.log_if_slow(
            &QueryExecution::new(sql, Duration::from_millis(3)),
            &fingerprint,
        );
        let written = std::fs::read_to_string(&path).unwrap();
        assert_eq!(written.lines().count(), 1);
        assert!(
            written.contains("query=select * from t where id = ?"),
            "{written}"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "slow-query log must be owner-only (0600)");
        }
        assert!(SlowQueryLog::open(
            SlowQueryConfig::default().with_log_file(dir.path().join("missing").join("slow.log")),
            false,
        )
        .is_err());
    }
}
