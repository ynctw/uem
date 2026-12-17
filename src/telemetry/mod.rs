//! Three-tier RAM-first telemetry: async SQLite scratch store, in-memory Prometheus metrics,
//! batched JSONL flusher, and streaming zstd archiver.

mod flush;
mod metrics;
mod models;
mod scratch;

pub use models::{
    BodyCapture, FlushReport, RequestLogEntry, MAX_ARCHIVE_DAYS, MAX_FLUSH_MINUTES,
    MAX_METRIC_MODEL_LABELS, MAX_METRIC_SERIES, MAX_POLL_SECONDS, METRIC_OVERFLOW_LABEL,
    MIN_ARCHIVE_DAYS, MIN_FLUSH_MINUTES, MIN_POLL_SECONDS, UNROUTED,
};
#[cfg(test)]
use models::FLUSH_BATCH;

use models::{MetricSeries, MetricsState, WriterCmd};
use scratch::{note_write_failure, write_request_row};
use chrono::Utc;
use rusqlite::{params, Connection};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{mpsc, Arc, Mutex};
use tokio::sync::broadcast;

#[derive(Clone, Debug)]
pub(super) struct ActiveStoragePaths {
    pub scratch_dir: PathBuf,
    pub log_dir: PathBuf,
    pub archive_dir: PathBuf,
    pub use_delete_journal: bool,
}

#[derive(Clone)]
pub struct TelemetryStore {
    scratch_conn: Arc<Mutex<Option<Connection>>>,
    writer_tx: SyncSender<WriterCmd>,
    flush_lock: Arc<Mutex<()>>,
    storage_paths: Arc<Mutex<Option<ActiveStoragePaths>>>,
    logging_enabled: Arc<AtomicBool>,
    live_tx: broadcast::Sender<BodyCapture>,
    metrics: Arc<Mutex<MetricsState>>,
    owu_sync_ok: Arc<AtomicU64>,
    owu_sync_err: Arc<AtomicU64>,
    last_flush_unix: Arc<AtomicI64>,
    dropped_writes: Arc<AtomicU64>,
    /// SQLite write failures. `SQLITE_FULL` on a full scratch store is the common cause.
    failed_writes: Arc<AtomicU64>,
    /// Bytes held by `body_captures`, tracked so byte-budget eviction stays cheap per request.
    body_bytes: Arc<AtomicI64>,
}

fn open_scratch_connection(scratch_dir: &Path, use_delete_journal: bool) -> Result<(Connection, i64), String> {
    std::fs::create_dir_all(scratch_dir).map_err(|e| format!("create scratch dir: {e}"))?;
    let db_path = scratch_dir.join("telemetry.db");
    let conn =
        Connection::open(&db_path).map_err(|e| format!("open scratch telemetry db: {e}"))?;
    let journal_mode = if use_delete_journal { "DELETE" } else { "WAL" };
    // page_size and auto_vacuum MUST be set before journal_mode initializes page 1 on disk.
    conn.execute_batch(&format!(
        "
        PRAGMA page_size = 4096;
        PRAGMA auto_vacuum = INCREMENTAL;
        PRAGMA journal_mode = {journal_mode};
        PRAGMA synchronous = NORMAL;
        PRAGMA busy_timeout = 5000;

        CREATE TABLE IF NOT EXISTS request_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            request_id TEXT NOT NULL UNIQUE,
            client_name TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            requested_model TEXT NOT NULL,
            backend_id TEXT NOT NULL,
            backend_name TEXT NOT NULL DEFAULT '',
            upstream_model TEXT NOT NULL,
            voice_in TEXT,
            voice_out TEXT,
            stream INTEGER NOT NULL,
            status INTEGER NOT NULL,
            ttft_ms INTEGER,
            total_ms INTEGER NOT NULL,
            prompt_tokens INTEGER,
            completion_tokens INTEGER,
            error TEXT,
            has_body INTEGER NOT NULL DEFAULT 0,
            flushed INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_req_flushed ON request_logs(flushed, id);
        CREATE INDEX IF NOT EXISTS idx_req_client ON request_logs(client_name, id DESC);

        CREATE TABLE IF NOT EXISTS body_captures (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            request_id TEXT NOT NULL UNIQUE,
            ts TEXT NOT NULL,
            client_name TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            requested_model TEXT NOT NULL,
            upstream_model TEXT NOT NULL,
            raw_request TEXT NOT NULL,
            rewritten_request TEXT NOT NULL,
            raw_response TEXT NOT NULL,
            status INTEGER NOT NULL,
            ttft_ms INTEGER,
            total_ms INTEGER NOT NULL,
            bytes INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS audit_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            category TEXT NOT NULL,
            actor TEXT NOT NULL,
            message TEXT NOT NULL,
            flushed INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS idx_audit_flushed ON audit_logs(flushed, id);
        "
    ))
    .map_err(|e| format!("init telemetry schema: {e}"))?;

    for (table, column, decl) in [
        ("request_logs", "backend_name", "TEXT NOT NULL DEFAULT ''"),
        ("body_captures", "bytes", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        let present = conn
            .query_row(
                &format!(
                    "SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name = '{column}'"
                ),
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            > 0;
        if !present {
            conn.execute_batch(&format!("ALTER TABLE {table} ADD COLUMN {column} {decl};"))
                .map_err(|e| format!("add {table}.{column}: {e}"))?;
        }
    }

    let auto_vac: i64 = conn
        .query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))
        .unwrap_or(0);
    if auto_vac != 2 {
        let _ = conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;");
    }

    let stored_bytes: i64 = conn
        .query_row(
            "SELECT IFNULL(SUM(bytes), 0) FROM body_captures",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0);
    Ok((conn, stored_bytes))
}

impl TelemetryStore {
    /// Creates a telemetry store with disk logging and scratch persistence disabled.
    /// In-memory Prometheus metrics remain active; scratch/log files are only opened after
    /// `configure_storage` succeeds.
    pub fn open_disabled(
        scratch_max_bodies: usize,
        scratch_max_body_bytes: usize,
    ) -> Result<Self, String> {
        let scratch_conn: Arc<Mutex<Option<Connection>>> = Arc::new(Mutex::new(None));
        let (writer_tx, writer_rx) = mpsc::sync_channel::<WriterCmd>(4096);
        let writer_conn = scratch_conn.clone();
        let max_bodies = scratch_max_bodies.max(1) as i64;
        let max_body_bytes = scratch_max_body_bytes.max(1) as i64;
        let failed_writes = Arc::new(AtomicU64::new(0));
        let body_bytes = Arc::new(AtomicI64::new(0));
        let writer_body_bytes = body_bytes.clone();
        let writer_failed_writes = failed_writes.clone();

        let (live_tx, _) = broadcast::channel(256);
        let writer_live_tx = live_tx.clone();

        std::thread::Builder::new()
            .name("uem-telemetry-writer".into())
            .spawn(move || {
                while let Ok(cmd) = writer_rx.recv() {
                    match cmd {
                        WriterCmd::RecordRequest(entry, body) => {
                            let written = match writer_conn.lock() {
                                Ok(guard) => match guard.as_ref() {
                                    Some(conn) => write_request_row(
                                        conn,
                                        &entry,
                                        body.as_deref(),
                                        max_bodies,
                                        max_body_bytes,
                                        &writer_body_bytes,
                                    )
                                    .map_err(|e| {
                                        note_write_failure(
                                            &writer_failed_writes,
                                            "telemetry: request row write",
                                            &e,
                                        );
                                    }),
                                    None => Err(()),
                                },
                                Err(_) => {
                                    note_write_failure(
                                        &writer_failed_writes,
                                        "telemetry: scratch mutex poisoned",
                                        "lock poisoned",
                                    );
                                    Err(())
                                }
                            };
                            if written.is_ok() {
                                if let Some(b) = body {
                                    let _ = writer_live_tx.send(*b);
                                }
                            }
                        }
                        WriterCmd::RecordAudit {
                            ts,
                            category,
                            actor,
                            message,
                        } => match writer_conn.lock() {
                            Ok(guard) => {
                                if let Some(conn) = guard.as_ref() {
                                    if let Err(e) = conn.execute(
                                        "INSERT INTO audit_logs (ts, category, actor, message, flushed) VALUES (?1, ?2, ?3, ?4, 0)",
                                        params![ts, category, actor, message],
                                    ) {
                                        note_write_failure(
                                            &writer_failed_writes,
                                            "telemetry: audit row write",
                                            &e.to_string(),
                                        );
                                    }
                                }
                            }
                            Err(_) => {
                                note_write_failure(
                                    &writer_failed_writes,
                                    "telemetry: scratch mutex poisoned",
                                    "lock poisoned",
                                );
                            }
                        },
                        WriterCmd::SyncBarrier(ack) => {
                            let _ = ack.send(());
                        }
                    }
                }
            })
            .map_err(|e| format!("spawn telemetry writer thread: {e}"))?;

        Ok(Self {
            scratch_conn,
            writer_tx,
            flush_lock: Arc::new(Mutex::new(())),
            storage_paths: Arc::new(Mutex::new(None)),
            logging_enabled: Arc::new(AtomicBool::new(false)),
            live_tx,
            metrics: Arc::new(Mutex::new(MetricsState::default())),
            owu_sync_ok: Arc::new(AtomicU64::new(0)),
            owu_sync_err: Arc::new(AtomicU64::new(0)),
            last_flush_unix: Arc::new(AtomicI64::new(0)),
            dropped_writes: Arc::new(AtomicU64::new(0)),
            failed_writes,
            body_bytes,
        })
    }

    #[cfg(test)]
    pub fn open(
        scratch_dir: &Path,
        log_dir: &Path,
        archive_dir: &Path,
        scratch_max_bodies: usize,
        scratch_max_body_bytes: usize,
    ) -> Result<Self, String> {
        let store = Self::open_disabled(scratch_max_bodies, scratch_max_body_bytes)?;
        store.configure_storage(scratch_dir, log_dir, archive_dir, false)?;
        Ok(store)
    }

    pub fn configure_storage(
        &self,
        scratch_dir: &Path,
        log_dir: &Path,
        archive_dir: &Path,
        use_delete_journal: bool,
    ) -> Result<(), String> {
        let _guard = self
            .flush_lock
            .lock()
            .map_err(|_| "flush lock poisoned".to_string())?;
        // Pause new writes and close any prior SQLite handle before opening the target DB,
        // avoiding double-open SQLITE_BUSY on SMB and body_bytes races with the writer thread.
        self.logging_enabled.store(false, Ordering::Release);
        self.drain_pending_writes();
        {
            let mut sc = self
                .scratch_conn
                .lock()
                .map_err(|_| "scratch mutex poisoned".to_string())?;
            let _ = sc.take();
        }
        {
            let mut sp = self
                .storage_paths
                .lock()
                .map_err(|_| "storage paths mutex poisoned".to_string())?;
            *sp = None;
        }
        self.body_bytes.store(0, Ordering::Relaxed);

        std::fs::create_dir_all(log_dir).map_err(|e| format!("create log dir: {e}"))?;
        std::fs::create_dir_all(archive_dir).map_err(|e| format!("create archive dir: {e}"))?;
        let (conn, stored_bytes) = open_scratch_connection(scratch_dir, use_delete_journal)?;
        {
            let mut sc = self
                .scratch_conn
                .lock()
                .map_err(|_| "scratch mutex poisoned".to_string())?;
            *sc = Some(conn);
            self.body_bytes.store(stored_bytes, Ordering::Relaxed);
        }
        {
            let mut sp = self
                .storage_paths
                .lock()
                .map_err(|_| "storage paths mutex poisoned".to_string())?;
            *sp = Some(ActiveStoragePaths {
                scratch_dir: scratch_dir.to_path_buf(),
                log_dir: log_dir.to_path_buf(),
                archive_dir: archive_dir.to_path_buf(),
                use_delete_journal,
            });
        }
        self.logging_enabled.store(true, Ordering::Release);
        Ok(())
    }

    pub fn disable_storage(&self) {
        self.logging_enabled.store(false, Ordering::Release);
        let _guard = self.flush_lock.lock();
        // Re-assert false inside flush_lock so a racing configure_storage cannot leave
        // logging_enabled=true with scratch_conn=None.
        self.logging_enabled.store(false, Ordering::Release);
        self.drain_pending_writes();
        if let Ok(mut sc) = self.scratch_conn.lock() {
            let _ = sc.take();
        }
        if let Ok(mut sp) = self.storage_paths.lock() {
            *sp = None;
        }
        self.body_bytes.store(0, Ordering::Relaxed);
    }

    pub fn is_logging_enabled(&self) -> bool {
        self.logging_enabled.load(Ordering::Acquire)
    }

    pub fn active_paths(&self) -> Option<(PathBuf, PathBuf, PathBuf)> {
        self.storage_paths.lock().ok().and_then(|g| {
            g.as_ref()
                .map(|p| (p.scratch_dir.clone(), p.log_dir.clone(), p.archive_dir.clone()))
        })
    }

    pub fn subscribe_live(&self) -> broadcast::Receiver<BodyCapture> {
        self.live_tx.subscribe()
    }

    /// Waits for all queued async telemetry writes to commit to scratch SQLite.
    pub fn drain_pending_writes(&self) {
        let (tx, rx) = mpsc::channel();
        if self.writer_tx.send(WriterCmd::SyncBarrier(tx)).is_ok() {
            let _ = rx.recv_timeout(std::time::Duration::from_secs(5));
        }
    }

    pub fn record_request(&self, entry: &RequestLogEntry, body: Option<BodyCapture>) {
        let mut metric_model = if entry.endpoint == "/v1/videos/generations/{id}" {
            "<video_status>".to_string()
        } else if entry.backend_name == UNROUTED {
            "<unrouted>".to_string()
        } else {
            entry.requested_model.clone()
        };
        if let Ok(mut m) = self.metrics.lock() {
            let mut key = (
                entry.client_name.clone(),
                entry.backend_name.clone(),
                metric_model.clone(),
                entry.endpoint.clone(),
                entry.status,
            );
            if !m.series.contains_key(&key) {
                let label_is_new = !m.model_labels.contains(&metric_model);
                if (label_is_new && m.model_labels.len() >= MAX_METRIC_MODEL_LABELS)
                    || m.series.len() >= MAX_METRIC_SERIES
                {
                    metric_model = METRIC_OVERFLOW_LABEL.to_string();
                    key.2 = metric_model.clone();
                }
                m.model_labels.insert(metric_model);
            }
            let s = m.series.entry(key).or_insert_with(|| MetricSeries {
                requests: 0,
                dur_sum: 0,
                dur_n: 0,
                ttft_sum: 0,
                ttft_n: 0,
                prompt: 0,
                completion: 0,
                last_seen: std::time::Instant::now(),
            });
            s.requests += 1;
            s.dur_sum += entry.total_ms;
            s.dur_n += 1;
            if let Some(ttft) = entry.ttft_ms {
                s.ttft_sum += ttft;
                s.ttft_n += 1;
            }
            if let Some(pt) = entry.prompt_tokens {
                s.prompt += pt;
            }
            if let Some(ct) = entry.completion_tokens {
                s.completion += ct;
            }
            s.last_seen = std::time::Instant::now();
        }

        if !self.is_logging_enabled() {
            return;
        }
        // The Inspector learns about this capture from the writer thread, after the row commits.
        if self
            .writer_tx
            .try_send(WriterCmd::RecordRequest(Box::new(entry.clone()), body.map(Box::new)))
            .is_err()
        {
            self.dropped_writes.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_audit(&self, category: &str, actor: &str, message: &str) {
        if !self.is_logging_enabled() {
            return;
        }
        let ts = Utc::now().to_rfc3339();
        if self
            .writer_tx
            .try_send(WriterCmd::RecordAudit {
                ts,
                category: category.to_string(),
                actor: actor.to_string(),
                message: message.to_string(),
            })
            .is_err()
        {
            self.dropped_writes.fetch_add(1, Ordering::Relaxed);
        }
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use super::flush::unique_archive_path;
    use std::collections::HashSet;

    #[test]
    fn scratch_flush_and_prometheus_work() {
        let base = std::env::temp_dir().join(format!("uem-test-{}", uuid::Uuid::new_v4()));
        let scratch = base.join("scratch");
        let logs = base.join("logs");
        let archive = base.join("archive");
        std::fs::create_dir_all(&scratch).unwrap();
        let store = TelemetryStore::open(&scratch, &logs, &archive, 10, 4 * 1024 * 1024).unwrap();

        let entry = RequestLogEntry {
            id: 0,
            ts: "2026-12-08T23:59:59Z".into(),
            request_id: "req-1".into(),
            client_name: "owu".into(),
            endpoint: "/v1/chat/completions".into(),
            requested_model: "flash-next".into(),
            backend_id: "11111111-1111-1111-1111-111111111111".into(),
            backend_name: "basalt-5090".into(),
            upstream_model: "Qwen3.8-Flash-Next-Q6_K".into(),
            voice_in: None,
            voice_out: None,
            stream: true,
            status: 200,
            ttft_ms: Some(42),
            total_ms: 500,
            prompt_tokens: Some(128),
            completion_tokens: Some(64),
            error: None,
            has_body: false,
        };
        store.record_request(&entry, None);
        store.set_backend_gauge("basalt-5090", "basalt", true);
        store.set_model_context_gauge("basalt-5090", "Qwen3.8-Flash-Next-Q6_K", 262144);

        let rep = store.flush_and_archive(30).unwrap();
        assert_eq!(
            store.failed_writes.load(Ordering::Relaxed),
            0,
            "scratch writes rejected: {}",
            scratch_row_count(&store)
        );
        assert_eq!(
            rep.flushed_requests,
            1,
            "request_logs rows: {}",
            scratch_row_count(&store)
        );
        assert!(logs.join("requests-2026-12-08.jsonl").exists());

        // Extreme archive_after_days must never panic or wrap
        let rep2 = store.flush_and_archive(u64::MAX).unwrap();
        assert_eq!(rep2.archived_files, 0);

        let prom = store.render_prometheus();
        assert!(prom.contains("uem_requests_total"));
        assert!(prom.contains("uem_model_context_tokens"));
        assert!(prom.contains("262144"));

        let _ = std::fs::remove_dir_all(&base);
    }

    fn entry_for(model: &str, status: u16, ttft: Option<u64>) -> RequestLogEntry {
        RequestLogEntry {
            id: 0,
            ts: "2026-12-09T00:00:00Z".into(),
            request_id: uuid::Uuid::new_v4().to_string(),
            client_name: "owu".into(),
            endpoint: "/v1/chat/completions".into(),
            requested_model: model.into(),
            backend_id: "11111111-1111-1111-1111-111111111111".into(),
            backend_name: "basalt-5090".into(),
            upstream_model: model.into(),
            voice_in: None,
            voice_out: None,
            stream: ttft.is_some(),
            status,
            ttft_ms: ttft,
            total_ms: 10,
            prompt_tokens: None,
            completion_tokens: None,
            error: if status >= 400 {
                Some(format!("HTTP {status}"))
            } else {
                None
            },
            has_body: false,
        }
    }

    fn temp_store(tag: &str) -> (TelemetryStore, std::path::PathBuf) {
        temp_store_with_budget(tag, 10, 4 * 1024 * 1024)
    }

    fn temp_store_with_budget(
        tag: &str,
        max_bodies: usize,
        max_body_bytes: usize,
    ) -> (TelemetryStore, std::path::PathBuf) {
        let base = std::env::temp_dir().join(format!("uem-{tag}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(base.join("scratch")).unwrap();
        let store = TelemetryStore::open(
            &base.join("scratch"),
            &base.join("logs"),
            &base.join("archive"),
            max_bodies,
            max_body_bytes,
        )
        .unwrap();
        (store, base)
    }

    fn capture_for(entry: &RequestLogEntry, response: &str) -> BodyCapture {
        BodyCapture {
            request_id: entry.request_id.clone(),
            ts: entry.ts.clone(),
            client_name: entry.client_name.clone(),
            endpoint: entry.endpoint.clone(),
            requested_model: entry.requested_model.clone(),
            upstream_model: entry.upstream_model.clone(),
            raw_request: String::new(),
            rewritten_request: String::new(),
            raw_response: response.to_string(),
            status: entry.status,
            ttft_ms: entry.ttft_ms,
            total_ms: entry.total_ms,
        }
    }

    /// Row count in `request_logs`, for a failure message that names the real cause.
    fn scratch_row_count(store: &TelemetryStore) -> i64 {
        store
            .scratch_conn
            .lock()
            .ok()
            .and_then(|g| {
                g.as_ref()
                    .and_then(|c| c.query_row("SELECT COUNT(*) FROM request_logs", [], |r| r.get::<_, i64>(0)).ok())
            })
            .unwrap_or(-1)
    }

    /// The byte budget must hold on its own: oversized captures go, newest first, before the file
    /// system returns `SQLITE_FULL`.
    #[test]
    fn scratch_byte_budget_evicts_oldest_captures() {
        let budget: i64 = 64 * 1024;
        let (store, base) = temp_store_with_budget("bytes", 1000, budget as usize);
        let payload = "x".repeat(20 * 1024);
        let mut ids: Vec<String> = Vec::new();
        for _ in 0..6 {
            let entry = entry_for("alpha", 200, Some(5));
            ids.push(entry.request_id.clone());
            store.record_request(&entry, Some(capture_for(&entry, &payload)));
        }
        store.drain_pending_writes();

        let held = store.body_bytes.load(Ordering::Relaxed);
        assert_eq!(
            store.failed_writes.load(Ordering::Relaxed),
            0,
            "scratch writes rejected, held {held} bytes"
        );
        assert!(held > 0, "budgeted store holds nothing");
        assert!(
            held <= budget,
            "held {held} bytes over a {budget} byte budget"
        );
        assert!(store.get_body_capture(&ids[0]).is_none(), "oldest survived");
        assert!(
            store.get_body_capture(&ids[5]).is_some(),
            "newest was evicted"
        );
        store.flush_and_archive(30).unwrap();
        let rows = store.list_recent_requests(50, None);
        assert_eq!(rows.len(), 6, "one request row per call");
        let with_body = rows.iter().filter(|r| r.has_body).count();
        assert_eq!(
            with_body,
            (held / (payload.len() as i64)) as usize,
            "has_body flags did not follow eviction"
        );
        assert!(store
            .render_prometheus()
            .contains("uem_scratch_body_bytes"));
        let _ = std::fs::remove_dir_all(&base);
    }

    /// A scratch write the database rejects is counted and exported, never dropped in silence.
    #[test]
    fn rejected_scratch_writes_are_counted() {
        let (store, base) = temp_store("failed-writes");
        let schemaless = rusqlite::Connection::open_in_memory().unwrap();
        let entry = entry_for("alpha", 200, Some(5));
        let res = write_request_row(
            &schemaless,
            &entry,
            None,
            10,
            1024 * 1024,
            &AtomicI64::new(0),
        );
        assert!(res.is_err(), "a schema-less database must reject the write");
        let err = res.unwrap_err();
        note_write_failure(
            &store.failed_writes,
            "telemetry: request row write",
            &err,
        );
        assert_eq!(store.failed_writes.load(Ordering::Relaxed), 1);
        assert!(store
            .render_prometheus()
            .contains("uem_telemetry_failed_writes_total 1"));
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Flush walks a backlog larger than one batch and marks every row flushed.
    #[test]
    fn flush_walks_backlogs_larger_than_one_batch() {
        let (store, base) = temp_store("chunked-flush");
        let n = FLUSH_BATCH + 250;
        for _ in 0..n {
            store.record_request(&entry_for("alpha", 200, Some(5)), None);
        }
        store.drain_pending_writes();

        let rep = store.flush_and_archive(30).unwrap();
        assert_eq!(
            rep.flushed_requests,
            n,
            "request_logs rows: {}, failed writes: {}",
            scratch_row_count(&store),
            store.failed_writes.load(Ordering::Relaxed)
        );
        let again = store.flush_and_archive(30).unwrap();
        assert_eq!(again.flushed_requests, 0);
        let log = base.join("logs").join("requests-2026-12-09.jsonl");
        let lines = std::fs::read_to_string(&log).unwrap();
        assert_eq!(lines.lines().count(), n);
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Caller-supplied model strings must not grow the Prometheus label space without limit.
    #[test]
    fn metric_model_labels_are_capped_and_overflow_collapses() {
        let (store, base) = temp_store("cardinality");
        for i in 0..(MAX_METRIC_MODEL_LABELS + 400) {
            store.record_request(&entry_for(&format!("model-{i}"), 200, Some(5)), None);
        }
        let prom = store.render_prometheus();
        let lines = prom
            .lines()
            .filter(|l| l.starts_with("uem_requests_total{"))
            .count();
        assert!(
            lines <= MAX_METRIC_MODEL_LABELS + 8,
            "rendered {lines} request series"
        );
        assert!(prom.contains("model=\"<other>\""), "overflow label missing");
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Zero-ms TTFT must still emit `uem_ttft_ms_sum`, and `uem_requests_total` must carry HELP/TYPE.
    #[test]
    fn zero_ttft_emits_sum_and_requests_header_present() {
        let (store, base) = temp_store("zero-ttft");
        store.record_request(&entry_for("alpha", 200, Some(0)), None);
        let prom = store.render_prometheus();
        assert!(prom.contains("# HELP uem_requests_total "), "{prom}");
        assert!(prom.contains("# TYPE uem_requests_total counter"), "{prom}");
        assert!(prom.contains("uem_ttft_ms_count{"), "{prom}");
        assert!(prom.contains("uem_ttft_ms_sum{"), "{prom}");
        let _ = std::fs::remove_dir_all(&base);
    }

    /// A non-streaming row carries no TTFT, so the TTFT families stay empty.
    #[test]
    fn rows_without_ttft_emit_no_ttft_series() {
        let (store, base) = temp_store("ttft");
        store.record_request(&entry_for("alpha", 200, None), None);
        let prom = store.render_prometheus();
        assert!(prom.contains("uem_request_duration_ms_count{"));
        assert!(!prom.contains("uem_ttft_ms_count{"), "{prom}");
        let _ = std::fs::remove_dir_all(&base);
    }

    /// Pruning keeps series of configured backends and fresh series of removed ones.
    #[test]
    fn prune_keeps_fresh_series_and_configured_backends() {
        let (store, base) = temp_store("prune");
        store.record_request(&entry_for("alpha", 200, Some(5)), None);
        let empty = HashSet::new();
        store.prune_metrics(
            &empty,
            &empty,
            &HashSet::from(["basalt-5090".to_string()]),
        );
        assert!(store.render_prometheus().contains("uem_requests_total{"));
        store.prune_metrics(&empty, &empty, &HashSet::new());
        assert!(
            store.render_prometheus().contains("uem_requests_total{"),
            "a fresh series must survive one idle prune cycle"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn unique_archive_avoids_overwrite() {
        let base = std::env::temp_dir().join(format!("uem-arch-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let p1 = unique_archive_path(&base, "requests-2026-01-01.jsonl", 1700000000);
        assert!(p1.ends_with("requests-2026-01-01.jsonl.zst"));
        std::fs::write(&p1, b"existing").unwrap();
        let p2 = unique_archive_path(&base, "requests-2026-01-01.jsonl", 1700000000);
        assert_ne!(p1, p2);
        assert!(p2.ends_with("requests-2026-01-01-1700000000.jsonl.zst"));
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn auto_vacuum_is_incremental_on_open() {
        let (store, base) = temp_store("autovac");
        let mode: i64 = store
            .scratch_conn
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, 2, "telemetry.db must use INCREMENTAL auto_vacuum (2)");
        let _ = std::fs::remove_dir_all(&base);
    }
}
