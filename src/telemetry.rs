use chrono::{DateTime, Duration as ChronoDuration, Utc};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

pub const MIN_FLUSH_MINUTES: u64 = 1;
pub const MAX_FLUSH_MINUTES: u64 = 43_200; // 30 days
pub const MIN_ARCHIVE_DAYS: u64 = 1;
pub const MAX_ARCHIVE_DAYS: u64 = 3_650; // 10 years
pub const MIN_POLL_SECONDS: u64 = 5;
pub const MAX_POLL_SECONDS: u64 = 86_400; // 24 hours

/// Upper bound on distinct `model` label values across all Prometheus series. A new model label
/// above this bound collapses into `<other>`, so caller-supplied strings cannot grow memory
/// without limit between two scrapes.
pub const MAX_METRIC_MODEL_LABELS: usize = 512;
/// Upper bound on the number of live Prometheus series. New keys above this bound collapse into
/// the `<other>` model label.
pub const MAX_METRIC_SERIES: usize = 20_000;
/// A series whose backend is no longer configured is dropped after this idle period.
pub const METRIC_IDLE_RETENTION: std::time::Duration = std::time::Duration::from_secs(1_800);
/// Model label used when the label budget is exhausted.
pub const METRIC_OVERFLOW_LABEL: &str = "<other>";
/// `backend_id` and `backend_name` value for requests that never reached a backend.
pub const UNROUTED: &str = "unrouted";
/// Rows one flush batch loads. Keeps flush memory flat regardless of the backlog size.
pub const FLUSH_BATCH: usize = 2_000;
/// Rows one flush run may move. Bounds flush duration; the rest moves on the next run.
pub const MAX_FLUSH_ROWS: usize = 200_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestLogEntry {
    pub id: i64,
    pub ts: String,
    pub request_id: String,
    pub client_name: String,
    pub endpoint: String,
    pub requested_model: String,
    pub backend_id: String,
    pub backend_name: String,
    pub upstream_model: String,
    pub voice_in: Option<String>,
    pub voice_out: Option<String>,
    pub stream: bool,
    pub status: u16,
    pub ttft_ms: Option<u64>,
    pub total_ms: u64,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub error: Option<String>,
    pub has_body: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BodyCapture {
    pub request_id: String,
    pub ts: String,
    pub client_name: String,
    pub endpoint: String,
    pub requested_model: String,
    pub upstream_model: String,
    pub raw_request: String,
    pub rewritten_request: String,
    pub raw_response: String,
    pub status: u16,
    pub ttft_ms: Option<u64>,
    pub total_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditLogEntry {
    pub id: i64,
    pub ts: String,
    pub category: String,
    pub actor: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushReport {
    pub flushed_requests: usize,
    pub flushed_audits: usize,
    pub archived_files: usize,
    pub flushed_at: String,
    #[serde(default)]
    pub truncated: bool,
}

/// One Prometheus series, keyed by `(client, backend, model, endpoint, status)`. The families that
/// export no `endpoint`/`status` labels aggregate these entries at render time.
#[derive(Debug)]
struct MetricSeries {
    requests: u64,
    dur_sum: u64,
    dur_n: u64,
    ttft_sum: u64,
    ttft_n: u64,
    prompt: u64,
    completion: u64,
    last_seen: std::time::Instant,
}

type MetricKey = (String, String, String, String, u16);

#[derive(Default)]
struct MetricsState {
    series: HashMap<MetricKey, MetricSeries>,
    model_labels: HashSet<String>,
    backend_up: HashMap<(String, String), i64>,
    model_context: HashMap<(String, String), i64>,
}

enum WriterCmd {
    RecordRequest(Box<RequestLogEntry>, Option<Box<BodyCapture>>),
    RecordAudit {
        ts: String,
        category: String,
        actor: String,
        message: String,
    },
    SyncBarrier(mpsc::Sender<()>),
}

#[derive(Clone)]
pub struct TelemetryStore {
    scratch_conn: Arc<Mutex<Connection>>,
    writer_tx: SyncSender<WriterCmd>,
    flush_lock: Arc<Mutex<()>>,
    log_dir: PathBuf,
    archive_dir: PathBuf,
    live_tx: broadcast::Sender<BodyCapture>,
    metrics: Arc<Mutex<MetricsState>>,
    owu_sync_ok: Arc<AtomicU64>,
    owu_sync_err: Arc<AtomicU64>,
    last_flush_unix: Arc<AtomicI64>,
    dropped_writes: Arc<AtomicU64>,
    /// SQLite write failures. `SQLITE_FULL` on a full `/scratch` tmpfs is the common cause.
    failed_writes: Arc<AtomicU64>,
    /// Bytes held by `body_captures`, tracked so byte-budget eviction stays cheap per request.
    body_bytes: Arc<AtomicI64>,
}

impl TelemetryStore {
    pub fn open(
        scratch_dir: &Path,
        log_dir: &Path,
        archive_dir: &Path,
        scratch_max_bodies: usize,
        scratch_max_body_bytes: usize,
    ) -> Result<Self, String> {
        let db_path = scratch_dir.join("telemetry.db");
        let conn =
            Connection::open(&db_path).map_err(|e| format!("open scratch telemetry db: {e}"))?;
        // page_size and auto_vacuum MUST be set before WAL mode initializes page 1 on disk,
        // otherwise SQLite silently ignores auto_vacuum on newly created databases.
        conn.execute_batch(
            "
            PRAGMA page_size = 4096;
            PRAGMA auto_vacuum = INCREMENTAL;
            PRAGMA journal_mode = WAL;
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
            ",
        )
        .map_err(|e| format!("init telemetry schema: {e}"))?;

        // A scratch database created by an older build has no `backend_name` or `bytes` column.
        // `CREATE TABLE IF NOT EXISTS` never adds columns, so add them here.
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

        // Migrate pre-existing telemetry.db files created with auto_vacuum = NONE (0).
        let auto_vac: i64 = conn
            .query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))
            .unwrap_or(0);
        if auto_vac != 2 {
            let _ = conn.execute_batch("PRAGMA auto_vacuum = INCREMENTAL; VACUUM;");
        }

        let scratch_conn = Arc::new(Mutex::new(conn));
        let (writer_tx, writer_rx) = mpsc::sync_channel::<WriterCmd>(4096);
        let writer_conn = scratch_conn.clone();
        let max_bodies = scratch_max_bodies.max(1) as i64;
        // The real floor lives in `Config::from_env` (1..=4096 MiB). Tests use small budgets.
        let max_body_bytes = scratch_max_body_bytes.max(1) as i64;
        let failed_writes = Arc::new(AtomicU64::new(0));
        let body_bytes = Arc::new(AtomicI64::new(0));

        // Resume the byte budget after a restart: `/scratch` can survive a process crash.
        let stored_bytes = scratch_conn
            .lock()
            .ok()
            .and_then(|c| {
                c.query_row(
                    "SELECT IFNULL(SUM(bytes), 0) FROM body_captures",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .ok()
            })
            .unwrap_or(0);
        body_bytes.store(stored_bytes.max(0), Ordering::Relaxed);
        let writer_body_bytes = body_bytes.clone();
        let writer_failed_writes = failed_writes.clone();

        let (live_tx, _) = broadcast::channel(256);
        // The writer publishes to the Inspector only after the row commits, so the Inspector
        // never shows a capture that scratch SQLite did not store.
        let writer_live_tx = live_tx.clone();

        std::thread::Builder::new()
            .name("uem-telemetry-writer".into())
            .spawn(move || {
                while let Ok(cmd) = writer_rx.recv() {
                    match cmd {
                        WriterCmd::RecordRequest(entry, body) => {
                            let written = match writer_conn.lock() {
                                Ok(conn) => write_request_row(
                                    &conn,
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
                            Ok(conn) => {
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
            log_dir: log_dir.to_path_buf(),
            archive_dir: archive_dir.to_path_buf(),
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

    pub fn set_backend_gauge(&self, backend_name: &str, kind: &str, up: bool) {
        if let Ok(mut m) = self.metrics.lock() {
            m.backend_up.insert(
                (backend_name.to_string(), kind.to_string()),
                if up { 1 } else { 0 },
            );
        }
    }

    pub fn set_model_context_gauge(&self, backend_name: &str, model: &str, ctx: i64) {
        if let Ok(mut m) = self.metrics.lock() {
            m.model_context
                .insert((backend_name.to_string(), model.to_string()), ctx);
        }
    }

    /// Removes stale Prometheus state: gauges for deleted backends or unloaded models, plus request
    /// series whose backend is gone and that saw no traffic inside `METRIC_IDLE_RETENTION`.
    pub fn prune_metrics(
        &self,
        live_backends: &HashSet<(String, String)>,
        live_models: &HashSet<(String, String)>,
        live_backend_names: &HashSet<String>,
    ) {
        if let Ok(mut m) = self.metrics.lock() {
            m.backend_up.retain(|k, _| live_backends.contains(k));
            m.model_context.retain(|k, _| live_models.contains(k));
            m.series.retain(|k, s| {
                live_backend_names.contains(&k.1) || s.last_seen.elapsed() < METRIC_IDLE_RETENTION
            });
            m.model_labels = m.series.keys().map(|k| k.2.clone()).collect();
        }
    }

    pub fn inc_owu_sync(&self, ok: bool) {
        if ok {
            self.owu_sync_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.owu_sync_err.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn list_recent_requests(&self, limit: usize, client: Option<&str>) -> Vec<RequestLogEntry> {
        self.drain_pending_writes();
        let Ok(conn) = self.scratch_conn.lock() else {
            return vec![];
        };
        let sql = if client.is_some() {
            "SELECT id, ts, request_id, client_name, endpoint, requested_model, backend_id, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, backend_name
             FROM request_logs WHERE client_name = ?1 ORDER BY id DESC LIMIT ?2"
        } else {
            "SELECT id, ts, request_id, client_name, endpoint, requested_model, backend_id, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, backend_name
             FROM request_logs ORDER BY id DESC LIMIT ?1"
        };
        let Ok(mut stmt) = conn.prepare(sql) else {
            return vec![];
        };
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<RequestLogEntry> {
            Ok(RequestLogEntry {
                id: r.get(0)?,
                ts: r.get(1)?,
                request_id: r.get(2)?,
                client_name: r.get(3)?,
                endpoint: r.get(4)?,
                requested_model: r.get(5)?,
                backend_id: r.get(6)?,
                upstream_model: r.get(7)?,
                voice_in: r.get(8)?,
                voice_out: r.get(9)?,
                stream: r.get::<_, i64>(10)? != 0,
                status: r.get::<_, i64>(11)? as u16,
                ttft_ms: r.get::<_, Option<i64>>(12)?.map(|v| v as u64),
                total_ms: r.get::<_, i64>(13)? as u64,
                prompt_tokens: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
                completion_tokens: r.get::<_, Option<i64>>(15)?.map(|v| v as u64),
                error: r.get(16)?,
                has_body: r.get::<_, i64>(17)? != 0,
                backend_name: r.get(18)?,
            })
        };
        if let Some(c) = client {
            stmt.query_map(params![c, limit as i64], map_row)
                .map(|rows| rows.filter_map(Result::ok).collect())
                .unwrap_or_default()
        } else {
            stmt.query_map(params![limit as i64], map_row)
                .map(|rows| rows.filter_map(Result::ok).collect())
                .unwrap_or_default()
        }
    }

    pub fn get_body_capture(&self, request_id: &str) -> Option<BodyCapture> {
        self.drain_pending_writes();
        let conn = self.scratch_conn.lock().ok()?;
        conn.query_row(
            "SELECT request_id, ts, client_name, endpoint, requested_model, upstream_model, raw_request, rewritten_request, raw_response, status, ttft_ms, total_ms
             FROM body_captures WHERE request_id = ?1",
            params![request_id],
            |r| {
                Ok(BodyCapture {
                    request_id: r.get(0)?,
                    ts: r.get(1)?,
                    client_name: r.get(2)?,
                    endpoint: r.get(3)?,
                    requested_model: r.get(4)?,
                    upstream_model: r.get(5)?,
                    raw_request: r.get(6)?,
                    rewritten_request: r.get(7)?,
                    raw_response: r.get(8)?,
                    status: r.get::<_, i64>(9)? as u16,
                    ttft_ms: r.get::<_, Option<i64>>(10)?.map(|v| v as u64),
                    total_ms: r.get::<_, i64>(11)? as u64,
                })
            },
        )
        .ok()
    }

    pub fn list_recent_audits(&self, limit: usize) -> Vec<AuditLogEntry> {
        self.drain_pending_writes();
        let Ok(conn) = self.scratch_conn.lock() else {
            return vec![];
        };
        let Ok(mut stmt) = conn.prepare(
            "SELECT id, ts, category, actor, message FROM audit_logs ORDER BY id DESC LIMIT ?1",
        ) else {
            return vec![];
        };
        stmt.query_map(params![limit as i64], |r| {
            Ok(AuditLogEntry {
                id: r.get(0)?,
                ts: r.get(1)?,
                category: r.get(2)?,
                actor: r.get(3)?,
                message: r.get(4)?,
            })
        })
        .map(|rows| rows.filter_map(Result::ok).collect())
        .unwrap_or_default()
    }

    /// Serialized (mutex-guarded) flush from /scratch/telemetry.db to date-bucketed JSONL
    /// files in `log_dir`, then atomic streaming zstd-compression of files older than `archive_after_days`.
    pub fn flush_and_archive(&self, archive_after_days: u64) -> Result<FlushReport, String> {
        let _guard = self
            .flush_lock
            .lock()
            .map_err(|_| "flush lock poisoned".to_string())?;
        self.drain_pending_writes();

        let now = Utc::now();
        let fallback_day = now.format("%Y-%m-%d").to_string();
        std::fs::create_dir_all(&self.log_dir).map_err(|e| e.to_string())?;
        std::fs::create_dir_all(&self.archive_dir).map_err(|e| e.to_string())?;

        // Keyset batches: one batch loads at most FLUSH_BATCH rows, one run moves at most
        // MAX_FLUSH_ROWS rows. Memory and run time stay flat regardless of the backlog size.
        let mut flushed_requests = 0usize;
        let mut truncated = false;
        let mut cursor: i64 = 0;
        loop {
            let reqs: Vec<RequestLogEntry> = {
                let conn = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let mut rstmt = conn
                    .prepare(
                        "SELECT id, ts, request_id, client_name, endpoint, requested_model, backend_id, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, backend_name
                         FROM request_logs WHERE flushed = 0 AND id > ?1 ORDER BY id ASC LIMIT ?2",
                    )
                    .map_err(|e| e.to_string())?;
                let rows: Vec<RequestLogEntry> = rstmt
                    .query_map(params![cursor, FLUSH_BATCH as i64], |r| {
                        Ok(RequestLogEntry {
                            id: r.get(0)?,
                            ts: r.get(1)?,
                            request_id: r.get(2)?,
                            client_name: r.get(3)?,
                            endpoint: r.get(4)?,
                            requested_model: r.get(5)?,
                            backend_id: r.get(6)?,
                            upstream_model: r.get(7)?,
                            voice_in: r.get(8)?,
                            voice_out: r.get(9)?,
                            stream: r.get::<_, i64>(10)? != 0,
                            status: r.get::<_, i64>(11)? as u16,
                            ttft_ms: r.get::<_, Option<i64>>(12)?.map(|v| v as u64),
                            total_ms: r.get::<_, i64>(13)? as u64,
                            prompt_tokens: r.get::<_, Option<i64>>(14)?.map(|v| v as u64),
                            completion_tokens: r.get::<_, Option<i64>>(15)?.map(|v| v as u64),
                            error: r.get(16)?,
                            has_body: r.get::<_, i64>(17)? != 0,
                            backend_name: r.get(18)?,
                        })
                    })
                    .map_err(|e| e.to_string())?
                    .filter_map(Result::ok)
                    .collect();
                rows
            };
            let Some(last_id) = reqs.last().map(|r| r.id) else {
                break;
            };
            cursor = last_id;
            flushed_requests += reqs.len();

            let mut by_day: BTreeMap<String, Vec<&RequestLogEntry>> = BTreeMap::new();
            for r in &reqs {
                let day = date_bucket(&r.ts, &fallback_day);
                by_day.entry(day).or_default().push(r);
            }
            for (day, rows) in by_day {
                let p = self.log_dir.join(format!("requests-{day}.jsonl"));
                let mut f = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&p)
                    .map_err(|e| e.to_string())?;
                for r in &rows {
                    if let Ok(line) = serde_json::to_string(r) {
                        writeln!(f, "{line}").map_err(|e| e.to_string())?;
                    }
                }
                f.sync_data().map_err(|e| e.to_string())?;
                // Mark flushed only after the day file is on disk. A crash in between replays the
                // batch, so archive readers dedupe on `request_id`.
                let conn = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
                for r in &rows {
                    tx.execute(
                        "UPDATE request_logs SET flushed = 1 WHERE id = ?1",
                        params![r.id],
                    )
                    .map_err(|e| e.to_string())?;
                }
                tx.commit().map_err(|e| e.to_string())?;
            }
            if flushed_requests >= MAX_FLUSH_ROWS {
                truncated = true;
                break;
            }
        }
        let mut deleted_any = false;
        if flushed_requests > 0 {
            if let Ok(conn) = self.scratch_conn.lock() {
                if conn
                    .execute(
                        "DELETE FROM request_logs WHERE flushed = 1 AND id <= (
                            SELECT id FROM request_logs ORDER BY id DESC LIMIT 1 OFFSET 10000
                         )",
                        [],
                    )
                    .unwrap_or(0)
                    > 0
                {
                    deleted_any = true;
                }
            }
        }

        let mut flushed_audits = 0usize;
        let mut cursor: i64 = 0;
        loop {
            let audits: Vec<AuditLogEntry> = {
                let conn = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let mut astmt = conn
                    .prepare("SELECT id, ts, category, actor, message FROM audit_logs WHERE flushed = 0 AND id > ?1 ORDER BY id ASC LIMIT ?2")
                    .map_err(|e| e.to_string())?;
                let rows: Vec<AuditLogEntry> = astmt
                    .query_map(params![cursor, FLUSH_BATCH as i64], |r| {
                        Ok(AuditLogEntry {
                            id: r.get(0)?,
                            ts: r.get(1)?,
                            category: r.get(2)?,
                            actor: r.get(3)?,
                            message: r.get(4)?,
                        })
                    })
                    .map_err(|e| e.to_string())?
                    .filter_map(Result::ok)
                    .collect();
                rows
            };
            let Some(last_id) = audits.last().map(|a| a.id) else {
                break;
            };
            cursor = last_id;
            flushed_audits += audits.len();

            let mut by_day: BTreeMap<String, Vec<&AuditLogEntry>> = BTreeMap::new();
            for a in &audits {
                let day = date_bucket(&a.ts, &fallback_day);
                by_day.entry(day).or_default().push(a);
            }
            for (day, rows) in by_day {
                let p = self.log_dir.join(format!("audit-{day}.jsonl"));
                let mut f = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&p)
                    .map_err(|e| e.to_string())?;
                for a in &rows {
                    if let Ok(line) = serde_json::to_string(a) {
                        writeln!(f, "{line}").map_err(|e| e.to_string())?;
                    }
                }
                f.sync_data().map_err(|e| e.to_string())?;
                let conn = self
                    .scratch_conn
                    .lock()
                    .map_err(|_| "scratch db lock poisoned".to_string())?;
                let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
                for a in &rows {
                    tx.execute(
                        "UPDATE audit_logs SET flushed = 1 WHERE id = ?1",
                        params![a.id],
                    )
                    .map_err(|e| e.to_string())?;
                }
                tx.commit().map_err(|e| e.to_string())?;
            }
            if flushed_audits >= MAX_FLUSH_ROWS {
                truncated = true;
                break;
            }
        }
        if flushed_audits > 0 {
            if let Ok(conn) = self.scratch_conn.lock() {
                if conn
                    .execute(
                        "DELETE FROM audit_logs WHERE flushed = 1 AND id <= (
                            SELECT id FROM audit_logs ORDER BY id DESC LIMIT 1 OFFSET 5000
                         )",
                        [],
                    )
                    .unwrap_or(0)
                    > 0
                {
                    deleted_any = true;
                }
            }
        }
        if deleted_any {
            if let Ok(conn) = self.scratch_conn.lock() {
                let _ = conn.execute_batch(
                    "PRAGMA incremental_vacuum; PRAGMA wal_checkpoint(TRUNCATE);",
                );
            }
        }

        // Atomic streaming zstd compression for .jsonl files older than archive_after_days
        let safe_days = archive_after_days.clamp(MIN_ARCHIVE_DAYS, MAX_ARCHIVE_DAYS);
        let cutoff = now
            - ChronoDuration::try_days(safe_days as i64)
                .unwrap_or_else(|| ChronoDuration::days(30));
        let mut archived_files = 0usize;
        if let Ok(entries) = std::fs::read_dir(&self.log_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("jsonl") {
                    continue;
                }
                let Ok(meta) = entry.metadata() else { continue };
                let Ok(modified) = meta.modified() else { continue };
                let mod_dt: DateTime<Utc> = modified.into();
                if mod_dt < cutoff {
                    if let Some(fname) = path.file_name().and_then(|s| s.to_str()) {
                        let out_path = unique_archive_path(&self.archive_dir, fname, now.timestamp());
                        if compress_file_streaming_atomic(&path, &out_path).is_ok()
                            && std::fs::remove_file(&path).is_ok()
                        {
                            archived_files += 1;
                        }
                    }
                }
            }
        }

        self.last_flush_unix.store(now.timestamp(), Ordering::Relaxed);
        Ok(FlushReport {
            flushed_requests,
            flushed_audits,
            archived_files,
            flushed_at: now.to_rfc3339(),
            truncated,
        })
    }

    pub fn render_prometheus(&self) -> String {
        let Ok(m) = self.metrics.lock() else {
            return String::new();
        };
        let mut out = String::with_capacity(4096);

        out.push_str("# HELP uem_requests_total Total inference requests handled by UEM\n");
        out.push_str("# TYPE uem_requests_total counter\n");
        let mut prompt_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut completion_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut dur_sum_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut dur_n_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut ttft_sum_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut ttft_n_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        for ((client, backend, model, endpoint, status), s) in &m.series {
            out.push_str(&format!(
                "uem_requests_total{{client=\"{}\",backend=\"{}\",model=\"{}\",endpoint=\"{}\",status=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), esc(endpoint), status, s.requests
            ));
            let k = (client.as_str(), backend.as_str(), model.as_str());
            *prompt_tot.entry(k).or_insert(0) += s.prompt;
            *completion_tot.entry(k).or_insert(0) += s.completion;
            *dur_sum_tot.entry(k).or_insert(0) += s.dur_sum;
            *dur_n_tot.entry(k).or_insert(0) += s.dur_n;
            *ttft_sum_tot.entry(k).or_insert(0) += s.ttft_sum;
            *ttft_n_tot.entry(k).or_insert(0) += s.ttft_n;
        }

        out.push_str("# HELP uem_tokens_total Total tokens processed\n");
        out.push_str("# TYPE uem_tokens_total counter\n");
        for ((client, backend, model), val) in &prompt_tot {
            if *val == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_tokens_total{{client=\"{}\",backend=\"{}\",model=\"{}\",type=\"prompt\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }
        for ((client, backend, model), val) in &completion_tot {
            if *val == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_tokens_total{{client=\"{}\",backend=\"{}\",model=\"{}\",type=\"completion\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_request_duration_ms_sum Sum of request durations in ms\n");
        out.push_str("# TYPE uem_request_duration_ms_sum counter\n");
        for ((client, backend, model), val) in &dur_sum_tot {
            out.push_str(&format!(
                "uem_request_duration_ms_sum{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }
        out.push_str("# HELP uem_request_duration_ms_count Count of timed requests\n");
        out.push_str("# TYPE uem_request_duration_ms_count counter\n");
        for ((client, backend, model), val) in &dur_n_tot {
            out.push_str(&format!(
                "uem_request_duration_ms_count{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_ttft_ms_sum Sum of TTFT in ms (streaming responses only)\n");
        out.push_str("# TYPE uem_ttft_ms_sum counter\n");
        for (k @ (client, backend, model), val) in &ttft_sum_tot {
            if ttft_n_tot.get(k).copied().unwrap_or(0) == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_ttft_ms_sum{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }
        out.push_str("# HELP uem_ttft_ms_count Count of TTFT observations (streaming only)\n");
        out.push_str("# TYPE uem_ttft_ms_count counter\n");
        for ((client, backend, model), val) in &ttft_n_tot {
            if *val == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_ttft_ms_count{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_backend_up Backend reachability (1=up, 0=down)\n");
        out.push_str("# TYPE uem_backend_up gauge\n");
        for ((backend, kind), val) in &m.backend_up {
            out.push_str(&format!(
                "uem_backend_up{{backend=\"{}\",kind=\"{}\"}} {}\n",
                esc(backend), esc(kind), val
            ));
        }

        out.push_str("# HELP uem_model_context_tokens Detected context window per model\n");
        out.push_str("# TYPE uem_model_context_tokens gauge\n");
        for ((backend, model), val) in &m.model_context {
            out.push_str(&format!(
                "uem_model_context_tokens{{backend=\"{}\",model=\"{}\"}} {}\n",
                esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_owu_sync_total Open WebUI sync outcomes\n");
        out.push_str("# TYPE uem_owu_sync_total counter\n");
        out.push_str(&format!(
            "uem_owu_sync_total{{status=\"ok\"}} {}\n",
            self.owu_sync_ok.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "uem_owu_sync_total{{status=\"error\"}} {}\n",
            self.owu_sync_err.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP uem_scratch_flush_last_timestamp_seconds Unix timestamp of last scratch flush\n");
        out.push_str("# TYPE uem_scratch_flush_last_timestamp_seconds gauge\n");
        out.push_str(&format!(
            "uem_scratch_flush_last_timestamp_seconds {}\n",
            self.last_flush_unix.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP uem_telemetry_dropped_writes_total Dropped async scratch writes when queue is full\n");
        out.push_str("# TYPE uem_telemetry_dropped_writes_total counter\n");
        out.push_str(&format!(
            "uem_telemetry_dropped_writes_total {}\n",
            self.dropped_writes.load(Ordering::Relaxed)
        ));
        out.push_str("# HELP uem_telemetry_failed_writes_total Scratch SQLite writes rejected after queueing\n");
        out.push_str("# TYPE uem_telemetry_failed_writes_total counter\n");
        out.push_str(&format!(
            "uem_telemetry_failed_writes_total {}\n",
            self.failed_writes.load(Ordering::Relaxed)
        ));
        out.push_str("# HELP uem_scratch_body_bytes Bytes of captured bodies held in scratch SQLite\n");
        out.push_str("# TYPE uem_scratch_body_bytes gauge\n");
        out.push_str(&format!(
            "uem_scratch_body_bytes {}\n",
            self.body_bytes.load(Ordering::Relaxed)
        ));

        out
    }
}

/// At most one `tracing::error!` line per 60 seconds for telemetry write failures.
static LAST_WRITE_ERROR_SEC: AtomicI64 = AtomicI64::new(0);

/// Counts a telemetry write failure and logs it with a rate limit. Every failure is counted, so a
/// full `/scratch` is visible in `/metrics` even when the log stays quiet.
fn note_write_failure(counter: &AtomicU64, what: &str, err: &str) {
    counter.fetch_add(1, Ordering::Relaxed);
    let now = Utc::now().timestamp();
    let last = LAST_WRITE_ERROR_SEC.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= 60
        && LAST_WRITE_ERROR_SEC
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tracing::error!("{what} failed: {err}");
    }
}

/// Deletes every captured body with `id <= cutoff`, marks those request rows body-less, and
/// returns the freed byte count so the caller can update `body_bytes` after `tx.commit()`.
fn free_bodies_upto(conn: &Connection, cutoff: i64) -> Result<i64, String> {
    let freed = conn
        .query_row(
            "SELECT IFNULL(SUM(bytes), 0) FROM body_captures WHERE id <= ?1",
            params![cutoff],
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0);
    if let Err(e) = conn.execute(
        "UPDATE request_logs SET has_body = 0 WHERE request_id IN (
            SELECT request_id FROM body_captures WHERE id <= ?1
         )",
        params![cutoff],
    ) {
        return Err(format!("mark evicted bodies: {e}"));
    }
    if let Err(e) = conn.execute("DELETE FROM body_captures WHERE id <= ?1", params![cutoff]) {
        return Err(format!("delete evicted bodies: {e}"));
    }
    Ok(freed.max(0))
}

/// Deletes the smallest prefix of the oldest captured bodies that brings the byte budget back into
/// range. At most 256 rows are inspected per call. Returns `Ok(None)` when nothing is left to delete.
fn evict_oldest_bodies(
    conn: &Connection,
    held: i64,
    max_body_bytes: i64,
) -> Result<Option<i64>, String> {
    let rows: Vec<(i64, i64)> = {
        let mut stmt = match conn.prepare("SELECT id, bytes FROM body_captures ORDER BY id ASC LIMIT 256")
        {
            Ok(s) => s,
            Err(e) => return Err(format!("select oldest bodies: {e}")),
        };
        let fetched = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)));
        let rows: Vec<(i64, i64)> = match fetched {
            Ok(rows) => rows.filter_map(Result::ok).collect(),
            Err(e) => return Err(format!("read oldest bodies: {e}")),
        };
        rows
    };
    let mut freed = 0i64;
    let mut cutoff = 0i64;
    for (id, bytes) in rows {
        freed += bytes.max(0);
        cutoff = id;
        if held - freed <= max_body_bytes {
            break;
        }
    }
    if cutoff <= 0 {
        return Ok(None);
    }
    let deleted = free_bodies_upto(conn, cutoff)?;
    Ok(Some(deleted))
}

/// Writes one request row and its captured body, if any, in one transaction. Enforces both scratch
/// budgets: the number of stored bodies and their total bytes. Returns the database error text so
/// the caller can count the failure instead of dropping it.
fn write_request_row(
    conn: &Connection,
    entry: &RequestLogEntry,
    body: Option<&BodyCapture>,
    max_bodies: i64,
    max_body_bytes: i64,
    body_bytes: &AtomicI64,
) -> Result<(), String> {
    let Ok(tx) = conn.unchecked_transaction() else {
        return Err("could not begin scratch transaction".to_string());
    };
    if let Err(e) = tx.execute(
        "INSERT OR REPLACE INTO request_logs
         (ts, request_id, client_name, endpoint, requested_model, backend_id, backend_name, upstream_model, voice_in, voice_out, stream, status, ttft_ms, total_ms, prompt_tokens, completion_tokens, error, has_body, flushed)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, 0)",
        params![
            entry.ts,
            entry.request_id,
            entry.client_name,
            entry.endpoint,
            entry.requested_model,
            entry.backend_id,
            entry.backend_name,
            entry.upstream_model,
            entry.voice_in,
            entry.voice_out,
            entry.stream as i64,
            entry.status as i64,
            entry.ttft_ms.map(|v| v as i64),
            entry.total_ms as i64,
            entry.prompt_tokens.map(|v| v as i64),
            entry.completion_tokens.map(|v| v as i64),
            entry.error,
            body.is_some() as i64,
        ],
    ) {
        return Err(format!("insert request_logs: {e}"));
    }

    let mut evicted = false;
    let mut pending_delta: i64 = 0;
    if let Some(b) = body {
        let row_bytes = (b.raw_request.len() + b.rewritten_request.len() + b.raw_response.len())
            as i64;
        // A repeated write for the same `request_id` replaces the old row. Remove its bytes first
        // so the budget does not drift upward.
        let prior = tx
            .query_row(
                "SELECT bytes FROM body_captures WHERE request_id = ?1",
                params![b.request_id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0);
        if let Err(e) = tx.execute(
            "INSERT OR REPLACE INTO body_captures
             (request_id, ts, client_name, endpoint, requested_model, upstream_model, raw_request, rewritten_request, raw_response, status, ttft_ms, total_ms, bytes)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                b.request_id,
                b.ts,
                b.client_name,
                b.endpoint,
                b.requested_model,
                b.upstream_model,
                b.raw_request,
                b.rewritten_request,
                b.raw_response,
                b.status as i64,
                b.ttft_ms.map(|v| v as i64),
                b.total_ms as i64,
                row_bytes,
            ],
        ) {
            return Err(format!("insert body_captures: {e}"));
        }
        pending_delta += row_bytes - prior;

        // Count eviction: keep the newest `max_bodies` rows. Indexed O(log N) cutoff.
        if let Ok(cutoff_id) = tx.query_row(
            "SELECT id FROM body_captures ORDER BY id DESC LIMIT 1 OFFSET ?1",
            params![max_bodies],
            |r| r.get::<_, i64>(0),
        ) {
            pending_delta -= free_bodies_upto(&tx, cutoff_id)?;
            evicted = true;
        }
        // Byte eviction: drop the oldest bodies until the byte budget holds. The round cap keeps
        // one write from blocking the writer thread for long after a restart at a high budget.
        let mut rounds = 0;
        while body_bytes.load(Ordering::Relaxed) + pending_delta > max_body_bytes && rounds < 64 {
            rounds += 1;
            let held = body_bytes.load(Ordering::Relaxed) + pending_delta;
            match evict_oldest_bodies(&tx, held, max_body_bytes)? {
                Some(freed) => {
                    pending_delta -= freed;
                    evicted = true;
                }
                None => break,
            }
        }
    }

    if let Err(e) = tx.commit() {
        return Err(format!("commit scratch write: {e}"));
    }
    if pending_delta != 0 {
        body_bytes.fetch_add(pending_delta, Ordering::Relaxed);
    }
    if evicted {
        // Return freed pages to the operating system. Not valid inside a transaction.
        let _ = conn.execute_batch("PRAGMA incremental_vacuum;");
    }
    Ok(())
}

fn date_bucket(ts: &str, fallback: &str) -> String {
    if ts.len() >= 10 && ts.as_bytes()[4] == b'-' && ts.as_bytes()[7] == b'-' {
        ts[..10].to_string()
    } else {
        fallback.to_string()
    }
}

fn unique_archive_path(archive_dir: &Path, fname: &str, now_unix: i64) -> PathBuf {
    let base = archive_dir.join(format!("{fname}.zst"));
    if !base.exists() {
        return base;
    }
    let stem = fname.strip_suffix(".jsonl").unwrap_or(fname);
    let mut candidate = archive_dir.join(format!("{stem}-{now_unix}.jsonl.zst"));
    let mut n = 1u32;
    while candidate.exists() {
        candidate = archive_dir.join(format!("{stem}-{now_unix}-{n}.jsonl.zst"));
        n += 1;
    }
    candidate
}

fn compress_file_streaming_atomic(src: &Path, dst: &Path) -> std::io::Result<()> {
    let tmp = dst.with_extension("zst.tmp");
    let res = (|| -> std::io::Result<()> {
        let mut input = File::open(src)?;
        let output = File::create(&tmp)?;
        let mut encoder = zstd::stream::Encoder::new(output, 3)?;
        std::io::copy(&mut input, &mut encoder)?;
        let file = encoder.finish()?;
        file.sync_all()?;
        std::fs::rename(&tmp, dst)?;
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

fn esc(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

#[cfg(test)]
mod tests {
    use super::*;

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
            .and_then(|c| {
                c.query_row("SELECT COUNT(*) FROM request_logs", [], |r| r.get::<_, i64>(0))
                    .ok()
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
            .query_row("PRAGMA auto_vacuum;", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, 2, "telemetry.db must use INCREMENTAL auto_vacuum (2)");
        let _ = std::fs::remove_dir_all(&base);
    }
}
