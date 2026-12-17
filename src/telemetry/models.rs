use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::mpsc;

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
pub(super) struct MetricSeries {
    pub(super) requests: u64,
    pub(super) dur_sum: u64,
    pub(super) dur_n: u64,
    pub(super) ttft_sum: u64,
    pub(super) ttft_n: u64,
    pub(super) prompt: u64,
    pub(super) completion: u64,
    pub(super) last_seen: std::time::Instant,
}

type MetricKey = (String, String, String, String, u16);

#[derive(Default)]
pub(super) struct MetricsState {
    pub(super) series: HashMap<MetricKey, MetricSeries>,
    pub(super) model_labels: HashSet<String>,
    pub(super) backend_up: HashMap<(String, String), i64>,
    pub(super) model_context: HashMap<(String, String), i64>,
}

pub(super) enum WriterCmd {
    RecordRequest(Box<RequestLogEntry>, Option<Box<BodyCapture>>),
    RecordAudit {
        ts: String,
        category: String,
        actor: String,
        message: String,
    },
    SyncBarrier(mpsc::Sender<()>),
}
