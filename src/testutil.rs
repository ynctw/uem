//! Test-only helpers: an in-process mock OpenAI upstream, a booted `AppState`, and router-level
//! request helpers. This module compiles only for `cargo test` / `cargo clippy --all-targets`.

#![allow(dead_code)]
#![allow(clippy::type_complexity)]

use crate::config::RuntimeConfig;
use crate::db::{ClientModelExposure, ClientProfile, ConfigDb, ModelAlias, VoiceAlias};
use crate::proxy::{AppState, DeterministicRouteResolver};
use crate::telemetry::TelemetryStore;
use crate::traits::{NoopInterceptor, RouteResolver, TrafficInterceptor};
use axum::body::{to_bytes, Body};
use axum::extract::State;
use axum::http::request::Parts;
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, Semaphore};

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

/// What a mock upstream answers with, for every path it receives.
#[derive(Clone)]
pub enum MockBody {
    Json(String),
    Raw {
        content_type: &'static str,
        bytes: Vec<u8>,
    },
    /// Server-sent events, one item per chunk, with an optional gap between chunks.
    Sse { chunks: Vec<String>, gap_ms: u64 },
    /// Answers with SSE headers at once, then sends nothing. A live stream that stays open.
    Quiet,
    /// Accepts the request, records it, and never answers. Models a wedged backend.
    Hang,
}

/// Shared mock state: request log in, response body out.
pub struct MockState {
    hits: AtomicUsize,
    status: AtomicU16,
    /// Artificial answer delay, so a test can overlap two callers.
    delay_ms: AtomicU64,
    body: Mutex<MockBody>,
    last_path: Mutex<String>,
    last_method: Mutex<String>,
    last_body: Mutex<Vec<u8>>,
    last_auth: Mutex<Option<String>>,
    last_content_type: Mutex<Option<String>>,
    last_headers: Mutex<Vec<(String, String)>>,
    cancelled: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
}

/// Set on drop when the response stream never completed, i.e. the caller went away mid-stream.
struct CancelFlag {
    cancelled: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
}

impl Drop for CancelFlag {
    fn drop(&mut self) {
        if !self.finished.load(Ordering::Relaxed) {
            self.cancelled.store(true, Ordering::Relaxed);
        }
    }
}

fn sse_stream(
    chunks: Vec<String>,
    gap_ms: u64,
    cancelled: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let flag = CancelFlag {
        cancelled,
        finished: finished.clone(),
    };
    futures_util::stream::unfold((0usize, chunks, gap_ms, Some(flag), finished), |(mut i, chunks, gap_ms, flag, finished)| async move {
        if i >= chunks.len() {
            finished.store(true, Ordering::Relaxed);
            drop(flag);
            return None;
        }
        if gap_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(gap_ms)).await;
        }
        let out = Bytes::from(chunks[i].clone());
        i += 1;
        Some((Ok(out), (i, chunks, gap_ms, flag, finished)))
    })
}

/// A stream that sends nothing and ends only when the server drops it. Dropping it before it
/// finished marks the response cancelled, like a client hang-up mid-stream.
fn quiet_stream(
    cancelled: Arc<AtomicBool>,
    finished: Arc<AtomicBool>,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    let flag = CancelFlag {
        cancelled,
        finished,
    };
    futures_util::stream::unfold(flag, |flag| async move {
        std::future::pending::<()>().await;
        drop(flag);
        None::<(Result<Bytes, std::io::Error>, CancelFlag)>
    })
}

async fn mock_handle(
    State(st): State<Arc<MockState>>,
    parts: Parts,
    raw: Bytes,
) -> Response {
    st.hits.fetch_add(1, Ordering::Relaxed);
    *st.last_path.lock().unwrap() = parts.uri.path().to_string();
    *st.last_method.lock().unwrap() = parts.method.as_str().to_string();
    *st.last_body.lock().unwrap() = raw.to_vec();
    *st.last_auth.lock().unwrap() = parts
        .headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    *st.last_content_type.lock().unwrap() = parts
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    *st.last_headers.lock().unwrap() = parts
        .headers
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
        .collect();

    let status = StatusCode::from_u16(st.status.load(Ordering::Relaxed)).unwrap_or(StatusCode::OK);
    let delay_ms = st.delay_ms.load(Ordering::Relaxed);
    if delay_ms > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
    }
    let body = st.body.lock().unwrap().clone();
    match body {
        MockBody::Json(s) => (
            status,
            [(header::CONTENT_TYPE, "application/json")],
            s,
        )
            .into_response(),
        MockBody::Raw { content_type, bytes } => Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, content_type)
            .body(Body::from(bytes))
            .unwrap(),
        MockBody::Sse { chunks, gap_ms } => Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::from_stream(sse_stream(
                chunks,
                gap_ms,
                st.cancelled.clone(),
                st.finished.clone(),
            )))
            .unwrap(),
        MockBody::Quiet => Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::from_stream(quiet_stream(
                st.cancelled.clone(),
                st.finished.clone(),
            )))
            .unwrap(),
        MockBody::Hang => {
            std::future::pending::<()>().await;
            unreachable!("pending never returns")
        }
    }
}

/// A mock OpenAI-compatible upstream on an ephemeral loopback port.
pub struct MockUpstream {
    pub base_url: String,
    pub state: Arc<MockState>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for MockUpstream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl MockUpstream {
    pub async fn start(body: MockBody) -> Self {
        Self::start_with_status(200, body).await
    }

    pub async fn start_with_status(status: u16, body: MockBody) -> Self {
        let st = Arc::new(MockState {
            hits: AtomicUsize::new(0),
            status: AtomicU16::new(status),
            delay_ms: AtomicU64::new(0),
            body: Mutex::new(body),
            last_path: Mutex::new(String::new()),
            last_method: Mutex::new(String::new()),
            last_body: Mutex::new(Vec::new()),
            last_auth: Mutex::new(None),
            last_content_type: Mutex::new(None),
            last_headers: Mutex::new(Vec::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
            finished: Arc::new(AtomicBool::new(false)),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().fallback(mock_handle).with_state(st.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            base_url,
            state: st,
            task,
        }
    }

    pub fn hits(&self) -> usize {
        self.state.hits.load(Ordering::Relaxed)
    }

    pub fn set_status(&self, status: u16) {
        self.state.status.store(status, Ordering::Relaxed);
    }

    /// Makes every later answer arrive `delay_ms` after the request.
    pub fn set_delay_ms(&self, delay_ms: u64) {
        self.state.delay_ms.store(delay_ms, Ordering::Relaxed);
    }

    pub fn set_body(&self, body: MockBody) {
        *self.state.body.lock().unwrap() = body;
    }

    pub fn last_path(&self) -> String {
        self.state.last_path.lock().unwrap().clone()
    }

    pub fn last_method(&self) -> String {
        self.state.last_method.lock().unwrap().clone()
    }

    pub fn last_body_text(&self) -> String {
        String::from_utf8_lossy(&self.state.last_body.lock().unwrap()).to_string()
    }

    pub fn last_body_json(&self) -> Value {
        serde_json::from_str(&self.last_body_text()).unwrap_or(Value::Null)
    }

    pub fn last_auth(&self) -> Option<String> {
        self.state.last_auth.lock().unwrap().clone()
    }

    pub fn last_content_type(&self) -> Option<String> {
        self.state.last_content_type.lock().unwrap().clone()
    }

    pub fn last_header(&self, name: &str) -> Option<String> {
        self.state
            .last_headers
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }

    pub fn was_cancelled(&self) -> bool {
        self.state.cancelled.load(Ordering::Relaxed)
    }

    pub fn reset(&self) {
        self.state.hits.store(0, Ordering::Relaxed);
        self.state.cancelled.store(false, Ordering::Relaxed);
        self.state.finished.store(false, Ordering::Relaxed);
        *self.state.last_body.lock().unwrap() = Vec::new();
        *self.state.last_path.lock().unwrap() = String::new();
    }
}

/// The default chat completion answer every test backend serves.
pub fn chat_completion_json(model: &str, content: &str) -> String {
    json!({
        "id": "cmpl-test",
        "object": "chat.completion",
        "model": model,
        "choices": [{
            "index": 0,
            "message": { "role": "assistant", "content": content },
            "finish_reason": "stop"
        }],
        "usage": { "prompt_tokens": 3, "completion_tokens": 5, "total_tokens": 8 }
    })
    .to_string()
}

pub fn sse_usage_chunks() -> Vec<String> {
    vec![
        "data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n\n".to_string(),
        "data: {\"choices\":[{\"delta\":{\"content\":\"llo\"}}]}\n\n".to_string(),
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":7}}\n\n"
            .to_string(),
        "data: [DONE]\n\n".to_string(),
    ]
}

/// One isolated UEM instance: temp directories, config.db, scratch telemetry, and a mock backend.
pub struct TestEnv {
    pub dir: PathBuf,
    pub db: ConfigDb,
    pub telemetry: TelemetryStore,
    pub state: Arc<AppState>,
    pub mock: MockUpstream,
    pub backend_id: String,
    pub client_id: String,
    pub client_key: String,
    pub admin_key: String,
}

fn default_params_list() -> Vec<String> {
    vec![
        "temperature".to_string(),
        "top_p".to_string(),
        "max_tokens".to_string(),
        "stop".to_string(),
        "seed".to_string(),
    ]
}

impl TestEnv {
    pub async fn new() -> Self {
        let mock = MockUpstream::start(MockBody::Json(chat_completion_json("alpha", "ok"))).await;
        Self::from_mock(mock).await
    }

    /// Same as [`TestEnv::new`] but `/metrics` requires this bearer token.
    pub async fn new_with_metrics_token(token: &str) -> Self {
        let mut env = Self::new().await;
        env.set_metrics_token(Some(token.to_string()));
        env
    }

    /// Replaces the metrics token in the booted config. AppState is immutable behind an `Arc`,
    /// so this builds a fresh AppState that shares every other resource.
    pub fn set_metrics_token(&mut self, token: Option<String>) {
        let old = self.state.clone();
        let mut cfg = old.config.clone();
        cfg.metrics_bearer_token = token;
        self.state = Arc::new(AppState {
            config: cfg,
            db: old.db.clone(),
            telemetry: old.telemetry.clone(),
            modules: old.modules.clone(),
            http: old.http.clone(),
            router: old.router.clone(),
            interceptor: old.interceptor.clone(),
            settings_notify: old.settings_notify.clone(),
            storage_lock: old.storage_lock.clone(),
            login_semaphore: old.login_semaphore.clone(),
            login_limit: old.login_limit.clone(),
            inflight_streams: old.inflight_streams.clone(),
            inflight_notify: old.inflight_notify.clone(),
            stream_slots: old.stream_slots.clone(),
            multipart_slots: old.multipart_slots.clone(),
            draining: old.draining.clone(),
            nonstream_timeout: old.nonstream_timeout,
        });
    }

    async fn from_mock(mock: MockUpstream) -> Self {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("uem-test-{}-{seq}", std::process::id()));
        for sub in ["data", "scratch", "logs", "archive"] {
            std::fs::create_dir_all(dir.join(sub)).unwrap();
        }

        let db = ConfigDb::open(&dir.join("data").join("config.db")).unwrap();
        db.ensure_bootstrap("admin", Some("test-admin-password"), 720, 30, 30)
            .unwrap();
        let telemetry = TelemetryStore::open(
            &dir.join("scratch"),
            &dir.join("logs"),
            &dir.join("archive"),
            50,
            2 * 1024 * 1024,
        )
        .unwrap();
        let http = crate::tls::build_http_client(None::<&Path>, None).unwrap();

        let backend = db
            .upsert_backend(
                None,
                "mock-a".to_string(),
                "llamacpp".to_string(),
                mock.base_url.clone(),
                None,
                false,
                true,
                vec![],
            )
            .unwrap();
        let client = db
            .upsert_client(ClientProfile {
                id: String::new(),
                name: "restricted".to_string(),
                description: Some("test client".to_string()),
                allow_all_models: false,
                capture_bodies: false,
                default_params: json!({}),
                enabled: true,
                created_at: String::new(),
            })
            .unwrap();
        db.upsert_client_exposure(ClientModelExposure {
            id: String::new(),
            client_id: client.id.clone(),
            model_name: "alpha".to_string(),
            backend_id: Some(backend.id.clone()),
            upstream_model: Some("alpha".to_string()),
            input_modalities: vec!["text".to_string()],
            output_modalities: vec!["text".to_string()],
            supported_parameters: default_params_list(),
            context_override: Some(4096),
            param_overrides: json!({}),
            enabled: true,
        })
        .unwrap();
        db.reload_snapshot().unwrap();

        let (_, client_key) = db
            .create_api_key("t-client".to_string(), "client".to_string(), Some(client.id.clone()))
            .unwrap();
        let (_, admin_key) = db
            .create_api_key("t-admin".to_string(), "admin".to_string(), None)
            .unwrap();

        let router: Arc<dyn RouteResolver> =
            Arc::new(DeterministicRouteResolver { db: db.clone() });
        let interceptor: Arc<dyn TrafficInterceptor> = Arc::new(NoopInterceptor);
        let cfg = RuntimeConfig::for_test(&dir);
        let login_limit = Arc::new(crate::admin_api::LoginRateLimit::new(cfg.login_rate_per_min));
        let state = Arc::new(AppState {
            config: cfg,
            db: db.clone(),
            telemetry: telemetry.clone(),
            modules: crate::modules::ModuleStore::new(dir.join("modules")),
            http,
            router,
            interceptor,
            settings_notify: Arc::new(Notify::new()),
            storage_lock: Arc::new(tokio::sync::Mutex::new(())),
            login_semaphore: Arc::new(Semaphore::new(4)),
            login_limit,
            inflight_streams: Arc::new(AtomicUsize::new(0)),
            inflight_notify: Arc::new(Notify::new()),
            stream_slots: Arc::new(Semaphore::new(32)),
            multipart_slots: Arc::new(Semaphore::new(16)),
            draining: Arc::new(AtomicBool::new(false)),
            nonstream_timeout: None,
        });

        Self {
            dir,
            db,
            telemetry,
            state,
            mock,
            backend_id: backend.id,
            client_id: client.id,
            client_key,
            admin_key,
        }
    }

    /// Returns a new AppState that shares every resource but uses the given interceptor.
    pub fn state_with_interceptor(
        &self,
        interceptor: Arc<dyn TrafficInterceptor>,
    ) -> Arc<AppState> {
        let old = self.state.clone();
        Arc::new(AppState {
            config: old.config.clone(),
            db: old.db.clone(),
            telemetry: old.telemetry.clone(),
            modules: old.modules.clone(),
            http: old.http.clone(),
            router: old.router.clone(),
            interceptor,
            settings_notify: old.settings_notify.clone(),
            storage_lock: old.storage_lock.clone(),
            login_semaphore: old.login_semaphore.clone(),
            login_limit: old.login_limit.clone(),
            inflight_streams: old.inflight_streams.clone(),
            inflight_notify: old.inflight_notify.clone(),
            stream_slots: old.stream_slots.clone(),
            multipart_slots: old.multipart_slots.clone(),
            draining: old.draining.clone(),
            nonstream_timeout: old.nonstream_timeout,
        })
    }

    /// Adds a client profile and returns it.
    pub fn add_client(&self, name: &str, allow_all: bool) -> ClientProfile {
        self.db
            .upsert_client(ClientProfile {
                id: String::new(),
                name: name.to_string(),
                description: None,
                allow_all_models: allow_all,
                capture_bodies: false,
                default_params: json!({}),
                enabled: true,
                created_at: String::new(),
            })
            .unwrap()
    }

    /// Adds an exposure and returns its id.
    pub fn add_exposure(
        &self,
        client_id: &str,
        model_name: &str,
        backend_id: Option<&str>,
        upstream_model: Option<&str>,
    ) -> String {
        self.db
            .upsert_client_exposure(ClientModelExposure {
                id: String::new(),
                client_id: client_id.to_string(),
                model_name: model_name.to_string(),
                backend_id: backend_id.map(str::to_string),
                upstream_model: upstream_model.map(str::to_string),
                input_modalities: vec!["text".to_string()],
                output_modalities: vec!["text".to_string()],
                supported_parameters: default_params_list(),
                context_override: Some(4096),
                param_overrides: json!({}),
                enabled: true,
            })
            .unwrap()
            .id
    }

    /// Adds a model alias and returns it.
    pub fn add_model_alias(&self, alias: &str, upstream_model: &str) -> ModelAlias {
        self.db
            .upsert_model_alias(ModelAlias {
                id: String::new(),
                alias_name: alias.to_string(),
                backend_id: self.backend_id.clone(),
                upstream_model: upstream_model.to_string(),
                modality: "text".to_string(),
                default_params: json!({}),
                input_modalities: vec!["text".to_string()],
                output_modalities: vec!["text".to_string()],
                supported_parameters: default_params_list(),
                context_override: Some(4096),
                enabled: true,
            })
            .unwrap()
    }

    /// Adds a voice alias and returns it.
    pub fn add_voice_alias(
        &self,
        alias: &str,
        backend_id: &str,
        upstream_model: Option<&str>,
        upstream_voice: &str,
    ) -> VoiceAlias {
        self.db
            .upsert_voice_alias(VoiceAlias {
                id: String::new(),
                alias_name: alias.to_string(),
                backend_id: backend_id.to_string(),
                upstream_model: upstream_model.map(str::to_string),
                upstream_voice: upstream_voice.to_string(),
                enabled: true,
            })
            .unwrap()
    }

    /// Mints a bearer key for a client profile.
    pub fn new_client_key(&self, name: &str, client_id: &str) -> String {
        let (_, plain) = self
            .db
            .create_api_key(name.to_string(), "client".to_string(), Some(client_id.to_string()))
            .unwrap();
        plain
    }

    /// Waits for the async telemetry writer to catch up, then returns the scratch rows.
    pub fn recorded_requests(&self, limit: usize) -> Vec<crate::telemetry::RequestLogEntry> {
        self.telemetry.drain_pending_writes();
        self.telemetry.list_recent_requests(limit, None)
    }
}

// ---------------------------------------------------------------------------
// Router-level request helpers (the `tower` dev-dependency is used here).
// ---------------------------------------------------------------------------

pub fn request(
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    content_type: Option<&str>,
    body: Body,
) -> axum::extract::Request {
    let mut b = axum::extract::Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "localhost");
    if let Some(t) = bearer {
        b = b.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    if let Some(ct) = content_type {
        b = b.header(header::CONTENT_TYPE, ct);
    }
    b.body(body).unwrap()
}

pub fn get_req(uri: &str, bearer: Option<&str>) -> axum::extract::Request {
    request(Method::GET, uri, bearer, None, Body::empty())
}

pub fn post_json(uri: &str, bearer: Option<&str>, body: Value) -> axum::extract::Request {
    request(
        Method::POST,
        uri,
        bearer,
        Some("application/json"),
        Body::from(body.to_string()),
    )
}

pub fn post_bytes(
    uri: &str,
    bearer: Option<&str>,
    content_type: &str,
    body: Vec<u8>,
) -> axum::extract::Request {
    request(
        Method::POST,
        uri,
        bearer,
        Some(content_type),
        Body::from(body),
    )
}

pub fn delete_req(uri: &str, bearer: Option<&str>) -> axum::extract::Request {
    request(Method::DELETE, uri, bearer, None, Body::empty())
}

/// Sends one request through the real router, with no socket involved.
pub async fn send(state: Arc<AppState>, req: axum::extract::Request) -> Response {
    use tower::ServiceExt;
    crate::build_router(state)
        .oneshot(req)
        .await
        .unwrap_or_else(|_| panic!("router oneshot failed"))
}

pub async fn status_of(state: Arc<AppState>, req: axum::extract::Request) -> (StatusCode, String) {
    let res = send(state, req).await;
    let (parts, body) = res.into_parts();
    let text = String::from_utf8_lossy(&to_bytes(body, usize::MAX).await.unwrap()).to_string();
    (parts.status, text)
}

pub async fn body_text(res: Response) -> String {
    String::from_utf8_lossy(&to_bytes(res.into_body(), usize::MAX).await.unwrap()).to_string()
}

pub fn header_value(res: &Response, name: &str) -> Option<String> {
    res.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

pub fn bearer(t: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(header::AUTHORIZATION, t.parse().unwrap());
    h
}

/// Polls `cond` until it is true or the timeout passes. Use it for async writer effects.
pub async fn wait_until<F: FnMut() -> bool>(mut cond: F, timeout_ms: u64) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    loop {
        if cond() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}
