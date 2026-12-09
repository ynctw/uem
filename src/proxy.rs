use crate::auth::extract_bearer;
use crate::db::{Backend, ClientProfile, ConfigDb, ConfigSnapshot};
use crate::discovery::build_enriched_model_json;
use crate::telemetry::{BodyCapture, RequestLogEntry, TelemetryStore};
use crate::traits::{
    InterceptAction, RouteDecision, RouteError, RouteRequestContext, RouteResolver,
    TrafficInterceptor,
};
use async_trait::async_trait;
use axum::{
    body::Body,
    extract::{Multipart, Path, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use bytes::Bytes;
use chrono::Utc;
use futures_util::StreamExt;
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

const MAX_CAPTURE_BYTES: usize = 512 * 1024;
const MAX_SSE_LINE_BYTES: usize = 64 * 1024;
const MAX_NONSTREAM_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const MAX_USAGE_PARSE_BYTES: usize = 2 * 1024 * 1024;
const DEFAULT_HEADER_TIMEOUT_SECS: u64 = 600;
const VIRTUAL_ADMIN_CLIENT_ID: &str = "__uem_admin__";

fn sanitize_upstream_err(e: &reqwest::Error) -> &'static str {
    if e.is_timeout() {
        "upstream backend timed out"
    } else if e.is_connect() {
        "upstream backend unreachable"
    } else {
        "upstream backend request failed"
    }
}

pub struct AppState {
    pub config: crate::config::RuntimeConfig,
    pub db: ConfigDb,
    pub telemetry: TelemetryStore,
    pub http: Client,
    pub router: Arc<dyn RouteResolver>,
    pub interceptor: Arc<dyn TrafficInterceptor>,
    pub settings_notify: Arc<Notify>,
    pub login_semaphore: Arc<Semaphore>,
    /// Login attempt limiter for the admin console. Keyed by source address and username.
    pub login_limit: Arc<crate::admin_api::LoginRateLimit>,
    pub inflight_streams: Arc<AtomicUsize>,
    pub inflight_notify: Arc<Notify>,
    /// One permit per streaming pump. Bounds how many tasks a wedged backend can pin at once.
    pub stream_slots: Arc<Semaphore>,
    /// Bounds concurrent heavy multipart uploads (up to 128 MiB each) to prevent OOM.
    pub multipart_slots: Arc<Semaphore>,
    /// Set when SIGTERM or SIGINT arrives. Inference calls answer 503 while the process drains.
    pub draining: Arc<AtomicBool>,
    /// Total timeout for non-streaming upstream calls. `None` means no total timeout.
    pub nonstream_timeout: Option<Duration>,
}

pub(crate) struct StreamGuard {
    counter: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl StreamGuard {
    pub(crate) fn new(state: &AppState) -> Self {
        state.inflight_streams.fetch_add(1, Ordering::AcqRel);
        Self {
            counter: state.inflight_streams.clone(),
            notify: state.inflight_notify.clone(),
        }
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        if self.counter.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.notify.notify_waiters();
        }
    }
}

fn is_binary_content_type(ct: &str) -> bool {
    let mime = ct.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
    mime.starts_with("audio/")
        || mime.starts_with("image/")
        || mime.starts_with("video/")
        || mime == "application/octet-stream"
}

/// v1 strict deterministic router operating entirely on the lock-free pre-indexed `ArcSwap` snapshot.
pub struct DeterministicRouteResolver {
    pub db: ConfigDb,
}

fn find_enabled_backend<'a>(snap: &'a ConfigSnapshot, id: &str) -> Option<&'a Backend> {
    let &idx = snap.backends_by_id.get(id)?;
    let b = snap.backends.get(idx)?;
    if b.enabled {
        Some(b)
    } else {
        None
    }
}

/// Deterministic tie-breaker for duplicate `upstream_id`s across backends:
/// prefers the first enabled & healthy backend, falling back to the first enabled backend.
/// Every code path that maps an upstream id to a backend calls this, so listing and routing
/// always agree.
pub(crate) fn find_discovered_for_upstream<'a>(
    snap: &'a ConfigSnapshot,
    upstream_id: &str,
) -> Option<(&'a Backend, &'a crate::db::DiscoveredModel)> {
    let indices = snap.discovered_by_upstream.get(upstream_id)?;
    let mut fallback = None;
    for &idx in indices {
        let dm = &snap.discovered_models[idx];
        if let Some(b) = find_enabled_backend(snap, &dm.backend_id) {
            if b.healthy {
                return Some((b, dm));
            }
            if fallback.is_none() {
                fallback = Some((b, dm));
            }
        }
    }
    fallback
}

/// Why a voice alias is not usable for this caller.
enum VoiceDeny {
    /// The alias pins a backend that is disabled or missing.
    BackendOffline,
    /// No exposure of this client reaches the alias backend and upstream model.
    NotExposed,
}

/// The single rule for voice alias access. `reachable` is `None` for a client with
/// `allow_all_models`, otherwise the `(backend_id, upstream_model)` pairs that client can reach. An
/// empty `upstream_model` in a pair means every model on that backend. Both the router and
/// `GET /v1/audio/voices` call this, so the voice list never shows a voice the caller cannot use.
fn voice_access(
    snap: &ConfigSnapshot,
    reachable: Option<&[(String, String)]>,
    va: &crate::db::VoiceAlias,
) -> Result<(), VoiceDeny> {
    if find_enabled_backend(snap, &va.backend_id).is_none() {
        return Err(VoiceDeny::BackendOffline);
    }
    let Some(pairs) = reachable else {
        return Ok(());
    };
    let va_model = va.upstream_model.as_deref().filter(|s| !s.trim().is_empty());
    let allowed = pairs.iter().any(|(bid, um)| {
        *bid == va.backend_id && (um.is_empty() || va_model.map(|vm| vm == um).unwrap_or(true))
    });
    if allowed {
        Ok(())
    } else {
        Err(VoiceDeny::NotExposed)
    }
}

#[async_trait]
impl RouteResolver for DeterministicRouteResolver {
    async fn resolve(&self, ctx: &RouteRequestContext) -> Result<RouteDecision, RouteError> {
        let snap = self.db.snapshot();

        let (client_allow_all, client_default_params, client_name) =
            if ctx.client_id == VIRTUAL_ADMIN_CLIENT_ID {
                (true, json!({}), ctx.client_name.as_str())
            } else {
                let c = snap
                    .clients_by_id
                    .get(&ctx.client_id)
                    .and_then(|&i| snap.clients.get(i))
                    .filter(|c| c.enabled)
                    .ok_or_else(|| {
                        RouteError::Forbidden("unknown or disabled client profile".into())
                    })?;
                (c.allow_all_models, c.default_params.clone(), c.name.as_str())
            };

        let exposure = snap
            .exposures_by_client_model
            .get(&(ctx.client_id.clone(), ctx.requested_model.clone()))
            .and_then(|&i| snap.exposures.get(i));

        if !client_allow_all && exposure.is_none() {
            return Err(RouteError::Forbidden(format!(
                "model '{}' is not exposed to client '{}'",
                ctx.requested_model, client_name
            )));
        }

        let matched_alias = snap
            .model_aliases_by_name
            .get(&ctx.requested_model)
            .and_then(|&i| snap.model_aliases.get(i));

        // Match the alias without the enabled filter: a disabled backend must report
        // `BackendOffline`, not fall through to the model target and forward the alias name.
        let matched_voice_alias = if ctx.endpoint == "/v1/audio/speech" {
            ctx.requested_voice.as_ref().and_then(|v| {
                snap.voice_aliases_by_name
                    .get(v)
                    .and_then(|&i| snap.voice_aliases.get(i))
            })
        } else {
            None
        };

        // Strict precedence merge (lowest -> highest): client defaults -> model alias -> client exposure
        let mut merged_params = client_default_params;
        let uses_alias_params = match exposure {
            Some(ex) => !(ex.backend_id.is_some() && ex.upstream_model.is_some()),
            None => true,
        };
        if uses_alias_params {
            if let Some(a) = matched_alias {
                merge_json_obj(&mut merged_params, &a.default_params);
            }
        }
        if let Some(ex) = exposure {
            merge_json_obj(&mut merged_params, &ex.param_overrides);
        }

        // First resolve the model's natural target (exposure -> alias -> discovered)
        let model_target: Option<(String, String)> = if let Some(ex) = exposure {
            if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
                Some((bid.clone(), um.clone()))
            } else if let Some(a) = matched_alias {
                Some((a.backend_id.clone(), a.upstream_model.clone()))
            } else {
                find_discovered_for_upstream(&snap, &ctx.requested_model)
                    .map(|(b, d)| (b.id.clone(), d.upstream_id.clone()))
            }
        } else if let Some(a) = matched_alias {
            Some((a.backend_id.clone(), a.upstream_model.clone()))
        } else {
            find_discovered_for_upstream(&snap, &ctx.requested_model)
                .map(|(b, d)| (b.id.clone(), d.upstream_id.clone()))
        };

        // Voice alias access uses the shared predicate, so the router and `GET /v1/audio/voices`
        // apply one rule.
        let reachable: Option<Vec<(String, String)>> = if client_allow_all {
            None
        } else {
            Some(model_target.iter().cloned().collect())
        };
        if let Some(va) = matched_voice_alias {
            if let Err(deny) = voice_access(&snap, reachable.as_deref(), va) {
                return Err(match deny {
                    VoiceDeny::BackendOffline => RouteError::BackendOffline(format!(
                        "voice alias '{}' targets a disabled or missing backend",
                        va.alias_name
                    )),
                    VoiceDeny::NotExposed => RouteError::Forbidden(format!(
                        "voice alias '{}' targets a backend or model not exposed to client '{}'",
                        va.alias_name, client_name
                    )),
                });
            }
        }

        // For /v1/audio/speech, honor voice alias backend pinning while respecting client isolation & model aliasing
        let (backend_id, upstream_model) = if ctx.endpoint == "/v1/audio/speech" {
            if let Some(va) = matched_voice_alias {
                let va_model = va.upstream_model.as_deref().filter(|s| !s.trim().is_empty());
                let um = va_model
                    .map(str::to_string)
                    .or_else(|| model_target.as_ref().map(|(_, m)| m.clone()))
                    .unwrap_or_else(|| ctx.requested_model.clone());
                (va.backend_id.clone(), um)
            } else if let Some((bid, um)) = model_target {
                (bid, um)
            } else {
                return Err(RouteError::NotFound(format!(
                    "model '{}' not found on any enabled backend",
                    ctx.requested_model
                )));
            }
        } else if let Some((bid, um)) = model_target {
            (bid, um)
        } else {
            return Err(RouteError::NotFound(format!(
                "model '{}' not found on any enabled backend",
                ctx.requested_model
            )));
        };

        let backend = find_enabled_backend(&snap, &backend_id).ok_or_else(|| {
            RouteError::BackendOffline(format!("backend '{}' is disabled or missing", backend_id))
        })?;

        let upstream_voice = matched_voice_alias
            .map(|va| va.upstream_voice.clone())
            .or_else(|| ctx.requested_voice.clone());

        Ok(RouteDecision {
            backend_id: backend.id.clone(),
            backend_name: backend.name.clone(),
            backend_base_url: backend.base_url.clone(),
            backend_api_key: backend.api_key.clone(),
            upstream_model,
            upstream_voice,
            param_overrides: merged_params,
            resolver_note: Some("deterministic".to_string()),
        })
    }
}

/// Merges `src` into `dst` while resolving `!key` vs `key` conflicts in favor of `src`.
fn merge_json_obj(dst: &mut Value, src: &Value) {
    if !dst.is_object() {
        *dst = json!({});
    }
    if let (Some(d), Some(s)) = (dst.as_object_mut(), src.as_object()) {
        for (k, v) in s {
            if let Some(plain) = k.strip_prefix('!') {
                d.remove(plain);
            } else {
                d.remove(&format!("!{k}"));
            }
            d.insert(k.clone(), v.clone());
        }
    }
}

fn virtual_admin_client(key_name: &str) -> ClientProfile {
    ClientProfile {
        id: VIRTUAL_ADMIN_CLIENT_ID.to_string(),
        name: format!("admin:{key_name}"),
        description: Some("Virtual admin profile".to_string()),
        allow_all_models: true,
        capture_bodies: false,
        default_params: json!({}),
        enabled: true,
        created_at: String::new(),
    }
}

fn resolve_client(state: &AppState, headers: &HeaderMap) -> Result<ClientProfile, Response> {
    // While the process drains, no new inference call starts. A stream begun now would lose its
    // telemetry row at exit.
    if state.draining.load(Ordering::Acquire) {
        return Err(json_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "uem is shutting down",
        ));
    }
    let snap = state.db.snapshot();

    if let Some(token) = extract_bearer(headers) {
        if let Some(key) = state.db.authenticate_key(&token) {
            if let Some(cid) = key.client_id {
                if let Some(cp) = snap.clients_by_id.get(&cid).and_then(|&i| snap.clients.get(i)) {
                    if cp.enabled {
                        return Ok(cp.clone());
                    }
                    return Err(json_err(StatusCode::FORBIDDEN, "client profile disabled"));
                }
            }
            if key.role == "admin" {
                return Ok(virtual_admin_client(&key.name));
            }
        }
        return Err(json_err(StatusCode::UNAUTHORIZED, "invalid API key"));
    }

    // Fail closed by default; only allow unauthenticated default access if explicitly opted in via env
    if state.config.allow_unauthenticated_default {
        if let Some(cp) = snap.clients.iter().find(|c| c.name == "default" && c.enabled) {
            return Ok(cp.clone());
        }
    }
    Err(json_err(
        StatusCode::UNAUTHORIZED,
        "missing Authorization: Bearer <uem_client_...> header",
    ))
}

fn json_err(status: StatusCode, msg: &str) -> Response {
    (
        status,
        Json(json!({ "error": { "message": msg, "type": "uem_error" } })),
    )
        .into_response()
}

fn extract_headers_map(headers: &HeaderMap) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for (k, v) in headers.iter() {
        let name = k.as_str().to_lowercase();
        if name == "authorization" || name == "cookie" {
            continue;
        }
        if let Ok(val) = v.to_str() {
            map.insert(name, val.to_string());
        }
    }
    map
}

#[allow(clippy::too_many_arguments)]
fn record_error_telemetry(
    telemetry: &TelemetryStore,
    ts: String,
    req_id: String,
    client_name: String,
    endpoint: &str,
    requested_model: String,
    backend_id: &str,
    backend_name: &str,
    upstream_model: String,
    voice_in: Option<String>,
    voice_out: Option<String>,
    stream: bool,
    status: StatusCode,
    total_ms: u64,
    error_msg: String,
) {
    telemetry.record_request(
        &RequestLogEntry {
            id: 0,
            ts,
            request_id: req_id,
            client_name,
            endpoint: endpoint.to_string(),
            requested_model,
            backend_id: backend_id.to_string(),
            backend_name: backend_name.to_string(),
            upstream_model,
            voice_in,
            voice_out,
            stream,
            status: status.as_u16(),
            ttft_ms: None,
            total_ms,
            prompt_tokens: None,
            completion_tokens: None,
            error: Some(error_msg),
            has_body: false,
        },
        None,
    );
}

/// Records telemetry for a call UEM rejected before routing. `requested_model` may be empty, in
/// which case the row records `<missing_model>` so probe traffic stays countable.
#[allow(clippy::too_many_arguments)]
fn record_client_error(
    state: &AppState,
    client: &ClientProfile,
    ts: &str,
    req_id: &str,
    endpoint: &str,
    requested_model: &str,
    status: StatusCode,
    msg: &str,
    start: Instant,
) {
    record_error_telemetry(
        &state.telemetry,
        ts.to_string(),
        req_id.to_string(),
        client.name.clone(),
        endpoint,
        if requested_model.is_empty() {
            "<missing_model>".to_string()
        } else {
            requested_model.to_string()
        },
        crate::telemetry::UNROUTED,
        crate::telemetry::UNROUTED,
        String::new(),
        None,
        None,
        false,
        status,
        start.elapsed().as_millis() as u64,
        msg.to_string(),
    );
}

/// Takes one streaming permit. Returns `None` when the stream budget is full.
fn take_stream_slot(state: &AppState) -> Option<tokio::sync::OwnedSemaphorePermit> {
    state.stream_slots.clone().try_acquire_owned().ok()
}

/// The answer when the streaming budget is full: 429 with `Retry-After: 1`, plus one telemetry row.
fn stream_budget_full(
    state: &AppState,
    client: &ClientProfile,
    ts: &str,
    req_id: &str,
    endpoint: &str,
    requested_model: &str,
    start: Instant,
) -> Response {
    let msg = "too many concurrent streaming responses".to_string();
    record_client_error(
        state,
        client,
        ts,
        req_id,
        endpoint,
        requested_model,
        StatusCode::TOO_MANY_REQUESTS,
        &msg,
        start,
    );
    let mut resp = json_err(StatusCode::TOO_MANY_REQUESTS, &msg);
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    resp
}

fn truncate_str(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...[truncated {}B]", &s[..end], s.len() - end)
}

/// Everything the shared stream pump needs. Each streaming proxy path builds one.
pub(crate) struct PumpCfg {
    /// Buffer between the upstream read task and the client body.
    pub channel_cap: usize,
    pub start: Instant,
    pub status: StatusCode,
    pub status_u16: u16,
    pub is_binary: bool,
    pub content_type: String,
    /// Feed the SSE usage parser; only the chat path sees usage chunks.
    pub parse_sse_usage: bool,
    /// True when the request/response pair becomes an Inspector capture.
    pub capture_enabled: bool,
    /// An installed interceptor declared `needs_body`, so capture the response for it.
    pub needs_post_body: bool,
    pub upstream_headers: HeaderMap,
    pub ts: String,
    pub req_id: String,
    pub client_name: String,
    pub endpoint: String,
    pub requested_model: String,
    pub backend_id: String,
    pub backend_name: String,
    pub upstream_model: String,
    pub voice_in: Option<String>,
    pub voice_out: Option<String>,
    /// Value recorded in the telemetry `stream` column.
    pub stream_flag: bool,
    /// Record `ttft_ms` on the first non-empty chunk (true for streamed/SSE/binary responses only).
    pub record_ttft: bool,
    pub raw_request: String,
    pub rewritten_request: String,
    /// When set, the pump calls `post_response` after the transfer ends.
    pub post: Option<Box<(RouteRequestContext, RouteDecision)>>,
}

/// The one streaming pump: copy upstream bytes to the client, stop at once when the client
/// goes away, and record exactly one telemetry row when the transfer ends.
pub(crate) fn spawn_stream_pump<S>(
    state: &Arc<AppState>,
    mut upstream_stream: S,
    slot: tokio::sync::OwnedSemaphorePermit,
    guard: StreamGuard,
    mut cfg: PumpCfg,
) -> Response
where
    S: futures_util::Stream<Item = Result<Bytes, reqwest::Error>> + Unpin + Send + 'static,
{
    let out_status = cfg.status;
    let out_headers = std::mem::take(&mut cfg.upstream_headers);
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(cfg.channel_cap);
    let state_bg = state.clone();
    tokio::spawn(async move {
        let _guard = guard;
        let _slot = slot;
        let status_u16 = cfg.status_u16;
        let mut ttft_ms: Option<u64> = None;
        let mut captured_resp = Vec::<u8>::new();
        let mut total_bytes: usize = 0;
        let mut sse_parser = SseUsageParser::default();
        let mut stream_err: Option<String> = None;

        let mut client_gone = false;
        loop {
            // A client that went away must stop the upstream read at once, not at the next chunk.
            let chunk_res = tokio::select! {
                biased;
                _ = tx.closed() => {
                    client_gone = true;
                    break;
                }
                next = upstream_stream.next() => next,
            };
            let Some(chunk_res) = chunk_res else {
                break;
            };
            match chunk_res {
                Ok(chunk) => {
                    if cfg.record_ttft && ttft_ms.is_none() && !chunk.is_empty() {
                        ttft_ms = Some(cfg.start.elapsed().as_millis() as u64);
                    }
                    total_bytes += chunk.len();
                    if !cfg.is_binary {
                        if cfg.parse_sse_usage {
                            sse_parser.feed(&chunk);
                        }
                        if (cfg.capture_enabled || cfg.needs_post_body)
                            && captured_resp.len() < MAX_CAPTURE_BYTES
                        {
                            let take =
                                (MAX_CAPTURE_BYTES - captured_resp.len()).min(chunk.len());
                            captured_resp.extend_from_slice(&chunk[..take]);
                        }
                    }
                    tokio::select! {
                        biased;
                        _ = tx.closed() => {
                            client_gone = true;
                            break;
                        }
                        sent = tx.send(Ok(chunk)) => {
                            if sent.is_err() {
                                client_gone = true;
                                break;
                            }
                        }
                    }
                }
                Err(e) => {
                    stream_err = Some(format!("upstream stream error: {e}"));
                    let _ = tx.send(Err(std::io::Error::other(e))).await;
                    break;
                }
            }
        }
        if cfg.parse_sse_usage {
            sse_parser.finish();
        }

        let total_ms = cfg.start.elapsed().as_millis() as u64;
        let resp_text = if cfg.capture_enabled || cfg.needs_post_body {
            if cfg.is_binary {
                format!("<binary {}, {total_bytes} bytes>", cfg.content_type)
            } else {
                String::from_utf8_lossy(&captured_resp).to_string()
            }
        } else {
            String::new()
        };

        // An aborted transfer is a client cancellation, not a clean upstream result.
        let logged_status = if client_gone {
            499
        } else if stream_err.is_some() && total_bytes == 0 {
            502
        } else {
            status_u16
        };

        if let Some(post) = &cfg.post {
            state_bg
                .interceptor
                .post_response(
                    &post.0,
                    &post.1,
                    logged_status,
                    if !resp_text.is_empty() {
                        Some(&resp_text)
                    } else {
                        None
                    },
                )
                .await;
        }

        let body_cap = if cfg.capture_enabled {
            Some(BodyCapture {
                request_id: cfg.req_id.clone(),
                ts: cfg.ts.clone(),
                client_name: cfg.client_name.clone(),
                endpoint: cfg.endpoint.clone(),
                requested_model: cfg.requested_model.clone(),
                upstream_model: cfg.upstream_model.clone(),
                raw_request: cfg.raw_request,
                rewritten_request: cfg.rewritten_request,
                raw_response: resp_text,
                status: logged_status,
                ttft_ms,
                total_ms,
            })
        } else {
            None
        };

        let final_error = if client_gone {
            Some("client_disconnected".to_string())
        } else {
            stream_err.or_else(|| {
                if status_u16 >= 400 {
                    Some(format!("HTTP {status_u16}"))
                } else {
                    None
                }
            })
        };

        state_bg.telemetry.record_request(
            &RequestLogEntry {
                id: 0,
                ts: cfg.ts,
                request_id: cfg.req_id,
                client_name: cfg.client_name,
                endpoint: cfg.endpoint,
                requested_model: cfg.requested_model,
                backend_id: cfg.backend_id,
                backend_name: cfg.backend_name,
                upstream_model: cfg.upstream_model,
                voice_in: cfg.voice_in,
                voice_out: cfg.voice_out,
                stream: cfg.stream_flag,
                status: logged_status,
                ttft_ms,
                total_ms,
                prompt_tokens: sse_parser.prompt_tokens,
                completion_tokens: sse_parser.completion_tokens,
                error: final_error,
                has_body: body_cap.is_some(),
            },
            body_cap,
        );
    });

    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut out = Response::new(Body::from_stream(stream));
    *out.status_mut() = out_status;
    copy_safe_upstream_headers(&out_headers, out.headers_mut());
    out
}

/// A video job id is echoed back into the backend URL. It must stay short, printable, and free
/// of path or query syntax, so it can never traverse a path or rewrite the request target.
/// Spaces and other printable punctuation are allowed: backends mint ids in many shapes.
pub fn is_valid_job_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && !id.contains('/')
        && !id.contains('\\')
        && !id.contains("..")
        && !id.contains('?')
        && !id.contains('#')
        && !id.chars().any(|c| c.is_control())
}

/// Incremental SSE line buffer for extracting `usage` tokens safely across TCP chunk boundaries.
#[derive(Default)]
struct SseUsageParser {
    buf: Vec<u8>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
}

impl SseUsageParser {
    fn feed(&mut self, chunk: &[u8]) {
        for &b in chunk {
            if b == b'\n' {
                self.process_line();
                self.buf.clear();
            } else if self.buf.len() < MAX_SSE_LINE_BYTES {
                self.buf.push(b);
            }
        }
    }

    fn finish(&mut self) {
        if !self.buf.is_empty() {
            self.process_line();
            self.buf.clear();
        }
    }

    fn process_line(&mut self) {
        let Ok(line) = std::str::from_utf8(&self.buf) else {
            return;
        };
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("data:") else {
            return;
        };
        let payload = rest.trim();
        if payload.is_empty() || payload == "[DONE]" || !payload.contains("\"usage\"") {
            return;
        }
        if let Ok(v) = serde_json::from_str::<Value>(payload) {
            if let Some(u) = v.get("usage") {
                self.prompt_tokens = u
                    .get("prompt_tokens")
                    .and_then(|x| x.as_u64())
                    .or(self.prompt_tokens);
                self.completion_tokens = u
                    .get("completion_tokens")
                    .and_then(|x| x.as_u64())
                    .or(self.completion_tokens);
            }
        }
    }
}

/// `GET /v1/models` — returns per-client curated + metadata-enriched model catalog.
pub async fn handle_list_models(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };

    let snap = state.db.snapshot();
    let enabled_backends: HashMap<&str, &str> = snap
        .backends
        .iter()
        .filter(|b| b.enabled)
        .map(|b| (b.id.as_str(), b.name.as_str()))
        .collect();

    let mut data: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for ex in snap
        .exposures
        .iter()
        .filter(|e| e.enabled && e.client_id == client.id)
    {
        let pinned_explicit = ex.backend_id.is_some() && ex.upstream_model.is_some();
        if let Some(ref bid) = ex.backend_id {
            if !enabled_backends.contains_key(bid.as_str()) {
                continue;
            }
        }
        let alias = if pinned_explicit {
            None
        } else {
            snap.model_aliases_by_name
                .get(&ex.model_name)
                .and_then(|&i| snap.model_aliases.get(i))
        };
        if let Some(a) = alias {
            if !enabled_backends.contains_key(a.backend_id.as_str()) {
                continue;
            }
        }
        // Same pick as the router. A pinned or aliased pair matches exactly. The name-only
        // fallback uses the healthy-first helper so listing and routing never diverge.
        let disc = if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
            snap
                .discovered_models
                .iter()
                .find(|d| &d.backend_id == bid && &d.upstream_id == um)
        } else if let Some(a) = alias {
            snap
                .discovered_models
                .iter()
                .find(|d| d.backend_id == a.backend_id && d.upstream_id == a.upstream_model)
        } else {
            find_discovered_for_upstream(&snap, &ex.model_name).map(|(_, d)| d)
        };

        if !pinned_explicit && alias.is_none() && disc.is_none() {
            continue;
        }

        let ctx = ex
            .context_override
            .or_else(|| alias.and_then(|a| a.context_override))
            .or_else(|| disc.and_then(|d| d.context_length));
        let max_out = disc.and_then(|d| d.max_output_tokens);
        let modality = if let Some(a) = alias {
            a.modality.clone()
        } else if let Some(d) = disc {
            d.modality.clone()
        } else {
            // Pinned pair with no discovery row yet: infer from the backend kind.
            let kind = ex
                .backend_id
                .as_deref()
                .and_then(|bid| find_enabled_backend(&snap, bid))
                .map(|b| b.kind.as_str())
                .unwrap_or_default();
            let upstream = ex
                .upstream_model
                .as_deref()
                .unwrap_or(ex.model_name.as_str());
            crate::discovery::infer_modality(kind, upstream)
        };
        // A pinned exposure names its backend even before discovery fills in a row.
        let owner = disc
            .map(|d| d.backend_id.as_str())
            .or_else(|| alias.map(|a| a.backend_id.as_str()))
            .or(ex.backend_id.as_deref())
            .and_then(|bid| enabled_backends.get(bid).copied())
            .unwrap_or("uem");

        data.push(build_enriched_model_json(
            &ex.model_name,
            owner,
            &modality,
            ctx,
            max_out,
            &ex.input_modalities,
            &ex.output_modalities,
            &ex.supported_parameters,
        ));
        seen.insert(ex.model_name.clone());
    }

    if client.allow_all_models {
        for a in snap
            .model_aliases
            .iter()
            .filter(|a| a.enabled && enabled_backends.contains_key(a.backend_id.as_str()))
        {
            if seen.contains(&a.alias_name) {
                continue;
            }
            let disc = snap
                .discovered_models
                .iter()
                .find(|d| d.backend_id == a.backend_id && d.upstream_id == a.upstream_model);
            let ctx = a
                .context_override
                .or_else(|| disc.and_then(|d| d.context_length));
            let owner = enabled_backends
                .get(a.backend_id.as_str())
                .copied()
                .unwrap_or("uem");
            data.push(build_enriched_model_json(
                &a.alias_name,
                owner,
                &a.modality,
                ctx,
                disc.and_then(|d| d.max_output_tokens),
                &a.input_modalities,
                &a.output_modalities,
                &a.supported_parameters,
            ));
            seen.insert(a.alias_name.clone());
        }

        let default_params_list = crate::defaults::default_supported_parameters();

        let mut listed_upstreams: HashSet<&str> = HashSet::new();
        for d in &snap.discovered_models {
            if seen.contains(&d.upstream_id) || !listed_upstreams.insert(d.upstream_id.as_str()) {
                continue;
            }
            // List the row the router would pick: first healthy enabled backend, else first
            // enabled backend.
            let Some((backend, dm)) = find_discovered_for_upstream(&snap, &d.upstream_id) else {
                continue;
            };
            let (in_m, out_m) = crate::defaults::modalities_for_modality(dm.modality.as_str());
            data.push(build_enriched_model_json(
                &dm.upstream_id,
                &backend.name,
                &dm.modality,
                dm.context_length,
                dm.max_output_tokens,
                &in_m,
                &out_m,
                &default_params_list,
            ));
        }
    }

    Json(json!({ "object": "list", "data": data })).into_response()
}

/// `GET /v1/audio/voices` and `GET /v1/voices` — unified downstream voice schema scoped to enabled backends & client access.
pub async fn handle_list_voices(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };

    let snap = state.db.snapshot();
    // Match DeterministicRouteResolver::resolve: any enabled backend may serve voices via
    // voice aliases, manual_voices, or discovered_voices regardless of backend kind.
    let enabled_tts_ids: HashSet<&str> = snap
        .backends
        .iter()
        .filter(|b| b.enabled)
        .map(|b| b.id.as_str())
        .collect();

    // The same `(backend_id, upstream_model)` pairs the router uses for voice access. An empty
    // `upstream_model` means every model on that backend.
    let reachable: Option<Vec<(String, String)>> = if client.allow_all_models {
        None
    } else {
        let mut pairs: Vec<(String, String)> = Vec::new();
        for ex in snap
            .exposures
            .iter()
            .filter(|e| e.enabled && e.client_id == client.id)
        {
            if let Some(ref bid) = ex.backend_id {
                if enabled_tts_ids.contains(bid.as_str()) {
                    pairs.push((bid.clone(), ex.upstream_model.clone().unwrap_or_default()));
                }
            } else if let Some(a) = snap
                .model_aliases_by_name
                .get(&ex.model_name)
                .and_then(|&i| snap.model_aliases.get(i))
            {
                if enabled_tts_ids.contains(a.backend_id.as_str()) {
                    pairs.push((a.backend_id.clone(), a.upstream_model.clone()));
                }
            } else if let Some((b, d)) = find_discovered_for_upstream(&snap, &ex.model_name) {
                if enabled_tts_ids.contains(b.id.as_str()) {
                    pairs.push((b.id.clone(), d.upstream_id.clone()));
                }
            }
        }
        Some(pairs)
    };

    let backend_allowed = |bid: &str| {
        enabled_tts_ids.contains(bid)
            && reachable
                .as_ref()
                .map(|pairs| pairs.iter().any(|(b, _)| b == bid))
                .unwrap_or(true)
    };

    let mut voices: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for va in snap.voice_aliases.iter().filter(|v| v.enabled) {
        if !backend_allowed(&va.backend_id) {
            continue;
        }
        // A voice the caller cannot use must not appear in this list.
        if voice_access(&snap, reachable.as_deref(), va).is_err() {
            continue;
        }
        voices.push(json!({
            "id": va.alias_name,
            "name": va.alias_name,
            "upstream_voice": va.upstream_voice,
            "upstream_model": va.upstream_model,
            "backend_id": va.backend_id,
            "aliased": true
        }));
        seen.insert(va.alias_name.clone());
    }

    for b in snap.backends.iter().filter(|b| backend_allowed(&b.id)) {
        for v in &b.manual_voices {
            if seen.insert(v.clone()) {
                voices.push(json!({
                    "id": v,
                    "name": v,
                    "backend_id": b.id,
                    "aliased": false
                }));
            }
        }
    }

    for dv in snap
        .discovered_voices
        .iter()
        .filter(|dv| backend_allowed(&dv.backend_id))
    {
        if seen.insert(dv.upstream_voice.clone()) {
            voices.push(json!({
                "id": dv.upstream_voice,
                "name": dv.upstream_voice,
                "backend_id": dv.backend_id,
                "aliased": false
            }));
        }
    }

    Json(json!({ "object": "list", "voices": voices, "data": voices })).into_response()
}

fn copy_safe_upstream_headers(src: &reqwest::header::HeaderMap, dst: &mut HeaderMap) {
    for name in [
        header::CONTENT_TYPE,
        header::CACHE_CONTROL,
        header::CONTENT_DISPOSITION,
        header::CONTENT_LENGTH,
    ] {
        if let Some(v) = src.get(&name) {
            if let Ok(hv) = HeaderValue::from_bytes(v.as_bytes()) {
                dst.insert(name, hv);
            }
        }
    }
}

/// Unified JSON inference handler for text, embeddings, TTS, images, and videos.
pub async fn proxy_json_endpoint(
    state: Arc<AppState>,
    headers: HeaderMap,
    endpoint_path: &str,
    mut payload: Value,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };

    let req_id = Uuid::new_v4().to_string();
    let start = Instant::now();
    let ts = Utc::now().to_rfc3339();

    let requested_model = payload
        .get("model")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let requested_voice = payload
        .get("voice")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let is_stream = payload
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if requested_model.is_empty() {
        let msg = "missing 'model' field in request body".to_string();
        record_error_telemetry(
            &state.telemetry,
            ts,
            req_id,
            client.name,
            endpoint_path,
            "<missing_model>".to_string(),
            crate::telemetry::UNROUTED,
            crate::telemetry::UNROUTED,
            String::new(),
            requested_voice,
            None,
            is_stream,
            StatusCode::BAD_REQUEST,
            start.elapsed().as_millis() as u64,
            msg.clone(),
        );
        return json_err(StatusCode::BAD_REQUEST, &msg);
    }

    let capture_enabled =
        client.capture_bodies || state.db.snapshot().settings.global_capture_bodies;
    let raw_req_str = if capture_enabled {
        truncate_str(
            &serde_json::to_string(&payload).unwrap_or_default(),
            MAX_CAPTURE_BYTES,
        )
    } else {
        String::new()
    };

    // Only clone payload/headers when an active decision-model router or safety interceptor opts in
    let needs_preview = state.router.needs_payload_preview() || state.interceptor.needs_body();
    let rctx = RouteRequestContext {
        request_id: req_id.clone(),
        client_id: client.id.clone(),
        client_name: client.name.clone(),
        endpoint: endpoint_path.to_string(),
        requested_model: requested_model.clone(),
        requested_voice: requested_voice.clone(),
        headers: if needs_preview {
            extract_headers_map(&headers)
        } else {
            HashMap::new()
        },
        payload_preview: if needs_preview {
            Some(payload.clone())
        } else {
            None
        },
    };

    let decision = match state.router.resolve(&rctx).await {
        Ok(d) => d,
        Err(e) => {
            let (st, msg) = match e {
                RouteError::NotFound(m) => (StatusCode::NOT_FOUND, m),
                RouteError::Forbidden(m) => (StatusCode::FORBIDDEN, m),
                RouteError::BackendOffline(m) => (StatusCode::BAD_GATEWAY, m),
                RouteError::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
            };
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint_path,
                requested_model,
                crate::telemetry::UNROUTED,
                crate::telemetry::UNROUTED,
                String::new(),
                requested_voice,
                None,
                is_stream,
                st,
                start.elapsed().as_millis() as u64,
                msg.clone(),
            );
            return json_err(st, &msg);
        }
    };

    // Model, voice, and parameter merge runs before the interceptor seam: `pre_forward` must
    // see the final payload, and a payload it returns is forwarded unchanged.
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("model".into(), json!(decision.upstream_model));
        if let Some(ref uv) = decision.upstream_voice {
            obj.insert("voice".into(), json!(uv));
        }
        if let Some(ov) = decision.param_overrides.as_object() {
            for (k, v) in ov {
                if let Some(force_key) = k.strip_prefix('!') {
                    if force_key != "model" {
                        obj.insert(force_key.to_string(), v.clone());
                    }
                } else if k != "model" && !obj.contains_key(k) {
                    obj.insert(k.clone(), v.clone());
                }
            }
        }
    }

    match state
        .interceptor
        .pre_forward(&rctx, &decision, Some(&payload))
        .await
    {
        InterceptAction::Allow(Some(modified)) => payload = modified,
        InterceptAction::Allow(None) => {}
        InterceptAction::Block { status, reason } => {
            let st = StatusCode::from_u16(status).unwrap_or(StatusCode::FORBIDDEN);
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint_path,
                requested_model,
                &decision.backend_id,
                &decision.backend_name,
                decision.upstream_model,
                requested_voice,
                decision.upstream_voice,
                is_stream,
                st,
                start.elapsed().as_millis() as u64,
                format!("blocked: {reason}"),
            );
            return json_err(st, &reason);
        }
    }

    let is_stream = payload
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let rewritten_req_str = if capture_enabled {
        truncate_str(
            &serde_json::to_string(&payload).unwrap_or_default(),
            MAX_CAPTURE_BYTES,
        )
    } else {
        String::new()
    };

    let upstream_url = format!(
        "{}{}",
        decision.backend_base_url.trim_end_matches('/'),
        endpoint_path
    );
    // Reserve the streaming permit BEFORE hitting upstream so a stream flood cannot bypass
    // UEM_MAX_INFLIGHT_STREAMS or dispatch wasted GPU prompts while all slots are occupied.
    let mut pre_slot = if is_stream {
        match take_stream_slot(&state) {
            Some(s) => Some(s),
            None => {
                return stream_budget_full(
                    &state,
                    &client,
                    &ts,
                    &req_id,
                    endpoint_path,
                    &requested_model,
                    start,
                );
            }
        }
    } else {
        None
    };

    let mut ub = state.http.post(&upstream_url).json(&payload);
    if let Some(ref k) = decision.backend_api_key {
        if !k.is_empty() {
            ub = ub.bearer_auth(k);
        }
    }

    // Bound response-header wait without attaching reqwest's total-request timeout, which would
    // also kill streamed binary/audio (/v1/audio/speech) or implicit-SSE responses mid-transfer.
    let nonstream_deadline = state
        .nonstream_timeout
        .map(|t| tokio::time::Instant::now() + t);
    let hdr_timeout = if is_stream {
        Some(
            state
                .nonstream_timeout
                .unwrap_or_else(|| Duration::from_secs(DEFAULT_HEADER_TIMEOUT_SECS)),
        )
    } else {
        state.nonstream_timeout
    };
    let send_res = match hdr_timeout {
        Some(t) => match tokio::time::timeout(t, ub.send()).await {
            Ok(r) => r.map_err(|e| (format!("upstream error: {e}"), sanitize_upstream_err(&e))),
            Err(_) => Err((
                "upstream response header timed out".to_string(),
                "upstream backend timed out",
            )),
        },
        None => ub
            .send()
            .await
            .map_err(|e| (format!("upstream error: {e}"), sanitize_upstream_err(&e))),
    };

    let upstream_resp = match send_res {
        Ok(r) => r,
        Err((internal_msg, public_msg)) => {
            tracing::warn!(request_id = %req_id, backend = %decision.backend_name, "{internal_msg}");
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint_path,
                requested_model,
                &decision.backend_id,
                &decision.backend_name,
                decision.upstream_model,
                requested_voice,
                decision.upstream_voice,
                is_stream,
                StatusCode::BAD_GATEWAY,
                start.elapsed().as_millis() as u64,
                internal_msg,
            );
            return json_err(StatusCode::BAD_GATEWAY, public_msg);
        }
    };

    let status_u16 = upstream_resp.status().as_u16();
    let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
    let upstream_headers = upstream_resp.headers().clone();
    let content_type = upstream_headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();

    let is_binary = is_binary_content_type(&content_type);
    let is_sse = content_type.to_ascii_lowercase().contains("text/event-stream");

    if is_stream || is_sse || is_binary {
        // Reuse the pre-acquired permit for stream requests, or acquire one now if a non-stream
        // request returned SSE or binary content.
        let Some(slot) = pre_slot.take().or_else(|| take_stream_slot(&state)) else {
            return stream_budget_full(
                &state,
                &client,
                &ts,
                &req_id,
                endpoint_path,
                &requested_model,
                start,
            );
        };
        let stream_guard = StreamGuard::new(&state);

        return spawn_stream_pump(
            &state,
            upstream_resp.bytes_stream(),
            slot,
            stream_guard,
            PumpCfg {
                channel_cap: 32,
                start,
                status,
                status_u16,
                is_binary,
                content_type,
                parse_sse_usage: true,
                capture_enabled,
                needs_post_body: state.interceptor.needs_body(),
                upstream_headers,
                ts,
                req_id,
                client_name: client.name,
                endpoint: endpoint_path.to_string(),
                requested_model,
                backend_id: decision.backend_id.clone(),
                backend_name: decision.backend_name.clone(),
                upstream_model: decision.upstream_model.clone(),
                voice_in: requested_voice,
                voice_out: decision.upstream_voice.clone(),
                stream_flag: is_stream || is_sse || is_binary,
                record_ttft: true,
                raw_request: raw_req_str,
                rewritten_request: rewritten_req_str,
                post: Some(Box::new((rctx, decision))),
            },
        );
    }

    // Non-streaming JSON response with a hard byte cap and remaining nonstream_timeout budget.
    let mut body_buf = Vec::new();
    let mut body_stream = upstream_resp.bytes_stream();
    loop {
        let next_chunk = match nonstream_deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline, body_stream.next()).await {
                Ok(item) => item,
                Err(_) => {
                    let msg = "upstream non-streaming response timed out".to_string();
                    tracing::warn!(request_id = %req_id, backend = %decision.backend_name, "{msg}");
                    record_error_telemetry(
                        &state.telemetry,
                        ts,
                        req_id,
                        client.name,
                        endpoint_path,
                        requested_model,
                        &decision.backend_id,
                        &decision.backend_name,
                        decision.upstream_model,
                        requested_voice,
                        decision.upstream_voice,
                        false,
                        StatusCode::BAD_GATEWAY,
                        start.elapsed().as_millis() as u64,
                        msg,
                    );
                    return json_err(StatusCode::BAD_GATEWAY, "upstream backend timed out");
                }
            },
            None => body_stream.next().await,
        };
        let Some(chunk_res) = next_chunk else {
            break;
        };
        match chunk_res {
            Ok(chunk) => {
                if body_buf.len().saturating_add(chunk.len()) > MAX_NONSTREAM_RESPONSE_BYTES {
                    let msg = format!(
                        "upstream non-streaming response exceeded {} byte cap",
                        MAX_NONSTREAM_RESPONSE_BYTES
                    );
                    record_error_telemetry(
                        &state.telemetry,
                        ts,
                        req_id,
                        client.name,
                        endpoint_path,
                        requested_model,
                        &decision.backend_id,
                        &decision.backend_name,
                        decision.upstream_model,
                        requested_voice,
                        decision.upstream_voice,
                        false,
                        StatusCode::BAD_GATEWAY,
                        start.elapsed().as_millis() as u64,
                        msg,
                    );
                    return json_err(
                        StatusCode::BAD_GATEWAY,
                        "upstream response exceeded maximum allowed size",
                    );
                }
                body_buf.extend_from_slice(&chunk);
            }
            Err(e) => {
                let msg = format!("upstream read error: {e}");
                tracing::warn!(request_id = %req_id, backend = %decision.backend_name, "{msg}");
                record_error_telemetry(
                    &state.telemetry,
                    ts,
                    req_id,
                    client.name,
                    endpoint_path,
                    requested_model,
                    &decision.backend_id,
                    &decision.backend_name,
                    decision.upstream_model,
                    requested_voice,
                    decision.upstream_voice,
                    false,
                    StatusCode::BAD_GATEWAY,
                    start.elapsed().as_millis() as u64,
                    msg,
                );
                return json_err(StatusCode::BAD_GATEWAY, "upstream response read failed");
            }
        }
    }
    let bytes = Bytes::from(body_buf);
    let total_ms = start.elapsed().as_millis() as u64;
    let resp_str = String::from_utf8_lossy(&bytes);

    // Single JSON parse only when needed (video job registration or bounded usage extraction)
    let is_video_create = endpoint_path == "/v1/videos/generations" && status_u16 < 400;
    let parsed_json = if is_video_create
        || (bytes.len() <= MAX_USAGE_PARSE_BYTES && resp_str.contains("\"usage\""))
    {
        serde_json::from_str::<Value>(&resp_str).ok()
    } else {
        None
    };

    if is_video_create {
        if let Some(ref v) = parsed_json {
            if let Some(jid) = v
                .get("id")
                .or_else(|| v.get("job_id"))
                .and_then(|x| x.as_str())
            {
                if is_valid_job_id(jid) {
                    let db_c = state.db.clone();
                    let jid_owned = jid.to_string();
                    let bid = decision.backend_id.clone();
                    let cid = client.id.clone();
                    let rec_res = tokio::task::spawn_blocking(move || {
                        db_c.record_video_job(&jid_owned, &bid, &cid)
                    })
                    .await
                    .map_err(|e| format!("video job task join error: {e}"))
                    .and_then(|r| r);
                    if let Err(e) = rec_res {
                        tracing::warn!(request_id = %req_id, error = %e, "failed to record video job ownership");
                        record_error_telemetry(
                            &state.telemetry,
                            ts,
                            req_id,
                            client.name,
                            endpoint_path,
                            requested_model,
                            &decision.backend_id,
                            &decision.backend_name,
                            decision.upstream_model,
                            requested_voice,
                            decision.upstream_voice,
                            false,
                            StatusCode::BAD_GATEWAY,
                            total_ms,
                            e,
                        );
                        return json_err(
                            StatusCode::BAD_GATEWAY,
                            "failed to register video job ownership",
                        );
                    }
                }
            }
        }
    }

    let (prompt_tokens, completion_tokens) = parsed_json
        .as_ref()
        .and_then(|v| {
            v.get("usage").map(|u| {
                (
                    u.get("prompt_tokens").and_then(|x| x.as_u64()),
                    u.get("completion_tokens").and_then(|x| x.as_u64()),
                )
            })
        })
        .unwrap_or((None, None));

    let resp_capped = if capture_enabled || state.interceptor.needs_body() {
        truncate_str(&resp_str, MAX_CAPTURE_BYTES)
    } else {
        String::new()
    };

    state
        .interceptor
        .post_response(
            &rctx,
            &decision,
            status_u16,
            if !resp_capped.is_empty() {
                Some(&resp_capped)
            } else {
                None
            },
        )
        .await;

    let body_cap = if capture_enabled {
        Some(BodyCapture {
            request_id: req_id.clone(),
            ts: ts.clone(),
            client_name: client.name.clone(),
            endpoint: endpoint_path.to_string(),
            requested_model: requested_model.clone(),
            upstream_model: decision.upstream_model.clone(),
            raw_request: raw_req_str,
            rewritten_request: rewritten_req_str,
            raw_response: resp_capped,
            status: status_u16,
            // Non-streaming responses have no first-token time; recording total_ms here would put
            // full generation latency into the uem_ttft_* averages.
            ttft_ms: None,
            total_ms,
        })
    } else {
        None
    };

    state.telemetry.record_request(
        &RequestLogEntry {
            id: 0,
            ts,
            request_id: req_id,
            client_name: client.name,
            endpoint: endpoint_path.to_string(),
            requested_model,
            backend_id: decision.backend_id,
            backend_name: decision.backend_name,
            upstream_model: decision.upstream_model,
            voice_in: requested_voice,
            voice_out: decision.upstream_voice,
            stream: false,
            status: status_u16,
            ttft_ms: None,
            total_ms,
            prompt_tokens,
            completion_tokens,
            error: if status_u16 >= 400 {
                Some(format!("HTTP {status_u16}"))
            } else {
                None
            },
            has_body: body_cap.is_some(),
        },
        body_cap,
    );

    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = status;
    copy_safe_upstream_headers(&upstream_headers, resp.headers_mut());
    resp
}

/// Multipart proxy for `/v1/audio/transcriptions` and `/v1/images/edits` with `!key` force overrides and streamed responses.
pub async fn proxy_multipart_endpoint(
    state: Arc<AppState>,
    headers: HeaderMap,
    endpoint_path: &str,
    mut multipart: Multipart,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };

    let req_id = Uuid::new_v4().to_string();
    let start = Instant::now();
    let ts = Utc::now().to_rfc3339();

    // Bound concurrent heavy multipart uploads (up to 128 MiB each) to protect memory.
    let Ok(_mp_slot) = state.multipart_slots.clone().try_acquire_owned() else {
        let msg = "too many concurrent multipart uploads; retry later";
        record_client_error(
            &state,
            &client,
            &ts,
            &req_id,
            endpoint_path,
            "",
            StatusCode::TOO_MANY_REQUESTS,
            msg,
            start,
        );
        return json_err(StatusCode::TOO_MANY_REQUESTS, msg);
    };

    type MultipartField = (String, Option<String>, Option<String>, Vec<u8>);
    let mut fields: Vec<MultipartField> = Vec::new();
    let mut requested_model = String::new();

    loop {
        match multipart.next_field().await {
            Ok(Some(field)) => {
                let name = field.name().unwrap_or("").to_string();
                let file_name = field.file_name().map(|s| s.to_string());
                let ct = field.content_type().map(|s| s.to_string());
                let data = match field.bytes().await {
                    Ok(b) => b.to_vec(),
                    Err(e) => {
                        let msg = format!("multipart read error: {e}");
                        record_client_error(
                            &state,
                            &client,
                            &ts,
                            &req_id,
                            endpoint_path,
                            &requested_model,
                            StatusCode::BAD_REQUEST,
                            &msg,
                            start,
                        );
                        return json_err(StatusCode::BAD_REQUEST, &msg);
                    }
                };
                if name == "model" {
                    requested_model = String::from_utf8_lossy(&data).trim().to_string();
                }
                fields.push((name, file_name, ct, data));
            }
            Ok(None) => break,
            Err(e) => {
                let status = if e.to_string().to_lowercase().contains("length limit") {
                    StatusCode::PAYLOAD_TOO_LARGE
                } else {
                    StatusCode::BAD_REQUEST
                };
                let msg = format!("multipart parse error: {e}");
                record_client_error(
                    &state,
                    &client,
                    &ts,
                    &req_id,
                    endpoint_path,
                    &requested_model,
                    status,
                    &msg,
                    start,
                );
                return json_err(status, &msg);
            }
        }
    }

    if requested_model.is_empty() {
        let msg = "missing 'model' field in multipart form".to_string();
        record_client_error(
            &state,
            &client,
            &ts,
            &req_id,
            endpoint_path,
            &requested_model,
            StatusCode::BAD_REQUEST,
            &msg,
            start,
        );
        return json_err(StatusCode::BAD_REQUEST, &msg);
    }

    let needs_preview = state.router.needs_payload_preview() || state.interceptor.needs_body();
    let rctx = RouteRequestContext {
        request_id: req_id.clone(),
        client_id: client.id.clone(),
        client_name: client.name.clone(),
        endpoint: endpoint_path.to_string(),
        requested_model: requested_model.clone(),
        requested_voice: None,
        headers: if needs_preview {
            extract_headers_map(&headers)
        } else {
            HashMap::new()
        },
        payload_preview: if needs_preview {
            Some(json!({ "model": requested_model, "multipart_fields": fields.len() }))
        } else {
            None
        },
    };

    let decision = match state.router.resolve(&rctx).await {
        Ok(d) => d,
        Err(e) => {
            let (st, msg) = match e {
                RouteError::NotFound(m) => (StatusCode::NOT_FOUND, m),
                RouteError::Forbidden(m) => (StatusCode::FORBIDDEN, m),
                RouteError::BackendOffline(m) => (StatusCode::BAD_GATEWAY, m),
                RouteError::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
            };
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint_path,
                requested_model,
                crate::telemetry::UNROUTED,
                crate::telemetry::UNROUTED,
                String::new(),
                None,
                None,
                false,
                st,
                start.elapsed().as_millis() as u64,
                msg.clone(),
            );
            return json_err(st, &msg);
        }
    };

    // Collect forced (`!key`) overrides upfront so client-supplied scalar fields can be replaced cleanly
    let mut forced_overrides: HashMap<String, String> = HashMap::new();
    let mut default_overrides: HashMap<String, String> = HashMap::new();
    if let Some(ov) = decision.param_overrides.as_object() {
        for (k, v) in ov {
            let s = match v {
                Value::String(st) => st.clone(),
                other => other.to_string(),
            };
            if let Some(force_key) = k.strip_prefix('!') {
                forced_overrides.insert(force_key.to_string(), s);
            } else {
                default_overrides.insert(k.clone(), s);
            }
        }
    }

    // The seam runs after routing and the parameter merge. Multipart scalars it returns win over
    // every other source, like the JSON path forwards a returned payload unchanged.
    match state
        .interceptor
        .pre_forward(&rctx, &decision, rctx.payload_preview.as_ref())
        .await
    {
        InterceptAction::Allow(Some(modified)) => {
            if let Some(ov) = modified.as_object() {
                for (k, v) in ov {
                    let s = match v {
                        Value::String(st) => st.clone(),
                        other => other.to_string(),
                    };
                    let key = k.strip_prefix('!').unwrap_or(k.as_str());
                    default_overrides.remove(key);
                    forced_overrides.insert(key.to_string(), s);
                }
            }
        }
        InterceptAction::Allow(None) => {}
        InterceptAction::Block { status, reason } => {
            let st = StatusCode::from_u16(status).unwrap_or(StatusCode::FORBIDDEN);
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint_path,
                requested_model,
                &decision.backend_id,
                &decision.backend_name,
                decision.upstream_model,
                None,
                None,
                false,
                st,
                start.elapsed().as_millis() as u64,
                format!("blocked: {reason}"),
            );
            return json_err(st, &reason);
        }
    }

    let mut form = reqwest::multipart::Form::new();
    let mut summary_parts = Vec::new();
    let mut raw_parts = Vec::new();
    let mut present_keys: HashSet<String> = HashSet::new();

    for (name, file_name, ct, data) in fields {
        let is_binary_part = file_name.is_some()
            || matches!(name.as_str(), "file" | "image" | "mask")
            || ct
                .as_deref()
                .map(|m| !m.starts_with("text/") && m != "application/json")
                .unwrap_or(false);

        if name == "model" {
            raw_parts.push(format!("model={requested_model}"));
            present_keys.insert(name);
            form = form.text("model", decision.upstream_model.clone());
            summary_parts.push(format!("model={}->{}", requested_model, decision.upstream_model));
        } else if forced_overrides.contains_key(&name) {
            // Drop any client-supplied field whose name is forced, regardless of filename or
            // Content-Type, so clients cannot smuggle a binary part ahead of `!key` overrides.
            raw_parts.push(if is_binary_part {
                format!("{name}=<dropped forced binary part {}B>", data.len())
            } else {
                format!("{name}={}", String::from_utf8_lossy(&data))
            });
            continue;
        } else if is_binary_part {
            present_keys.insert(name.clone());
            let len = data.len();
            let fname = file_name.unwrap_or_else(|| format!("{name}.bin"));
            let mut part = reqwest::multipart::Part::bytes(data).file_name(fname.clone());
            if let Some(ref mime) = ct {
                match part.mime_str(mime) {
                    Ok(p) => part = p,
                    Err(_) => {
                        let msg = "invalid part mime type";
                        record_error_telemetry(
                            &state.telemetry,
                            ts,
                            req_id,
                            client.name,
                            endpoint_path,
                            requested_model,
                            &decision.backend_id,
                            &decision.backend_name,
                            decision.upstream_model,
                            None,
                            None,
                            false,
                            StatusCode::BAD_REQUEST,
                            start.elapsed().as_millis() as u64,
                            msg.to_string(),
                        );
                        return json_err(StatusCode::BAD_REQUEST, msg);
                    }
                }
            }
            form = form.part(name.clone(), part);
            summary_parts.push(format!("{name}=<file:{fname} {len}B>"));
            raw_parts.push(format!("{name}=<file:{fname} {len}B>"));
        } else {
            present_keys.insert(name.clone());
            let txt = String::from_utf8_lossy(&data).to_string();
            summary_parts.push(format!("{name}={txt}"));
            raw_parts.push(format!("{name}={txt}"));
            form = form.text(name, txt);
        }
    }

    for (k, v) in forced_overrides {
        if k == "model" {
            continue;
        }
        present_keys.insert(k.clone());
        summary_parts.push(format!("!{k}={v}"));
        form = form.text(k, v);
    }
    for (k, v) in default_overrides {
        if k == "model" || present_keys.contains(&k) {
            continue;
        }
        summary_parts.push(format!("{k}={v}"));
        form = form.text(k, v);
    }

    // Reserve a stream slot BEFORE uploading to upstream so full slots reject immediately.
    let Some(slot) = take_stream_slot(&state) else {
        return stream_budget_full(
            &state,
            &client,
            &ts,
            &req_id,
            endpoint_path,
            &requested_model,
            start,
        );
    };

    let upstream_url = format!(
        "{}{}",
        decision.backend_base_url.trim_end_matches('/'),
        endpoint_path
    );
    let mut ub = state.http.post(&upstream_url).multipart(form);
    if let Some(ref k) = decision.backend_api_key {
        if !k.is_empty() {
            ub = ub.bearer_auth(k);
        }
    }

    // Bound header/upload wait without applying reqwest's total-request timeout, which would
    // terminate long-running SSE audio transcription streams mid-response.
    let hdr_timeout = state
        .nonstream_timeout
        .unwrap_or_else(|| Duration::from_secs(DEFAULT_HEADER_TIMEOUT_SECS));
    let send_res = match tokio::time::timeout(hdr_timeout, ub.send()).await {
        Ok(r) => r.map_err(|e| (format!("upstream error: {e}"), sanitize_upstream_err(&e))),
        Err(_) => Err((
            "upstream multipart response header timed out".to_string(),
            "upstream backend timed out",
        )),
    };

    let resp = match send_res {
        Ok(r) => r,
        Err((internal_msg, public_msg)) => {
            tracing::warn!(request_id = %req_id, backend = %decision.backend_name, "{internal_msg}");
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint_path,
                requested_model,
                &decision.backend_id,
                &decision.backend_name,
                decision.upstream_model,
                None,
                None,
                false,
                StatusCode::BAD_GATEWAY,
                start.elapsed().as_millis() as u64,
                internal_msg,
            );
            return json_err(StatusCode::BAD_GATEWAY, public_msg);
        }
    };

    let status_u16 = resp.status().as_u16();
    let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
    let upstream_headers = resp.headers().clone();
    let content_type = upstream_headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let is_binary = is_binary_content_type(&content_type);
    let is_sse = content_type.to_ascii_lowercase().contains("text/event-stream");

    // Stream upstream multipart response (supports large edited images & SSE transcription streams)
    let stream_guard = StreamGuard::new(&state);
    let capture_enabled =
        client.capture_bodies || state.db.snapshot().settings.global_capture_bodies;
    let needs_post_body = state.interceptor.needs_body();
    let req_sum = if capture_enabled {
        truncate_str(&summary_parts.join(", "), MAX_CAPTURE_BYTES)
    } else {
        String::new()
    };
    // The Inspector shows the incoming form separately from the rewritten one.
    let raw_sum = if capture_enabled {
        truncate_str(&raw_parts.join(", "), MAX_CAPTURE_BYTES)
    } else {
        String::new()
    };

    spawn_stream_pump(
        &state,
        resp.bytes_stream(),
        slot,
        stream_guard,
        PumpCfg {
            channel_cap: 32,
            start,
            status,
            status_u16,
            is_binary,
            content_type,
            parse_sse_usage: false,
            capture_enabled,
            needs_post_body,
            upstream_headers,
            ts,
            req_id,
            client_name: client.name,
            endpoint: endpoint_path.to_string(),
            requested_model,
            backend_id: decision.backend_id.clone(),
            backend_name: decision.backend_name.clone(),
            upstream_model: decision.upstream_model.clone(),
            voice_in: None,
            voice_out: None,
            stream_flag: is_sse || is_binary,
            record_ttft: is_sse || is_binary,
            raw_request: raw_sum,
            rewritten_request: req_sum,
            post: Some(Box::new((rctx, decision))),
        },
    )
}

pub async fn handle_chat_completions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/chat/completions", payload).await
}

pub async fn handle_completions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/completions", payload).await
}

pub async fn handle_embeddings(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/embeddings", payload).await
}

pub async fn handle_audio_speech(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/audio/speech", payload).await
}

pub async fn handle_audio_transcriptions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Response {
    proxy_multipart_endpoint(state, headers, "/v1/audio/transcriptions", multipart).await
}

pub async fn handle_images_generations(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/images/generations", payload).await
}

pub async fn handle_images_edits(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Response {
    proxy_multipart_endpoint(state, headers, "/v1/images/edits", multipart).await
}

pub async fn handle_videos_generations(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/videos/generations", payload).await
}

/// `GET /v1/videos/generations/{id}` — validates job_id, enforces persistent job ownership, and logs telemetry.
pub async fn handle_videos_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let req_id = Uuid::new_v4().to_string();
    let start = Instant::now();
    let ts = Utc::now().to_rfc3339();
    let endpoint = "/v1/videos/generations/{id}";

    if !is_valid_job_id(&job_id) {
        let msg = "invalid video job id".to_string();
        record_client_error(
            &state,
            &client,
            &ts,
            &req_id,
            endpoint,
            &job_id,
            StatusCode::BAD_REQUEST,
            &msg,
            start,
        );
        return json_err(StatusCode::BAD_REQUEST, &msg);
    }

    let db_c = state.db.clone();
    let jid_c = job_id.clone();
    let job_rec = tokio::task::spawn_blocking(move || db_c.lookup_video_job(&jid_c))
        .await
        .ok()
        .flatten();
    let job_known = job_rec.is_some();

    let snap = state.db.snapshot();
    let target_backend = if let Some((bid, owner_cid)) = job_rec {
        if owner_cid != client.id && client.id != VIRTUAL_ADMIN_CLIENT_ID {
            let msg = "video job belongs to another client".to_string();
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint,
                job_id,
                crate::telemetry::UNROUTED,
                crate::telemetry::UNROUTED,
                String::new(),
                None,
                None,
                false,
                StatusCode::FORBIDDEN,
                start.elapsed().as_millis() as u64,
                msg.clone(),
            );
            return json_err(StatusCode::FORBIDDEN, &msg);
        }
        find_enabled_backend(&snap, &bid).cloned()
    } else {
        None
    };

    let Some(b) = target_backend else {
        // A known job whose backend is disabled or deleted is not a missing job.
        let (code, msg) = if job_known {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("video job backend unavailable for '{job_id}'"),
            )
        } else {
            (
                StatusCode::NOT_FOUND,
                format!("video job '{job_id}' not found"),
            )
        };
        record_error_telemetry(
            &state.telemetry,
            ts,
            req_id,
            client.name,
            endpoint,
            job_id,
            crate::telemetry::UNROUTED,
            crate::telemetry::UNROUTED,
            String::new(),
            None,
            None,
            false,
            code,
            start.elapsed().as_millis() as u64,
            msg.clone(),
        );
        return json_err(code, &msg);
    };

    let Some(slot) = take_stream_slot(&state) else {
        return stream_budget_full(
            &state,
            &client,
            &ts,
            &req_id,
            endpoint,
            job_id.as_str(),
            start,
        );
    };

    let url = format!(
        "{}/v1/videos/generations/{job_id}",
        b.base_url.trim_end_matches('/')
    );
    let mut req = state.http.get(&url);
    if let Some(ref k) = b.api_key {
        if !k.is_empty() {
            req = req.bearer_auth(k);
        }
    }
    let hdr_timeout = state
        .nonstream_timeout
        .unwrap_or_else(|| Duration::from_secs(DEFAULT_HEADER_TIMEOUT_SECS));
    let send_res = match tokio::time::timeout(hdr_timeout, req.send()).await {
        Ok(r) => r.map_err(|e| (format!("upstream error: {e}"), sanitize_upstream_err(&e))),
        Err(_) => Err((
            "upstream video status header timed out".to_string(),
            "upstream backend timed out",
        )),
    };
    match send_res {
        Ok(resp) => {
            let status_u16 = resp.status().as_u16();
            let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
            let hdrs = resp.headers().clone();
            let stream_guard = StreamGuard::new(&state);

            // Video status has no router decision; build the seam context from the job's backend.
            let post = Box::new((
                RouteRequestContext {
                    request_id: req_id.clone(),
                    client_id: client.id.clone(),
                    client_name: client.name.clone(),
                    endpoint: endpoint.to_string(),
                    requested_model: job_id.clone(),
                    requested_voice: None,
                    headers: HashMap::new(),
                    payload_preview: None,
                },
                RouteDecision {
                    backend_id: b.id.clone(),
                    backend_name: b.name.clone(),
                    backend_base_url: b.base_url.clone(),
                    backend_api_key: b.api_key.clone(),
                    upstream_model: String::new(),
                    upstream_voice: None,
                    param_overrides: Value::Null,
                    resolver_note: None,
                },
            ));

            spawn_stream_pump(
                &state,
                resp.bytes_stream(),
                slot,
                stream_guard,
                PumpCfg {
                    channel_cap: 16,
                    start,
                    status,
                    status_u16,
                    is_binary: false,
                    content_type: String::new(),
                    parse_sse_usage: false,
                    capture_enabled: false,
                    needs_post_body: state.interceptor.needs_body(),
                    upstream_headers: hdrs,
                    ts,
                    req_id,
                    client_name: client.name,
                    endpoint: endpoint.to_string(),
                    requested_model: job_id,
                    backend_id: b.id,
                    backend_name: b.name,
                    upstream_model: String::new(),
                    voice_in: None,
                    voice_out: None,
                    stream_flag: false,
                    record_ttft: false,
                    raw_request: String::new(),
                    rewritten_request: String::new(),
                    post: Some(post),
                },
            )
        }
        Err((internal_msg, public_msg)) => {
            tracing::warn!(request_id = %req_id, backend = %b.name, "{internal_msg}");
            record_error_telemetry(
                &state.telemetry,
                ts,
                req_id,
                client.name,
                endpoint,
                job_id,
                &b.id,
                &b.name,
                String::new(),
                None,
                None,
                false,
                StatusCode::BAD_GATEWAY,
                start.elapsed().as_millis() as u64,
                internal_msg,
            );
            json_err(StatusCode::BAD_GATEWAY, public_msg)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{ClientModelExposure, ModelAlias, VoiceAlias};

    #[test]
    fn sse_usage_parser_handles_split_chunks_and_no_space() {
        let mut p = SseUsageParser::default();
        p.feed(b"data:{\"choices\":[],\"usa");
        p.feed(b"ge\":{\"prompt_tokens\":321,\"completion_tokens\":99}}\n");
        p.finish();
        assert_eq!(p.prompt_tokens, Some(321));
        assert_eq!(p.completion_tokens, Some(99));
    }

    #[test]
    fn job_id_validation_rejects_traversal() {
        assert!(is_valid_job_id("vid_1234-abc.5"));
        // Backend id shapes vary; printable content passes.
        assert!(is_valid_job_id("job 07:59 "));
        assert!(is_valid_job_id(&"x".repeat(128)));
        assert!(!is_valid_job_id("../admin/status"));
        assert!(!is_valid_job_id("abc?foo=1"));
        assert!(!is_valid_job_id("frag#1"));
        assert!(!is_valid_job_id("a\\b"));
        assert!(!is_valid_job_id("a\u{1}b"));
        assert!(!is_valid_job_id(&"x".repeat(129)));
        assert!(!is_valid_job_id(""));
    }

    #[test]
    fn merge_json_obj_resolves_force_and_default_conflicts() {
        let mut base = json!({"!temperature": 0.2, "top_p": 0.9});
        merge_json_obj(&mut base, &json!({"temperature": 0.7, "!top_p": 0.5}));
        assert_eq!(base.get("!temperature"), None);
        assert_eq!(base.get("temperature"), Some(&json!(0.7)));
        assert_eq!(base.get("top_p"), None);
        assert_eq!(base.get("!top_p"), Some(&json!(0.5)));
    }

    #[tokio::test]
    async fn voice_alias_respects_client_isolation_and_model_alias() {
        let base = std::env::temp_dir().join(format!("uem-proxy-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let db = ConfigDb::open(&base.join("config.db")).unwrap();
        db.ensure_bootstrap("admin", Some("testpass123"), 720, 30, 30)
            .unwrap();

        let b_tts_allowed = db
            .upsert_backend(
                None,
                "kokoro".into(),
                "tts".into(),
                "http://127.0.0.1:8880".into(),
                None,
                false,
                true,
                vec![],
            )
            .unwrap();
        let b_tts_secret = db
            .upsert_backend(
                None,
                "secret-tts".into(),
                "tts".into(),
                "http://127.0.0.1:8881".into(),
                None,
                false,
                true,
                vec![],
            )
            .unwrap();

        db.upsert_model_alias(ModelAlias {
            id: String::new(),
            alias_name: "tts-fast".into(),
            backend_id: b_tts_allowed.id.clone(),
            upstream_model: "kokoro-v1".into(),
            modality: "tts".into(),
            default_params: json!({}),
            input_modalities: vec!["text".into()],
            output_modalities: vec!["audio".into()],
            supported_parameters: vec![],
            context_override: None,
            enabled: true,
        })
        .unwrap();

        db.upsert_voice_alias(VoiceAlias {
            id: String::new(),
            alias_name: "narrator".into(),
            backend_id: b_tts_allowed.id.clone(),
            upstream_model: None, // must resolve via tts-fast -> kokoro-v1
            upstream_voice: "af_heart".into(),
            enabled: true,
        })
        .unwrap();

        db.upsert_voice_alias(VoiceAlias {
            id: String::new(),
            alias_name: "secret-voice".into(),
            backend_id: b_tts_secret.id.clone(),
            upstream_model: Some("secret-model".into()),
            upstream_voice: "v_secret".into(),
            enabled: true,
        })
        .unwrap();

        // A second model on the allowed backend, with its own pinned voice.
        db.upsert_model_alias(ModelAlias {
            id: String::new(),
            alias_name: "tts-other".into(),
            backend_id: b_tts_allowed.id.clone(),
            upstream_model: "kokoro-v2".into(),
            modality: "tts".into(),
            default_params: json!({}),
            input_modalities: vec!["text".into()],
            output_modalities: vec!["audio".into()],
            supported_parameters: vec![],
            context_override: None,
            enabled: true,
        })
        .unwrap();
        db.upsert_voice_alias(VoiceAlias {
            id: String::new(),
            alias_name: "v2-voice".into(),
            backend_id: b_tts_allowed.id.clone(),
            upstream_model: Some("kokoro-v2".into()),
            upstream_voice: "bf_mid".into(),
            enabled: true,
        })
        .unwrap();

        // A voice on a disabled backend must report `BackendOffline`, not fall through.
        let b_tts_disabled = db
            .upsert_backend(
                None,
                "dead-tts".into(),
                "tts".into(),
                "http://127.0.0.1:8882".into(),
                None,
                false,
                false,
                vec![],
            )
            .unwrap();
        db.upsert_model_alias(ModelAlias {
            id: String::new(),
            alias_name: "tts-dead".into(),
            backend_id: b_tts_disabled.id.clone(),
            upstream_model: "dead-v1".into(),
            modality: "tts".into(),
            default_params: json!({}),
            input_modalities: vec!["text".into()],
            output_modalities: vec!["audio".into()],
            supported_parameters: vec![],
            context_override: None,
            enabled: true,
        })
        .unwrap();
        db.upsert_voice_alias(VoiceAlias {
            id: String::new(),
            alias_name: "dead-voice".into(),
            backend_id: b_tts_disabled.id.clone(),
            upstream_model: None,
            upstream_voice: "df_old".into(),
            enabled: true,
        })
        .unwrap();

        let client = db
            .upsert_client(ClientProfile {
                id: String::new(),
                name: "restricted".into(),
                description: None,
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
            model_name: "tts-fast".into(),
            backend_id: None,
            upstream_model: None,
            input_modalities: vec!["text".into()],
            output_modalities: vec!["audio".into()],
            supported_parameters: vec![],
            context_override: None,
            param_overrides: json!({}),
            enabled: true,
        })
        .unwrap();
        for model in ["tts-other", "tts-dead"] {
            db.upsert_client_exposure(ClientModelExposure {
                id: String::new(),
                client_id: client.id.clone(),
                model_name: model.into(),
                backend_id: None,
                upstream_model: None,
                input_modalities: vec!["text".into()],
                output_modalities: vec!["audio".into()],
                supported_parameters: vec![],
                context_override: None,
                param_overrides: json!({}),
                enabled: true,
            })
            .unwrap();
        }

        let resolver = DeterministicRouteResolver { db: db.clone() };

        // Allowed voice alias without upstream_model resolves via model alias -> kokoro-v1
        let ok_dec = resolver
            .resolve(&RouteRequestContext {
                request_id: "r1".into(),
                client_id: client.id.clone(),
                client_name: client.name.clone(),
                endpoint: "/v1/audio/speech".into(),
                requested_model: "tts-fast".into(),
                requested_voice: Some("narrator".into()),
                headers: HashMap::new(),
                payload_preview: None,
            })
            .await
            .unwrap();
        assert_eq!(ok_dec.upstream_model, "kokoro-v1");
        assert_eq!(ok_dec.upstream_voice.as_deref(), Some("af_heart"));

        // Voice alias pointing at unexposed backend must be rejected with Forbidden
        let denied = resolver
            .resolve(&RouteRequestContext {
                request_id: "r2".into(),
                client_id: client.id.clone(),
                client_name: client.name.clone(),
                endpoint: "/v1/audio/speech".into(),
                requested_model: "tts-fast".into(),
                requested_voice: Some("secret-voice".into()),
                headers: HashMap::new(),
                payload_preview: None,
            })
            .await;
        assert!(matches!(denied, Err(RouteError::Forbidden(_))));

        // A voice pinned to the model the caller asked for resolves on the same backend.
        let v2_ok = resolver
            .resolve(&RouteRequestContext {
                request_id: "r3".into(),
                client_id: client.id.clone(),
                client_name: client.name.clone(),
                endpoint: "/v1/audio/speech".into(),
                requested_model: "tts-other".into(),
                requested_voice: Some("v2-voice".into()),
                headers: HashMap::new(),
                payload_preview: None,
            })
            .await
            .unwrap();
        assert_eq!(v2_ok.upstream_model, "kokoro-v2");
        assert_eq!(v2_ok.upstream_voice.as_deref(), Some("bf_mid"));

        // The same voice is not reachable through another exposed model of that backend.
        let cross = resolver
            .resolve(&RouteRequestContext {
                request_id: "r4".into(),
                client_id: client.id.clone(),
                client_name: client.name.clone(),
                endpoint: "/v1/audio/speech".into(),
                requested_model: "tts-fast".into(),
                requested_voice: Some("v2-voice".into()),
                headers: HashMap::new(),
                payload_preview: None,
            })
            .await;
        assert!(matches!(cross, Err(RouteError::Forbidden(_))));

        // A voice on a disabled backend reports `BackendOffline`, not a forwarded alias name.
        let offline = resolver
            .resolve(&RouteRequestContext {
                request_id: "r5".into(),
                client_id: client.id.clone(),
                client_name: client.name.clone(),
                endpoint: "/v1/audio/speech".into(),
                requested_model: "tts-dead".into(),
                requested_voice: Some("dead-voice".into()),
                headers: HashMap::new(),
                payload_preview: None,
            })
            .await;
        assert!(matches!(offline, Err(RouteError::BackendOffline(_))));

        // `GET /v1/audio/voices` applies the same predicate, so it never lists an unusable voice.
        let snap = db.snapshot();
        let voice = |name: &str| {
            snap.voice_aliases_by_name
                .get(name)
                .and_then(|&i| snap.voice_aliases.get(i))
                .unwrap_or_else(|| panic!("no voice alias '{name}'"))
        };
        let on_kokoro_v1 = [(b_tts_allowed.id.clone(), "kokoro-v1".to_string())];
        let on_kokoro_v2 = [(b_tts_allowed.id.clone(), "kokoro-v2".to_string())];
        assert!(voice_access(&snap, None, voice("narrator")).is_ok());
        assert!(voice_access(&snap, Some(&on_kokoro_v1), voice("narrator")).is_ok());
        assert!(matches!(
            voice_access(&snap, Some(&on_kokoro_v1), voice("v2-voice")),
            Err(VoiceDeny::NotExposed)
        ));
        assert!(voice_access(&snap, Some(&on_kokoro_v2), voice("v2-voice")).is_ok());
        assert!(matches!(
            voice_access(&snap, None, voice("dead-voice")),
            Err(VoiceDeny::BackendOffline)
        ));

        let _ = std::fs::remove_dir_all(&base);
    }
}
