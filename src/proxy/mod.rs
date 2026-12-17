//! OpenAI-compatible inference proxy: deterministic routing, catalog listing, JSON & multipart
//! forwarding, SSE usage parsing, streaming pumps, and video job lifecycle tracking.

mod catalog;
mod json;
mod multipart;
mod router;
mod sse;
mod stream;
mod videos;

pub use catalog::{handle_list_models, handle_list_voices};
pub use json::{
    handle_audio_speech, handle_chat_completions, handle_completions, handle_embeddings,
    handle_images_generations, handle_videos_generations,
};
pub use multipart::{handle_audio_transcriptions, handle_images_edits};
pub(crate) use router::find_discovered_for_upstream;
pub use router::DeterministicRouteResolver;
pub use videos::handle_videos_status;

use crate::auth::extract_bearer;
use crate::db::{ClientProfile, ConfigDb};
use crate::telemetry::{RequestLogEntry, TelemetryStore};
use crate::traits::{RouteResolver, TrafficInterceptor};
use axum::{
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use reqwest::Client;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};

pub(super) const MAX_CAPTURE_BYTES: usize = 512 * 1024;
pub(super) const MAX_SSE_LINE_BYTES: usize = 64 * 1024;
pub(super) const MAX_NONSTREAM_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
pub(super) const MAX_USAGE_PARSE_BYTES: usize = 2 * 1024 * 1024;
pub(super) const DEFAULT_HEADER_TIMEOUT_SECS: u64 = 600;
pub(super) const VIRTUAL_ADMIN_CLIENT_ID: &str = "__uem_admin__";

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
    pub modules: crate::modules::ModuleStore,
    pub http: Client,
    pub router: Arc<dyn RouteResolver>,
    pub interceptor: Arc<dyn TrafficInterceptor>,
    pub settings_notify: Arc<Notify>,
    pub storage_lock: Arc<tokio::sync::Mutex<()>>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use super::router::voice_access;
    use super::router::VoiceDeny;
    use crate::traits::{RouteError, RouteRequestContext};
    use super::sse::SseUsageParser;
    use uuid::Uuid;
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
