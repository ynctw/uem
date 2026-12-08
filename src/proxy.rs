use crate::auth::extract_bearer;
use crate::db::{ClientProfile, ConfigDb};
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
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Notify;
use uuid::Uuid;

const MAX_CAPTURE_BYTES: usize = 512 * 1024;
const MAX_SSE_LINE_BYTES: usize = 64 * 1024;

pub struct AppState {
    pub config: crate::config::RuntimeConfig,
    pub db: ConfigDb,
    pub telemetry: TelemetryStore,
    pub http: Client,
    pub router: Arc<dyn RouteResolver>,
    pub interceptor: Arc<dyn TrafficInterceptor>,
    pub settings_notify: Arc<Notify>,
}

/// v1 strict deterministic router operating entirely on the lock-free `ArcSwap` snapshot.
pub struct DeterministicRouteResolver {
    pub db: ConfigDb,
}

#[async_trait]
impl RouteResolver for DeterministicRouteResolver {
    async fn resolve(&self, ctx: &RouteRequestContext) -> Result<RouteDecision, RouteError> {
        let snap = self.db.snapshot();
        let enabled_backends: HashMap<&str, &crate::db::Backend> = snap
            .backends
            .iter()
            .filter(|b| b.enabled)
            .map(|b| (b.id.as_str(), b))
            .collect();

        let client = snap
            .clients
            .iter()
            .find(|c| c.id == ctx.client_id && c.enabled)
            .ok_or_else(|| RouteError::Forbidden("unknown or disabled client profile".into()))?;

        let exposure = snap
            .exposures
            .iter()
            .find(|e| e.enabled && e.client_id == client.id && e.model_name == ctx.requested_model);

        if !client.allow_all_models && exposure.is_none() {
            return Err(RouteError::Forbidden(format!(
                "model '{}' is not exposed to client '{}'",
                ctx.requested_model, client.name
            )));
        }

        let matched_voice_alias = ctx.requested_voice.as_ref().and_then(|v| {
            snap.voice_aliases
                .iter()
                .find(|va| va.enabled && va.alias_name == *v && enabled_backends.contains_key(va.backend_id.as_str()))
        });

        let mut merged_params = client.default_params.clone();

        // For /v1/audio/speech, if a voice alias explicitly pins a backend/model, honor it first
        let (backend_id, upstream_model) = if ctx.endpoint == "/v1/audio/speech"
            && matched_voice_alias.is_some()
        {
            let va = matched_voice_alias.unwrap();
            if let Some(ex) = exposure {
                merge_json_obj(&mut merged_params, &ex.param_overrides);
            }
            let um = va
                .upstream_model
                .clone()
                .unwrap_or_else(|| ctx.requested_model.clone());
            (va.backend_id.clone(), um)
        } else if let Some(ex) = exposure {
            merge_json_obj(&mut merged_params, &ex.param_overrides);
            if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
                (bid.clone(), um.clone())
            } else if let Some(a) = snap
                .model_aliases
                .iter()
                .find(|a| a.enabled && a.alias_name == ctx.requested_model)
            {
                merge_json_obj(&mut merged_params, &a.default_params);
                merge_json_obj(&mut merged_params, &ex.param_overrides);
                (a.backend_id.clone(), a.upstream_model.clone())
            } else if let Some(d) = snap.discovered_models.iter().find(|d| {
                d.upstream_id == ctx.requested_model
                    && enabled_backends.contains_key(d.backend_id.as_str())
            }) {
                (d.backend_id.clone(), d.upstream_id.clone())
            } else {
                return Err(RouteError::NotFound(format!(
                    "model '{}' not found on any enabled backend",
                    ctx.requested_model
                )));
            }
        } else if let Some(a) = snap
            .model_aliases
            .iter()
            .find(|a| a.enabled && a.alias_name == ctx.requested_model)
        {
            merge_json_obj(&mut merged_params, &a.default_params);
            (a.backend_id.clone(), a.upstream_model.clone())
        } else if let Some(va) = matched_voice_alias {
            let um = va
                .upstream_model
                .clone()
                .unwrap_or_else(|| ctx.requested_model.clone());
            (va.backend_id.clone(), um)
        } else if let Some(d) = snap.discovered_models.iter().find(|d| {
            d.upstream_id == ctx.requested_model
                && enabled_backends.contains_key(d.backend_id.as_str())
        }) {
            (d.backend_id.clone(), d.upstream_id.clone())
        } else {
            return Err(RouteError::NotFound(format!(
                "model '{}' not found",
                ctx.requested_model
            )));
        };

        let backend = enabled_backends
            .get(backend_id.as_str())
            .copied()
            .ok_or_else(|| {
                RouteError::BackendOffline(format!(
                    "backend '{}' is disabled or missing",
                    backend_id
                ))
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

fn merge_json_obj(dst: &mut Value, src: &Value) {
    if let (Some(d), Some(s)) = (dst.as_object_mut(), src.as_object()) {
        for (k, v) in s {
            d.insert(k.clone(), v.clone());
        }
    }
}

fn resolve_client(state: &AppState, headers: &HeaderMap) -> Result<ClientProfile, Response> {
    let snap = state.db.snapshot();

    if let Some(token) = extract_bearer(headers) {
        if let Some(key) = state.db.authenticate_key(&token) {
            if let Some(cid) = key.client_id {
                if let Some(cp) = snap.clients.iter().find(|c| c.id == cid) {
                    if cp.enabled {
                        return Ok(cp.clone());
                    }
                    return Err(json_err(StatusCode::FORBIDDEN, "client profile disabled"));
                }
            }
            if key.role == "admin" {
                if let Some(cp) = snap.clients.iter().find(|c| c.name == "default" && c.enabled) {
                    return Ok(cp.clone());
                }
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
        && !id.contains("..")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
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
        let alias = snap
            .model_aliases
            .iter()
            .find(|a| a.enabled && a.alias_name == ex.model_name);
        let disc = snap.discovered_models.iter().find(|d| {
            if !enabled_backends.contains_key(d.backend_id.as_str()) {
                return false;
            }
            if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
                d.backend_id == *bid && d.upstream_id == *um
            } else if let Some(a) = alias {
                d.backend_id == a.backend_id && d.upstream_id == a.upstream_model
            } else {
                d.upstream_id == ex.model_name
            }
        });

        let ctx = ex
            .context_override
            .or_else(|| alias.and_then(|a| a.context_override))
            .or_else(|| disc.and_then(|d| d.context_length));
        let max_out = disc.and_then(|d| d.max_output_tokens);
        let modality = alias
            .map(|a| a.modality.as_str())
            .or_else(|| disc.map(|d| d.modality.as_str()))
            .unwrap_or("text");
        let owner = disc
            .and_then(|d| enabled_backends.get(d.backend_id.as_str()).copied())
            .unwrap_or("uem");

        data.push(build_enriched_model_json(
            &ex.model_name,
            owner,
            modality,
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
            let ctx = a.context_override.or_else(|| disc.and_then(|d| d.context_length));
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

        let default_params_list = vec![
            "temperature".to_string(),
            "top_p".to_string(),
            "max_tokens".to_string(),
            "stop".to_string(),
            "seed".to_string(),
            "tools".to_string(),
            "tool_choice".to_string(),
        ];

        for d in snap
            .discovered_models
            .iter()
            .filter(|d| enabled_backends.contains_key(d.backend_id.as_str()))
        {
            if seen.contains(&d.upstream_id) {
                continue;
            }
            let owner = enabled_backends
                .get(d.backend_id.as_str())
                .copied()
                .unwrap_or("uem");
            let (in_m, out_m) = match d.modality.as_str() {
                "image" => (vec!["text".into(), "image".into()], vec!["image".into()]),
                "video" => (vec!["text".into(), "image".into()], vec!["video".into()]),
                "tts" => (vec!["text".into()], vec!["audio".into()]),
                "asr" => (vec!["audio".into()], vec!["text".into()]),
                _ => (vec!["text".into(), "image".into()], vec!["text".into()]),
            };
            data.push(build_enriched_model_json(
                &d.upstream_id,
                owner,
                &d.modality,
                d.context_length,
                d.max_output_tokens,
                &in_m,
                &out_m,
                &default_params_list,
            ));
            seen.insert(d.upstream_id.clone());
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
    let enabled_tts_ids: HashSet<&str> = snap
        .backends
        .iter()
        .filter(|b| b.enabled && b.kind == "tts")
        .map(|b| b.id.as_str())
        .collect();

    // If client restricts models, collect the backend IDs of its exposed TTS models
    let allowed_backend_ids: Option<HashSet<&str>> = if client.allow_all_models {
        None
    } else {
        let mut set = HashSet::new();
        for ex in snap
            .exposures
            .iter()
            .filter(|e| e.enabled && e.client_id == client.id)
        {
            if let Some(ref bid) = ex.backend_id {
                if enabled_tts_ids.contains(bid.as_str()) {
                    set.insert(bid.as_str());
                }
            } else if let Some(a) = snap
                .model_aliases
                .iter()
                .find(|a| a.enabled && a.alias_name == ex.model_name)
            {
                if enabled_tts_ids.contains(a.backend_id.as_str()) {
                    set.insert(a.backend_id.as_str());
                }
            } else if let Some(d) = snap
                .discovered_models
                .iter()
                .find(|d| d.upstream_id == ex.model_name && enabled_tts_ids.contains(d.backend_id.as_str()))
            {
                set.insert(d.backend_id.as_str());
            }
        }
        Some(set)
    };

    let backend_allowed = |bid: &str| {
        enabled_tts_ids.contains(bid)
            && allowed_backend_ids
                .as_ref()
                .map(|s| s.contains(bid))
                .unwrap_or(true)
    };

    let mut voices: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for va in snap
        .voice_aliases
        .iter()
        .filter(|v| v.enabled && backend_allowed(&v.backend_id))
    {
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
    if requested_model.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "missing 'model' field in request body");
    }

    let requested_voice = payload
        .get("voice")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let is_stream = payload
        .get("stream")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);

    let capture_enabled =
        client.capture_bodies || state.db.snapshot().settings.global_capture_bodies;
    let raw_req_str = if capture_enabled {
        truncate_str(&serde_json::to_string(&payload).unwrap_or_default(), MAX_CAPTURE_BYTES)
    } else {
        String::new()
    };

    // Always pass payload_preview into RouteRequestContext so future decision-model routers
    // work even when body capture is disabled.
    let rctx = RouteRequestContext {
        request_id: req_id.clone(),
        client_id: client.id.clone(),
        client_name: client.name.clone(),
        endpoint: endpoint_path.to_string(),
        requested_model: requested_model.clone(),
        requested_voice: requested_voice.clone(),
        payload_preview: Some(payload.clone()),
    };

    let decision = match state.router.resolve(&rctx).await {
        Ok(d) => d,
        Err(RouteError::NotFound(m)) => return json_err(StatusCode::NOT_FOUND, &m),
        Err(RouteError::Forbidden(m)) => return json_err(StatusCode::FORBIDDEN, &m),
        Err(RouteError::BackendOffline(m)) => return json_err(StatusCode::BAD_GATEWAY, &m),
        Err(RouteError::Internal(m)) => return json_err(StatusCode::INTERNAL_SERVER_ERROR, &m),
    };

    match state
        .interceptor
        .pre_forward(&rctx, &decision, Some(&payload))
        .await
    {
        InterceptAction::Allow(Some(modified)) => payload = modified,
        InterceptAction::Allow(None) => {}
        InterceptAction::Block { status, reason } => {
            let st = StatusCode::from_u16(status).unwrap_or(StatusCode::FORBIDDEN);
            return json_err(st, &reason);
        }
    }

    if let Some(obj) = payload.as_object_mut() {
        obj.insert("model".into(), json!(decision.upstream_model));
        if let Some(ref uv) = decision.upstream_voice {
            obj.insert("voice".into(), json!(uv));
        }
        if let Some(ov) = decision.param_overrides.as_object() {
            for (k, v) in ov {
                if let Some(force_key) = k.strip_prefix('!') {
                    obj.insert(force_key.to_string(), v.clone());
                } else if !obj.contains_key(k) {
                    obj.insert(k.clone(), v.clone());
                }
            }
        }
    }

    let rewritten_req_str = if capture_enabled {
        truncate_str(&serde_json::to_string(&payload).unwrap_or_default(), MAX_CAPTURE_BYTES)
    } else {
        String::new()
    };

    let upstream_url = format!(
        "{}{}",
        decision.backend_base_url.trim_end_matches('/'),
        endpoint_path
    );
    let mut ub = state.http.post(&upstream_url).json(&payload);
    if let Some(ref k) = decision.backend_api_key {
        if !k.is_empty() {
            ub = ub.bearer_auth(k);
        }
    }

    let upstream_resp = match ub.send().await {
        Ok(r) => r,
        Err(e) => {
            let err_msg = format!("upstream error: {e}");
            let total_ms = start.elapsed().as_millis() as u64;
            state.telemetry.record_request(
                &RequestLogEntry {
                    id: 0,
                    ts,
                    request_id: req_id,
                    client_name: client.name,
                    endpoint: endpoint_path.to_string(),
                    requested_model,
                    backend_id: decision.backend_name,
                    upstream_model: decision.upstream_model,
                    voice_in: requested_voice,
                    voice_out: decision.upstream_voice,
                    stream: is_stream,
                    status: 502,
                    ttft_ms: None,
                    total_ms,
                    prompt_tokens: None,
                    completion_tokens: None,
                    error: Some(err_msg.clone()),
                    has_body: false,
                },
                None,
            );
            return json_err(StatusCode::BAD_GATEWAY, &err_msg);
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

    let is_binary = content_type.starts_with("audio/")
        || content_type.starts_with("image/")
        || content_type.starts_with("video/")
        || content_type == "application/octet-stream";

    if is_stream || content_type.contains("text/event-stream") || is_binary {
        let mut upstream_stream = upstream_resp.bytes_stream();
        let state_bg = state.clone();
        let endpoint_owned = endpoint_path.to_string();
        let ct_owned = content_type.clone();

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
        tokio::spawn(async move {
            let mut ttft_ms: Option<u64> = None;
            let mut captured_resp = Vec::<u8>::new();
            let mut total_bytes: usize = 0;
            let mut sse_parser = SseUsageParser::default();

            while let Some(chunk_res) = upstream_stream.next().await {
                match chunk_res {
                    Ok(chunk) => {
                        if ttft_ms.is_none() && !chunk.is_empty() {
                            ttft_ms = Some(start.elapsed().as_millis() as u64);
                        }
                        total_bytes += chunk.len();
                        if !is_binary {
                            sse_parser.feed(&chunk);
                            if capture_enabled && captured_resp.len() < MAX_CAPTURE_BYTES {
                                let take = (MAX_CAPTURE_BYTES - captured_resp.len()).min(chunk.len());
                                captured_resp.extend_from_slice(&chunk[..take]);
                            }
                        }
                        if tx.send(Ok(chunk)).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx
                            .send(Err(std::io::Error::new(std::io::ErrorKind::Other, e)))
                            .await;
                        break;
                    }
                }
            }
            sse_parser.finish();

            let total_ms = start.elapsed().as_millis() as u64;
            let resp_text = if capture_enabled {
                if is_binary {
                    format!("<binary {ct_owned}, {total_bytes} bytes>")
                } else {
                    String::from_utf8_lossy(&captured_resp).to_string()
                }
            } else {
                String::new()
            };

            state_bg
                .interceptor
                .post_response(
                    &rctx,
                    &decision,
                    status_u16,
                    if !resp_text.is_empty() {
                        Some(&resp_text)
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
                    endpoint: endpoint_owned.clone(),
                    requested_model: requested_model.clone(),
                    upstream_model: decision.upstream_model.clone(),
                    raw_request: raw_req_str,
                    rewritten_request: rewritten_req_str,
                    raw_response: resp_text,
                    status: status_u16,
                    ttft_ms,
                    total_ms,
                })
            } else {
                None
            };

            state_bg.telemetry.record_request(
                &RequestLogEntry {
                    id: 0,
                    ts,
                    request_id: req_id,
                    client_name: client.name,
                    endpoint: endpoint_owned,
                    requested_model,
                    backend_id: decision.backend_name,
                    upstream_model: decision.upstream_model,
                    voice_in: requested_voice,
                    voice_out: decision.upstream_voice,
                    stream: is_stream,
                    status: status_u16,
                    ttft_ms,
                    total_ms,
                    prompt_tokens: sse_parser.prompt_tokens,
                    completion_tokens: sse_parser.completion_tokens,
                    error: if status_u16 >= 400 {
                        Some(format!("HTTP {status_u16}"))
                    } else {
                        None
                    },
                    has_body: body_cap.is_some(),
                },
                body_cap,
            );
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        let mut resp = Response::new(Body::from_stream(stream));
        *resp.status_mut() = status;
        copy_safe_upstream_headers(&upstream_headers, resp.headers_mut());
        return resp;
    }

    // Non-streaming JSON response (fail with 502 on read error instead of empty 200 OK)
    let bytes = match upstream_resp.bytes().await {
        Ok(b) => b,
        Err(e) => return json_err(StatusCode::BAD_GATEWAY, &format!("upstream read error: {e}")),
    };
    let total_ms = start.elapsed().as_millis() as u64;
    let resp_str = String::from_utf8_lossy(&bytes).to_string();

    // Record video job ownership on POST /v1/videos/generations
    if endpoint_path == "/v1/videos/generations" && status_u16 < 400 {
        if let Ok(v) = serde_json::from_str::<Value>(&resp_str) {
            if let Some(jid) = v
                .get("id")
                .or_else(|| v.get("job_id"))
                .and_then(|x| x.as_str())
            {
                if is_valid_job_id(jid) {
                    state
                        .telemetry
                        .record_video_job(jid, &decision.backend_id, &client.id);
                }
            }
        }
    }

    let (prompt_tokens, completion_tokens) = serde_json::from_str::<Value>(&resp_str)
        .ok()
        .and_then(|v| {
            v.get("usage").map(|u| {
                (
                    u.get("prompt_tokens").and_then(|x| x.as_u64()),
                    u.get("completion_tokens").and_then(|x| x.as_u64()),
                )
            })
        })
        .unwrap_or((None, None));

    let resp_capped = truncate_str(&resp_str, MAX_CAPTURE_BYTES);
    state
        .interceptor
        .post_response(&rctx, &decision, status_u16, Some(&resp_capped))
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
            ttft_ms: Some(total_ms),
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
            backend_id: decision.backend_name,
            upstream_model: decision.upstream_model,
            voice_in: requested_voice,
            voice_out: decision.upstream_voice,
            stream: false,
            status: status_u16,
            ttft_ms: Some(total_ms),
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

/// Multipart proxy for `/v1/audio/transcriptions` and `/v1/images/edits`.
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

    let mut fields: Vec<(String, Option<String>, Option<String>, Vec<u8>)> = Vec::new();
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
                        return json_err(
                            StatusCode::BAD_REQUEST,
                            &format!("multipart read error: {e}"),
                        );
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
                return json_err(status, &format!("multipart parse error: {e}"));
            }
        }
    }

    if requested_model.is_empty() {
        return json_err(StatusCode::BAD_REQUEST, "missing 'model' field in multipart form");
    }

    let rctx = RouteRequestContext {
        request_id: req_id.clone(),
        client_id: client.id.clone(),
        client_name: client.name.clone(),
        endpoint: endpoint_path.to_string(),
        requested_model: requested_model.clone(),
        requested_voice: None,
        payload_preview: Some(json!({ "model": requested_model, "multipart_fields": fields.len() })),
    };

    let decision = match state.router.resolve(&rctx).await {
        Ok(d) => d,
        Err(RouteError::NotFound(m)) => return json_err(StatusCode::NOT_FOUND, &m),
        Err(RouteError::Forbidden(m)) => return json_err(StatusCode::FORBIDDEN, &m),
        Err(RouteError::BackendOffline(m)) => return json_err(StatusCode::BAD_GATEWAY, &m),
        Err(RouteError::Internal(m)) => return json_err(StatusCode::INTERNAL_SERVER_ERROR, &m),
    };

    if let InterceptAction::Block { status, reason } = state
        .interceptor
        .pre_forward(&rctx, &decision, rctx.payload_preview.as_ref())
        .await
    {
        let st = StatusCode::from_u16(status).unwrap_or(StatusCode::FORBIDDEN);
        return json_err(st, &reason);
    }

    let mut form = reqwest::multipart::Form::new();
    let mut summary_parts = Vec::new();
    let mut present_keys: HashSet<String> = HashSet::new();

    for (name, file_name, ct, data) in fields {
        present_keys.insert(name.clone());
        let is_binary_part = file_name.is_some()
            || matches!(name.as_str(), "file" | "image" | "mask")
            || ct
                .as_deref()
                .map(|m| !m.starts_with("text/") && m != "application/json")
                .unwrap_or(false);

        if name == "model" {
            form = form.text("model", decision.upstream_model.clone());
            summary_parts.push(format!("model={}->{}", requested_model, decision.upstream_model));
        } else if is_binary_part {
            let len = data.len();
            let fname = file_name.unwrap_or_else(|| format!("{name}.bin"));
            let mut part = reqwest::multipart::Part::bytes(data).file_name(fname.clone());
            if let Some(ref mime) = ct {
                match part.mime_str(mime) {
                    Ok(p) => part = p,
                    Err(_) => return json_err(StatusCode::BAD_REQUEST, "invalid part mime type"),
                }
            }
            form = form.part(name.clone(), part);
            summary_parts.push(format!("{name}=<file:{fname} {len}B>"));
        } else {
            let txt = String::from_utf8_lossy(&data).to_string();
            summary_parts.push(format!("{name}={txt}"));
            form = form.text(name, txt);
        }
    }

    // Apply scalar default param overrides to multipart forms when not already set
    if let Some(ov) = decision.param_overrides.as_object() {
        for (k, v) in ov {
            let key = k.strip_prefix('!').unwrap_or(k.as_str());
            if !present_keys.contains(key) {
                let s = match v {
                    Value::String(st) => st.clone(),
                    other => other.to_string(),
                };
                form = form.text(key.to_string(), s);
            }
        }
    }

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

    let resp = match ub.send().await {
        Ok(r) => r,
        Err(e) => return json_err(StatusCode::BAD_GATEWAY, &format!("upstream error: {e}")),
    };

    let status_u16 = resp.status().as_u16();
    let status = StatusCode::from_u16(status_u16).unwrap_or(StatusCode::BAD_GATEWAY);
    let upstream_headers = resp.headers().clone();
    let content_type = upstream_headers
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(e) => return json_err(StatusCode::BAD_GATEWAY, &format!("upstream read error: {e}")),
    };
    let total_ms = start.elapsed().as_millis() as u64;

    let resp_preview = if content_type.starts_with("image/") || content_type.starts_with("audio/") {
        format!("<binary {content_type}, {} bytes>", bytes.len())
    } else {
        truncate_str(&String::from_utf8_lossy(&bytes), MAX_CAPTURE_BYTES)
    };

    state
        .interceptor
        .post_response(&rctx, &decision, status_u16, Some(&resp_preview))
        .await;

    let capture_enabled =
        client.capture_bodies || state.db.snapshot().settings.global_capture_bodies;
    let body_cap = if capture_enabled {
        let req_sum = truncate_str(&summary_parts.join(", "), MAX_CAPTURE_BYTES);
        Some(BodyCapture {
            request_id: req_id.clone(),
            ts: ts.clone(),
            client_name: client.name.clone(),
            endpoint: endpoint_path.to_string(),
            requested_model: requested_model.clone(),
            upstream_model: decision.upstream_model.clone(),
            raw_request: req_sum.clone(),
            rewritten_request: req_sum,
            raw_response: resp_preview,
            status: status_u16,
            ttft_ms: Some(total_ms),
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
            backend_id: decision.backend_name,
            upstream_model: decision.upstream_model,
            voice_in: None,
            voice_out: None,
            stream: false,
            status: status_u16,
            ttft_ms: Some(total_ms),
            total_ms,
            prompt_tokens: None,
            completion_tokens: None,
            error: if status_u16 >= 400 {
                Some(format!("HTTP {status_u16}"))
            } else {
                None
            },
            has_body: body_cap.is_some(),
        },
        body_cap,
    );

    let mut out = Response::new(Body::from(bytes));
    *out.status_mut() = status;
    copy_safe_upstream_headers(&upstream_headers, out.headers_mut());
    out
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

/// `GET /v1/videos/generations/{id}` — validates job_id and enforces job ownership.
pub async fn handle_videos_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };
    if !is_valid_job_id(&job_id) {
        return json_err(StatusCode::BAD_REQUEST, "invalid video job id");
    }

    let snap = state.db.snapshot();
    // Prefer tracked (job_id -> backend_id, client_id) ownership record
    let target_backend = if let Some((bid, owner_cid)) = state.telemetry.lookup_video_job(&job_id) {
        if owner_cid != client.id {
            return json_err(StatusCode::FORBIDDEN, "video job belongs to another client");
        }
        snap.backends
            .iter()
            .find(|b| b.enabled && b.id == bid)
            .cloned()
    } else {
        None
    };

    let Some(b) = target_backend else {
        return json_err(StatusCode::NOT_FOUND, &format!("video job '{job_id}' not found"));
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
    match req.send().await {
        Ok(resp) => {
            let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let hdrs = resp.headers().clone();
            match resp.bytes().await {
                Ok(bytes) => {
                    let mut out = Response::new(Body::from(bytes));
                    *out.status_mut() = status;
                    copy_safe_upstream_headers(&hdrs, out.headers_mut());
                    out
                }
                Err(e) => json_err(StatusCode::BAD_GATEWAY, &format!("upstream read error: {e}")),
            }
        }
        Err(e) => json_err(StatusCode::BAD_GATEWAY, &format!("upstream error: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(!is_valid_job_id("../admin/status"));
        assert!(!is_valid_job_id("abc?foo=1"));
        assert!(!is_valid_job_id(""));
    }
}
