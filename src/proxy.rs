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
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use bytes::Bytes;
use chrono::Utc;
use futures_util::StreamExt;
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

pub struct AppState {
    pub config: crate::config::RuntimeConfig,
    pub db: ConfigDb,
    pub telemetry: TelemetryStore,
    pub http: Client,
    pub router: Arc<dyn RouteResolver>,
    pub interceptor: Arc<dyn TrafficInterceptor>,
}

/// v1 strict deterministic router: resolves explicit client exposures, model aliases,
/// voice aliases, or direct passthrough matches—zero hidden failover or auto-routing.
pub struct DeterministicRouteResolver {
    pub db: ConfigDb,
}

#[async_trait]
impl RouteResolver for DeterministicRouteResolver {
    async fn resolve(&self, ctx: &RouteRequestContext) -> Result<RouteDecision, RouteError> {
        let backends = self.db.list_backends();
        let client = self
            .db
            .get_client(&ctx.client_id)
            .ok_or_else(|| RouteError::Forbidden("unknown client profile".into()))?;
        let exposures = self.db.list_client_exposures(Some(&client.id));
        let aliases = self.db.list_model_aliases();
        let discovered = self.db.list_discovered_models();
        let voice_aliases = self.db.list_voice_aliases();

        let exposure = exposures
            .iter()
            .find(|e| e.enabled && e.model_name == ctx.requested_model);

        if !client.allow_all_models && exposure.is_none() {
            return Err(RouteError::Forbidden(format!(
                "model '{}' is not exposed to client '{}'",
                ctx.requested_model, client.name
            )));
        }

        // Resolve voice alias first if present (TTS)
        let matched_voice_alias = ctx.requested_voice.as_ref().and_then(|v| {
            voice_aliases
                .iter()
                .find(|va| va.enabled && va.alias_name == *v)
        });

        let mut merged_params = client.default_params.clone();

        // 1. Explicit backend+upstream on client exposure
        let (backend_id, upstream_model) = if let Some(ex) = exposure {
            merge_json_obj(&mut merged_params, &ex.param_overrides);
            if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
                (bid.clone(), um.clone())
            } else if let Some(a) = aliases
                .iter()
                .find(|a| a.enabled && a.alias_name == ctx.requested_model)
            {
                merge_json_obj(&mut merged_params, &a.default_params);
                merge_json_obj(&mut merged_params, &ex.param_overrides);
                (a.backend_id.clone(), a.upstream_model.clone())
            } else if let Some(d) = discovered
                .iter()
                .find(|d| d.upstream_id == ctx.requested_model)
            {
                (d.backend_id.clone(), d.upstream_id.clone())
            } else {
                return Err(RouteError::NotFound(format!(
                    "model '{}' not found on any enabled backend",
                    ctx.requested_model
                )));
            }
        } else if let Some(a) = aliases
            .iter()
            .find(|a| a.enabled && a.alias_name == ctx.requested_model)
        {
            // 2. Global model alias
            merge_json_obj(&mut merged_params, &a.default_params);
            (a.backend_id.clone(), a.upstream_model.clone())
        } else if let Some(va) = matched_voice_alias {
            // 3. Voice alias carrying a backend/model mapping
            let um = va
                .upstream_model
                .clone()
                .unwrap_or_else(|| ctx.requested_model.clone());
            (va.backend_id.clone(), um)
        } else if let Some(d) = discovered
            .iter()
            .find(|d| d.upstream_id == ctx.requested_model)
        {
            // 4. Direct passthrough to discovered upstream model
            (d.backend_id.clone(), d.upstream_id.clone())
        } else {
            return Err(RouteError::NotFound(format!(
                "model '{}' not found",
                ctx.requested_model
            )));
        };

        let backend = backends
            .into_iter()
            .find(|b| b.id == backend_id && b.enabled)
            .ok_or_else(|| {
                RouteError::BackendOffline(format!("backend '{}' is disabled or missing", backend_id))
            })?;

        let upstream_voice = matched_voice_alias
            .map(|va| va.upstream_voice.clone())
            .or_else(|| ctx.requested_voice.clone());

        Ok(RouteDecision {
            backend_id: backend.id,
            backend_name: backend.name,
            backend_base_url: backend.base_url,
            backend_api_key: backend.api_key,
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
    if let Some(token) = extract_bearer(headers) {
        if let Some(key) = state.db.authenticate_key(&token) {
            if let Some(cid) = key.client_id {
                if let Some(cp) = state.db.get_client(&cid) {
                    if cp.enabled {
                        return Ok(cp);
                    }
                    return Err(json_err(StatusCode::FORBIDDEN, "client profile disabled"));
                }
            }
            // Admin key calling /v1/* uses default client profile
            if key.role == "admin" {
                if let Some(cp) = state
                    .db
                    .list_clients()
                    .into_iter()
                    .find(|c| c.name == "default")
                {
                    return Ok(cp);
                }
            }
        }
        return Err(json_err(StatusCode::UNAUTHORIZED, "invalid API key"));
    }

    // If no client keys exist yet, allow unauthenticated access on default profile for easy first-run testing
    let has_client_keys = state
        .db
        .list_api_keys()
        .iter()
        .any(|k| k.role == "client" && k.enabled);
    if !has_client_keys {
        if let Some(cp) = state
            .db
            .list_clients()
            .into_iter()
            .find(|c| c.name == "default" && c.enabled)
        {
            return Ok(cp);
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

/// `GET /v1/models` — returns per-client curated + metadata-enriched model catalog.
pub async fn handle_list_models(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };

    let backends = state.db.list_backends();
    let backend_map: std::collections::HashMap<String, String> = backends
        .iter()
        .map(|b| (b.id.clone(), b.name.clone()))
        .collect();
    let discovered = state.db.list_discovered_models();
    let aliases = state.db.list_model_aliases();
    let exposures = state.db.list_client_exposures(Some(&client.id));

    let mut data: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    // 1. Explicit client exposures (carry per-client metadata enrichment)
    for ex in exposures.iter().filter(|e| e.enabled) {
        let alias = aliases.iter().find(|a| a.alias_name == ex.model_name);
        let disc = discovered.iter().find(|d| {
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
            .and_then(|d| backend_map.get(&d.backend_id))
            .map(|s| s.as_str())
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

    // 2. If allow_all_models, append enabled global aliases + discovered passthrough models
    if client.allow_all_models {
        for a in aliases.iter().filter(|a| a.enabled) {
            if seen.contains(&a.alias_name) {
                continue;
            }
            let disc = discovered
                .iter()
                .find(|d| d.backend_id == a.backend_id && d.upstream_id == a.upstream_model);
            let ctx = a.context_override.or_else(|| disc.and_then(|d| d.context_length));
            let owner = backend_map
                .get(&a.backend_id)
                .map(|s| s.as_str())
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

        for d in &discovered {
            if seen.contains(&d.upstream_id) {
                continue;
            }
            let owner = backend_map
                .get(&d.backend_id)
                .map(|s| s.as_str())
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

/// `GET /v1/audio/voices` and `GET /v1/voices` — unified downstream voice schema.
pub async fn handle_list_voices(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = resolve_client(&state, &headers) {
        return r;
    }

    let backends = state.db.list_backends();
    let discovered = state.db.list_discovered_voices();
    let aliases = state.db.list_voice_aliases();
    let mut voices: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for va in aliases.iter().filter(|v| v.enabled) {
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

    for b in backends.iter().filter(|b| b.enabled && b.kind == "tts") {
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

    for dv in &discovered {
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

/// Unified JSON inference handler for `/v1/chat/completions`, `/v1/completions`,
/// `/v1/embeddings`, `/v1/audio/speech`, `/v1/images/generations`, `/v1/videos/generations`.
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
        client.capture_bodies || state.db.get_dynamic_settings().global_capture_bodies;
    let raw_req_str = if capture_enabled {
        serde_json::to_string(&payload).unwrap_or_default()
    } else {
        String::new()
    };

    let rctx = RouteRequestContext {
        request_id: req_id.clone(),
        client_id: client.id.clone(),
        client_name: client.name.clone(),
        endpoint: endpoint_path.to_string(),
        requested_model: requested_model.clone(),
        requested_voice: requested_voice.clone(),
        payload_preview: if capture_enabled {
            Some(payload.clone())
        } else {
            None
        },
    };

    let decision = match state.router.resolve(&rctx).await {
        Ok(d) => d,
        Err(RouteError::NotFound(m)) => return json_err(StatusCode::NOT_FOUND, &m),
        Err(RouteError::Forbidden(m)) => return json_err(StatusCode::FORBIDDEN, &m),
        Err(RouteError::BackendOffline(m)) => return json_err(StatusCode::BAD_GATEWAY, &m),
        Err(RouteError::Internal(m)) => return json_err(StatusCode::INTERNAL_SERVER_ERROR, &m),
    };

    // Apply interceptor seam (future decision-model safety shim)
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

    // Rewrite model, voice, and apply client/alias default param overrides (caller still wins if explicit?
    // overrides apply when key is absent OR prefixed with `!` to force-override)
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
        serde_json::to_string(&payload).unwrap_or_default()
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
    let content_type = upstream_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();

    let is_binary = content_type.starts_with("audio/")
        || content_type.starts_with("image/")
        || content_type.starts_with("video/")
        || content_type == "application/octet-stream";

    // Zero-buffered streaming pass-through (SSE or audio stream)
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
            let mut prompt_tokens: Option<u64> = None;
            let mut completion_tokens: Option<u64> = None;
            const MAX_CAPTURE_BYTES: usize = 512 * 1024;

            while let Some(chunk_res) = upstream_stream.next().await {
                match chunk_res {
                    Ok(chunk) => {
                        if ttft_ms.is_none() && !chunk.is_empty() {
                            ttft_ms = Some(start.elapsed().as_millis() as u64);
                        }
                        total_bytes += chunk.len();
                        if !is_binary {
                            // Lightweight scan for usage tokens in SSE chunks
                            if let Ok(s) = std::str::from_utf8(&chunk) {
                                if s.contains("\"usage\"") {
                                    for line in s.lines() {
                                        if let Some(j) = line.strip_prefix("data: ") {
                                            if let Ok(v) = serde_json::from_str::<Value>(j) {
                                                if let Some(u) = v.get("usage") {
                                                    prompt_tokens = u.get("prompt_tokens").and_then(|x| x.as_u64()).or(prompt_tokens);
                                                    completion_tokens = u.get("completion_tokens").and_then(|x| x.as_u64()).or(completion_tokens);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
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
                        let _ = tx.send(Err(std::io::Error::new(std::io::ErrorKind::Other, e))).await;
                        break;
                    }
                }
            }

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
                    if capture_enabled { Some(&resp_text) } else { None },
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
        });

        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        let mut resp = Response::new(Body::from_stream(stream));
        *resp.status_mut() = status;
        if let Ok(hv) = HeaderValue::from_str(&content_type) {
            resp.headers_mut().insert(axum::http::header::CONTENT_TYPE, hv);
        }
        return resp;
    }

    // Non-streaming JSON response
    let bytes = upstream_resp.bytes().await.unwrap_or_default();
    let total_ms = start.elapsed().as_millis() as u64;
    let resp_str = String::from_utf8_lossy(&bytes).to_string();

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

    state
        .interceptor
        .post_response(
            &rctx,
            &decision,
            status_u16,
            if capture_enabled { Some(&resp_str) } else { None },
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
            raw_response: resp_str,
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
    if let Ok(hv) = HeaderValue::from_str(&content_type) {
        resp.headers_mut().insert(axum::http::header::CONTENT_TYPE, hv);
    }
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

    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        let file_name = field.file_name().map(|s| s.to_string());
        let ct = field.content_type().map(|s| s.to_string());
        let data = match field.bytes().await {
            Ok(b) => b.to_vec(),
            Err(e) => return json_err(StatusCode::BAD_REQUEST, &format!("multipart read error: {e}")),
        };
        if name == "model" {
            requested_model = String::from_utf8_lossy(&data).trim().to_string();
        }
        fields.push((name, file_name, ct, data));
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
        payload_preview: None,
    };

    let decision = match state.router.resolve(&rctx).await {
        Ok(d) => d,
        Err(RouteError::NotFound(m)) => return json_err(StatusCode::NOT_FOUND, &m),
        Err(RouteError::Forbidden(m)) => return json_err(StatusCode::FORBIDDEN, &m),
        Err(RouteError::BackendOffline(m)) => return json_err(StatusCode::BAD_GATEWAY, &m),
        Err(RouteError::Internal(m)) => return json_err(StatusCode::INTERNAL_SERVER_ERROR, &m),
    };

    let mut form = reqwest::multipart::Form::new();
    let mut summary_parts = Vec::new();
    for (name, file_name, ct, data) in fields {
        if name == "model" {
            form = form.text("model", decision.upstream_model.clone());
            summary_parts.push(format!("model={}->{}", requested_model, decision.upstream_model));
        } else if let Some(fname) = file_name {
            let len = data.len();
            let mut part = reqwest::multipart::Part::bytes(data).file_name(fname.clone());
            if let Some(ref mime) = ct {
                if let Ok(p) = part.mime_str(mime) {
                    part = p;
                } else {
                    return json_err(StatusCode::BAD_REQUEST, "invalid part mime type");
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
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let bytes = resp.bytes().await.unwrap_or_default();
    let total_ms = start.elapsed().as_millis() as u64;

    let capture_enabled =
        client.capture_bodies || state.db.get_dynamic_settings().global_capture_bodies;
    let body_cap = if capture_enabled {
        let resp_preview = if content_type.starts_with("image/") || content_type.starts_with("audio/") {
            format!("<binary {content_type}, {} bytes>", bytes.len())
        } else {
            String::from_utf8_lossy(&bytes).to_string()
        };
        Some(BodyCapture {
            request_id: req_id.clone(),
            ts: ts.clone(),
            client_name: client.name.clone(),
            endpoint: endpoint_path.to_string(),
            requested_model: requested_model.clone(),
            upstream_model: decision.upstream_model.clone(),
            raw_request: summary_parts.join(", "),
            rewritten_request: summary_parts.join(", "),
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
    if let Ok(hv) = HeaderValue::from_str(&content_type) {
        out.headers_mut().insert(axum::http::header::CONTENT_TYPE, hv);
    }
    out
}

// Route handlers wired in main.rs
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

/// `GET /v1/videos/generations/{id}` — polls the configured video backend for async job status.
pub async fn handle_videos_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(job_id): Path<String>,
) -> Response {
    if let Err(r) = resolve_client(&state, &headers) {
        return r;
    }
    // Query enabled video backends until one returns 200
    let video_backends: Vec<_> = state
        .db
        .list_backends()
        .into_iter()
        .filter(|b| b.enabled && b.kind == "video")
        .collect();
    if video_backends.is_empty() {
        return json_err(StatusCode::NOT_FOUND, "no enabled video backend configured");
    }
    for b in video_backends {
        let url = format!("{}/v1/videos/generations/{job_id}", b.base_url.trim_end_matches('/'));
        let mut req = state.http.get(&url);
        if let Some(ref k) = b.api_key {
            if !k.is_empty() {
                req = req.bearer_auth(k);
            }
        }
        if let Ok(resp) = req.send().await {
            if resp.status().is_success() {
                let bytes = resp.bytes().await.unwrap_or_default();
                let mut out = Response::new(Body::from(bytes));
                out.headers_mut().insert(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                return out;
            }
        }
    }
    json_err(StatusCode::NOT_FOUND, &format!("video job '{job_id}' not found"))
}
