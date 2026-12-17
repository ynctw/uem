use super::stream::{spawn_stream_pump, PumpCfg};
use super::{
    copy_safe_upstream_headers, extract_headers_map, is_binary_content_type, is_valid_job_id,
    json_err, record_error_telemetry, resolve_client,
    sanitize_upstream_err, stream_budget_full, take_stream_slot, truncate_str, AppState, StreamGuard, DEFAULT_HEADER_TIMEOUT_SECS, MAX_CAPTURE_BYTES, MAX_NONSTREAM_RESPONSE_BYTES, MAX_USAGE_PARSE_BYTES,
};
use crate::telemetry::{BodyCapture, RequestLogEntry};
use crate::traits::{InterceptAction, RouteError, RouteRequestContext};
use axum::{
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::Response,
    Json,
};
use chrono::Utc;
use serde_json::{json, Value};
use bytes::Bytes;
use futures_util::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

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
                    .map_err(|e| crate::db::DbError::internal(format!("video job task join error: {e}")))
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
                            e.to_string(),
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


pub async fn handle_images_generations(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/images/generations", payload).await
}


pub async fn handle_videos_generations(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<Value>,
) -> Response {
    proxy_json_endpoint(state, headers, "/v1/videos/generations", payload).await
}
