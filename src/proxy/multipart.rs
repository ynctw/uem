use super::stream::{spawn_stream_pump, PumpCfg};
use super::{
    extract_headers_map, is_binary_content_type, json_err,
    record_client_error, record_error_telemetry, resolve_client,
    sanitize_upstream_err, stream_budget_full, take_stream_slot, truncate_str, AppState, StreamGuard, DEFAULT_HEADER_TIMEOUT_SECS, MAX_CAPTURE_BYTES,
};
use crate::traits::{InterceptAction, RouteError, RouteRequestContext};
use axum::{
    extract::{Multipart, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use chrono::Utc;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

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


pub async fn handle_audio_transcriptions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Response {
    proxy_multipart_endpoint(state, headers, "/v1/audio/transcriptions", multipart).await
}


pub async fn handle_images_edits(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Response {
    proxy_multipart_endpoint(state, headers, "/v1/images/edits", multipart).await
}
