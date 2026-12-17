use super::router::find_enabled_backend;
use super::stream::{spawn_stream_pump, PumpCfg};
use super::{
    is_valid_job_id, json_err,
    record_client_error, record_error_telemetry, resolve_client, sanitize_upstream_err,
    stream_budget_full, take_stream_slot, AppState, StreamGuard, DEFAULT_HEADER_TIMEOUT_SECS, VIRTUAL_ADMIN_CLIENT_ID,
};
use crate::traits::{RouteDecision, RouteRequestContext};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
};
use chrono::Utc;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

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
