use super::sse::SseUsageParser;
use super::{copy_safe_upstream_headers, AppState, StreamGuard, MAX_CAPTURE_BYTES};
use crate::telemetry::{BodyCapture, RequestLogEntry};
use crate::traits::{RouteDecision, RouteRequestContext};
use axum::{
    body::Body,
    http::{HeaderMap, StatusCode},
    response::Response,
};
use bytes::Bytes;
use futures_util::StreamExt;
use std::sync::Arc;
use std::time::Instant;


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
