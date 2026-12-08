use crate::db::{Backend, ConfigDb, DiscoveredModel};
use crate::telemetry::TelemetryStore;
use chrono::Utc;
use reqwest::Client;
use serde_json::{json, Value};
use std::time::Duration;

fn add_auth(req: reqwest::RequestBuilder, api_key: &Option<String>) -> reqwest::RequestBuilder {
    if let Some(k) = api_key.as_deref().filter(|s| !s.is_empty()) {
        req.bearer_auth(k)
    } else {
        req
    }
}

pub fn extract_context_from_model_json(v: &Value) -> Option<i64> {
    v.pointer("/meta/n_ctx")
        .and_then(|x| x.as_i64())
        .or_else(|| v.get("n_ctx").and_then(|x| x.as_i64()))
        .or_else(|| v.get("max_model_len").and_then(|x| x.as_i64()))
        .or_else(|| v.get("context_length").and_then(|x| x.as_i64()))
        .or_else(|| v.get("max_context").and_then(|x| x.as_i64()))
        .or_else(|| v.get("max_context_length").and_then(|x| x.as_i64()))
        .filter(|&n| n > 0)
}

fn infer_modality(backend_kind: &str, model_id: &str) -> String {
    match backend_kind {
        "tts" => "tts".to_string(),
        "asr" => "asr".to_string(),
        "image" => "image".to_string(),
        "video" => "video".to_string(),
        _ => {
            let lower = model_id.to_lowercase();
            if lower.contains("embed") || lower.contains("bge") || lower.contains("e5-") {
                "embedding".to_string()
            } else {
                "text".to_string()
            }
        }
    }
}

/// Polls a single backend for models, context lengths, and (for TTS) voices.
/// Returns `true` if any model or context length changed.
pub async fn poll_backend(
    client: &Client,
    db: &ConfigDb,
    telemetry: &TelemetryStore,
    backend: &Backend,
) -> bool {
    if !backend.enabled {
        return false;
    }
    let base = backend.base_url.trim_end_matches('/');
    let models_url = format!("{base}/v1/models");

    let req = add_auth(
        client.get(&models_url).timeout(Duration::from_secs(8)),
        &backend.api_key,
    );
    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            let msg = format!("unreachable: {e}");
            if backend.healthy {
                telemetry.record_audit("health", "discovery", &format!("{} DOWN: {}", backend.name, msg));
            }
            db.update_backend_health(&backend.id, false, Some(&msg));
            telemetry.set_backend_gauge(&backend.name, &backend.kind, false);
            return false;
        }
    };

    if !resp.status().is_success() {
        let msg = format!("HTTP {}", resp.status());
        db.update_backend_health(&backend.id, false, Some(&msg));
        telemetry.set_backend_gauge(&backend.name, &backend.kind, false);
        return false;
    }

    let body: Value = match resp.json().await {
        Ok(v) => v,
        Err(e) => {
            let msg = format!("invalid JSON from /v1/models: {e}");
            db.update_backend_health(&backend.id, false, Some(&msg));
            telemetry.set_backend_gauge(&backend.name, &backend.kind, false);
            return false;
        }
    };

    if !backend.healthy {
        telemetry.record_audit("health", "discovery", &format!("{} UP", backend.name));
    }
    db.update_backend_health(&backend.id, true, None);
    telemetry.set_backend_gauge(&backend.name, &backend.kind, true);

    let now = Utc::now().to_rfc3339();
    let mut fallback_ctx: Option<i64> = None;

    let items = body
        .get("data")
        .and_then(|d| d.as_array())
        .cloned()
        .unwrap_or_default();

    // If any text model is missing context_length in /v1/models, probe backend-specific fallback once.
    let needs_fallback = matches!(
        backend.kind.as_str(),
        "llamacpp" | "basalt" | "vllm" | "sglang" | "generic"
    ) && items
        .iter()
        .any(|m| extract_context_from_model_json(m).is_none());

    if needs_fallback {
        fallback_ctx = probe_fallback_context(client, backend).await;
    }

    let prev = db.list_discovered_models();
    let prev_map: std::collections::HashMap<String, Option<i64>> = prev
        .into_iter()
        .filter(|m| m.backend_id == backend.id)
        .map(|m| (m.upstream_id, m.context_length))
        .collect();

    let mut discovered = Vec::with_capacity(items.len());
    let mut changed = false;

    for item in items {
        let Some(id) = item.get("id").and_then(|x| x.as_str()) else {
            continue;
        };
        let ctx = extract_context_from_model_json(&item).or(fallback_ctx);
        let max_out = item
            .get("max_output_tokens")
            .or_else(|| item.pointer("/top_provider/max_completion_tokens"))
            .and_then(|x| x.as_i64());
        let modality = infer_modality(&backend.kind, id);

        if let Some(c) = ctx {
            telemetry.set_model_context_gauge(&backend.name, id, c);
        }
        if prev_map.get(id).copied().flatten() != ctx || !prev_map.contains_key(id) {
            changed = true;
            if let Some(c) = ctx {
                telemetry.record_audit(
                    "discovery",
                    "poller",
                    &format!("{}/{} context={}", backend.name, id, c),
                );
            }
        }

        discovered.push(DiscoveredModel {
            backend_id: backend.id.clone(),
            upstream_id: id.to_string(),
            modality,
            context_length: ctx,
            max_output_tokens: max_out,
            raw_meta: item,
            updated_at: now.clone(),
        });
    }

    db.replace_discovered_models(&backend.id, &discovered);

    // For TTS backends, probe standard community voice endpoints
    if backend.kind == "tts" {
        let voices = probe_tts_voices(client, backend).await;
        if !voices.is_empty() {
            db.replace_discovered_voices(&backend.id, &voices);
        }
    }

    changed
}

async fn probe_fallback_context(client: &Client, backend: &Backend) -> Option<i64> {
    let base = backend.base_url.trim_end_matches('/');
    let candidates: &[(&str, &[&str])] = match backend.kind.as_str() {
        "llamacpp" => &[("/props", &["/default_generation_settings/n_ctx", "/n_ctx"])],
        "basalt" => &[("/v1/status", &["/n_ctx", "/max_context", "/context_length"])],
        "sglang" => &[("/get_model_info", &["/context_length", "/max_context_length"])],
        _ => &[
            ("/props", &["/default_generation_settings/n_ctx", "/n_ctx"]),
            ("/v1/status", &["/n_ctx", "/max_context"]),
            ("/get_model_info", &["/context_length"]),
        ],
    };

    for (path, ptrs) in candidates {
        let url = format!("{base}{path}");
        let req = add_auth(client.get(&url).timeout(Duration::from_secs(4)), &backend.api_key);
        if let Ok(resp) = req.send().await {
            if resp.status().is_success() {
                if let Ok(v) = resp.json::<Value>().await {
                    for p in *ptrs {
                        if let Some(n) = v.pointer(p).and_then(|x| x.as_i64()).filter(|&n| n > 0) {
                            return Some(n);
                        }
                    }
                }
            }
        }
    }
    None
}

async fn probe_tts_voices(client: &Client, backend: &Backend) -> Vec<String> {
    let base = backend.base_url.trim_end_matches('/');
    for path in ["/v1/audio/voices", "/v1/voices"] {
        let url = format!("{base}{path}");
        let req = add_auth(client.get(&url).timeout(Duration::from_secs(4)), &backend.api_key);
        let Ok(resp) = req.send().await else { continue };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(v) = resp.json::<Value>().await else { continue };
        let arr = v
            .get("voices")
            .or_else(|| v.get("data"))
            .and_then(|x| x.as_array())
            .or_else(|| v.as_array());
        if let Some(list) = arr {
            let mut out = Vec::new();
            for item in list {
                if let Some(s) = item.as_str() {
                    out.push(s.to_string());
                } else if let Some(s) = item
                    .get("id")
                    .or_else(|| item.get("name"))
                    .or_else(|| item.get("voice_id"))
                    .and_then(|x| x.as_str())
                {
                    out.push(s.to_string());
                }
            }
            if !out.is_empty() {
                return out;
            }
        }
    }
    Vec::new()
}

pub async fn poll_all_backends(client: &Client, db: &ConfigDb, telemetry: &TelemetryStore) -> bool {
    let backends = db.list_backends();
    let mut any_changed = false;
    for b in &backends {
        if poll_backend(client, db, telemetry, b).await {
            any_changed = true;
        }
    }
    any_changed
}

/// Builds the normalized OpenRouter/OpenAI-extended model object for `/v1/models`.
pub fn build_enriched_model_json(
    id: &str,
    owned_by: &str,
    modality: &str,
    context_length: Option<i64>,
    max_output_tokens: Option<i64>,
    input_modalities: &[String],
    output_modalities: &[String],
    supported_parameters: &[String],
) -> Value {
    let mut obj = json!({
        "id": id,
        "object": "model",
        "owned_by": owned_by,
        "modality": modality,
        "architecture": {
            "input_modalities": input_modalities,
            "output_modalities": output_modalities,
        },
        "supported_parameters": supported_parameters,
    });
    if let Some(ctx) = context_length {
        obj["context_length"] = json!(ctx);
        obj["max_model_len"] = json!(ctx);
        obj["meta"] = json!({ "n_ctx": ctx });
    }
    if let Some(mo) = max_output_tokens {
        obj["top_provider"] = json!({ "max_completion_tokens": mo });
    }
    obj
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_context_from_all_backend_shapes() {
        assert_eq!(
            extract_context_from_model_json(&json!({"id": "m", "meta": {"n_ctx": 262144}})),
            Some(262144)
        );
        assert_eq!(
            extract_context_from_model_json(&json!({"id": "m", "n_ctx": 131072})),
            Some(131072)
        );
        assert_eq!(
            extract_context_from_model_json(&json!({"id": "m", "max_model_len": 65536})),
            Some(65536)
        );
        assert_eq!(
            extract_context_from_model_json(&json!({"id": "m", "context_length": 32768})),
            Some(32768)
        );
    }
}
