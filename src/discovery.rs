use crate::db::{Backend, ConfigDb, DiscoveredModel};
use crate::telemetry::TelemetryStore;
use chrono::Utc;
use futures_util::future::join_all;
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

/// Single-flight gate for discovery passes and Open WebUI syncs. Every holder takes it with
/// `try_lock` and skips its own work when another pass is already running, so N saved backends
/// cannot start N fan-outs and N imports.
pub(crate) static POLL_GATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

pub(crate) fn infer_modality(backend_kind: &str, model_id: &str) -> String {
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

/// Polls a single backend (without reloading snapshot; caller reloads once per batch).
/// `previous_models` is the stored discovery table, read once per cycle by the caller.
/// Returns `true` if any model was added, removed, or changed its context length.
async fn poll_backend_inner(
    client: &Client,
    db: &ConfigDb,
    telemetry: &TelemetryStore,
    backend: &Backend,
    previous_models: &[DiscoveredModel],
) -> bool {
    if !backend.enabled {
        // Keep the series and report zero. A scrape must still see the backend.
        telemetry.set_backend_gauge(&backend.name, &backend.kind, false);
        return false;
    }
    let base = backend.base_url.trim_end_matches('/');
    let models_url = format!("{base}/v1/models");

    let req = add_auth(
        client.get(&models_url).timeout(Duration::from_secs(8)),
        &backend.api_key,
    );

    let mut models_ok = false;
    let mut items: Vec<Value> = Vec::new();
    let mut last_err: Option<String> = None;

    match req.send().await {
        Ok(r) if r.status().is_success() => match r.json::<Value>().await {
            Ok(body) => {
                models_ok = true;
                items = body
                    .get("data")
                    .and_then(|d| d.as_array())
                    .cloned()
                    .unwrap_or_default();
            }
            Err(e) => last_err = Some(format!("invalid JSON from /v1/models: {e}")),
        },
        Ok(r) => last_err = Some(format!("HTTP {}", r.status())),
        Err(e) => last_err = Some(format!("unreachable: {e}")),
    }

    // Probe voices for TTS backends (even if /v1/models returned 404) and for generic backends
    let mut tts_voices: Option<Vec<String>> = None;
    if backend.kind == "tts" || (backend.kind == "generic" && models_ok) {
        if let Some(voices) = probe_tts_voices(client, backend).await {
            tts_voices = Some(voices);
        }
    }

    let is_up = models_ok || tts_voices.is_some();
    if !is_up {
        let msg = last_err.unwrap_or_else(|| "unreachable".to_string());
        if backend.healthy {
            telemetry.record_audit("health", "discovery", &format!("{} DOWN: {}", backend.name, msg));
        }
        let db_c = db.clone();
        let bid = backend.id.clone();
        let _ = tokio::task::spawn_blocking(move || {
            db_c.update_backend_health_no_reload(&bid, false, Some(&msg));
        })
        .await;
        telemetry.set_backend_gauge(&backend.name, &backend.kind, false);
        return false;
    }

    if !backend.healthy {
        telemetry.record_audit("health", "discovery", &format!("{} UP", backend.name));
    }
    telemetry.set_backend_gauge(&backend.name, &backend.kind, true);

    let now = Utc::now().to_rfc3339();
    let mut fallback_ctx: Option<i64> = None;

    if models_ok {
        let needs_fallback = matches!(
            backend.kind.as_str(),
            "llamacpp" | "basalt" | "vllm" | "sglang" | "generic"
        ) && items
            .iter()
            .any(|m| extract_context_from_model_json(m).is_none());

        if needs_fallback {
            fallback_ctx = probe_fallback_context(client, backend).await;
        }
    }

    // Stored capability per upstream model, for the change check below.
    let prev_map: HashMap<&str, (Option<i64>, &str, Option<i64>)> = previous_models
        .iter()
        .filter(|m| m.backend_id == backend.id)
        .map(|m| {
            (
                m.upstream_id.as_str(),
                (m.context_length, m.modality.as_str(), m.max_output_tokens),
            )
        })
        .collect();

    let mut discovered = Vec::with_capacity(items.len());
    let mut changed = false;

    if models_ok {
        // An upstream can list the same id twice. Keep the first answer, so the id set below is a
        // stable key set and the change check does not fire on every cycle.
        let mut seen_ids: HashSet<String> = HashSet::new();
        for item in items {
            let Some(id) = item.get("id").and_then(|x| x.as_str()) else {
                continue;
            };
            if !seen_ids.insert(id.to_string()) {
                continue;
            }
            let ctx = extract_context_from_model_json(&item).or(fallback_ctx);
            let max_out = item
                .get("max_output_tokens")
                .or_else(|| item.pointer("/top_provider/max_completion_tokens"))
                .and_then(|x| x.as_i64());
            let modality = infer_modality(&backend.kind, id);

            if let Some(c) = ctx {
                telemetry.set_model_context_gauge(&backend.name, id, c);
            }
            // A new model, a lost context length, a modality flip, or a changed output cap all mean
            // the published catalogue is stale.
            if prev_map.get(id).copied() != Some((ctx, modality.as_str(), max_out)) {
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

        // Compare the id sets, not the row counts. Duplicate ids on the upstream never change the
        // stored set, so a steady catalogue stops the re-sync loop.
        let now_ids: HashSet<&str> = discovered.iter().map(|d| d.upstream_id.as_str()).collect();
        let prev_ids: HashSet<&str> = prev_map.keys().copied().collect();
        if now_ids != prev_ids {
            changed = true;
        }
    }

    // Batch all ConfigDb writes for this backend on a single blocking thread
    let db_c = db.clone();
    let bid = backend.id.clone();
    let _ = tokio::task::spawn_blocking(move || {
        db_c.update_backend_health_no_reload(&bid, true, None);
        if let Some(voices) = tts_voices {
            db_c.replace_discovered_voices_no_reload(&bid, &voices);
        }
        if models_ok {
            db_c.replace_discovered_models_no_reload(&bid, &discovered);
        }
    })
    .await;

    changed
}

/// Polls a single backend and reloads the config snapshot once (used after backend upsert).
/// Skips the pass when another discovery pass already holds the gate.
pub async fn poll_backend(
    client: &Client,
    db: &ConfigDb,
    telemetry: &TelemetryStore,
    backend: &Backend,
) -> bool {
    let Ok(_gate) = POLL_GATE.try_lock() else {
        tracing::debug!("discovery pass already running; skipped this backend poll");
        return false;
    };
    let snap = db.snapshot();
    let changed = poll_backend_inner(client, db, telemetry, backend, &snap.discovered_models).await;
    let db_c = db.clone();
    let _ = tokio::task::spawn_blocking(move || db_c.reload_snapshot()).await;
    changed
}

async fn probe_fallback_context(client: &Client, backend: &Backend) -> Option<i64> {
    let base = backend.base_url.trim_end_matches('/');
    let candidates: &[(&str, &[&str])] = match backend.kind.as_str() {
        "llamacpp" => &[("/props", &["/default_generation_settings/n_ctx", "/n_ctx"])],
        "basalt" => &[("/v1/status", &["/n_ctx", "/max_context", "/context_length"])],
        "sglang" => &[("/get_model_info", &["/context_length", "/max_context_length"])],
        // vLLM reports max_model_len directly in /v1/models and has no separate fallback endpoint
        "vllm" => &[],
        _ => &[
            ("/props", &["/default_generation_settings/n_ctx", "/n_ctx"]),
            ("/v1/status", &["/n_ctx", "/max_context"]),
            ("/get_model_info", &["/context_length"]),
        ],
    };

    for (path, ptrs) in candidates {
        let url = format!("{base}{path}");
        let req = add_auth(
            client.get(&url).timeout(Duration::from_secs(4)),
            &backend.api_key,
        );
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

async fn probe_tts_voices(client: &Client, backend: &Backend) -> Option<Vec<String>> {
    let base = backend.base_url.trim_end_matches('/');
    for path in ["/v1/audio/voices", "/v1/voices"] {
        let url = format!("{base}{path}");
        let req = add_auth(
            client.get(&url).timeout(Duration::from_secs(4)),
            &backend.api_key,
        );
        let Ok(resp) = req.send().await else { continue };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(v) = resp.json::<Value>().await else {
            continue;
        };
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
            return Some(out);
        }
    }
    None
}

/// Prunes Prometheus gauges and idle series against the current config snapshot.
pub fn prune_metrics_from_snapshot(db: &ConfigDb, telemetry: &TelemetryStore) {
    let snap = db.snapshot();
    let backend_name_by_id: HashMap<&str, &str> = snap
        .backends
        .iter()
        .filter(|b| b.enabled)
        .map(|b| (b.id.as_str(), b.name.as_str()))
        .collect();
    let live_backends: HashSet<(String, String)> = snap
        .backends
        .iter()
        .map(|b| (b.name.clone(), b.kind.clone()))
        .collect();
    let live_models: HashSet<(String, String)> = snap
        .discovered_models
        .iter()
        .filter_map(|m| {
            backend_name_by_id
                .get(m.backend_id.as_str())
                .map(|bname| ((*bname).to_string(), m.upstream_id.clone()))
        })
        .collect();
    let live_backend_names: HashSet<String> =
        snap.backends.iter().map(|b| b.name.clone()).collect();
    telemetry.prune_metrics(&live_backends, &live_models, &live_backend_names);
}

/// Polls all configured backends concurrently, reloads the snapshot once, and prunes stale
/// Prometheus gauges. Returns `None` when another discovery pass or Open WebUI sync holds the gate.
pub async fn try_poll_all_backends(
    client: &Client,
    db: &ConfigDb,
    telemetry: &TelemetryStore,
) -> Option<bool> {
    let Ok(_gate) = POLL_GATE.try_lock() else {
        tracing::debug!("discovery pass already running; skipped this cycle");
        return None;
    };
    // Read the stored state from the lock-free snapshot instead of querying SQLite per backend.
    let snap = db.snapshot();
    let futs = snap
        .backends
        .iter()
        .map(|b| poll_backend_inner(client, db, telemetry, b, &snap.discovered_models));
    let results = join_all(futs).await;
    let any_changed = results.into_iter().any(|c| c);

    // Single snapshot reload for the entire poll cycle
    let db_c = db.clone();
    let _ = tokio::task::spawn_blocking(move || db_c.reload_snapshot()).await;

    prune_metrics_from_snapshot(db, telemetry);
    Some(any_changed)
}

/// Polls all configured backends concurrently, returning `false` if skipped because the gate is busy.
pub async fn poll_all_backends(client: &Client, db: &ConfigDb, telemetry: &TelemetryStore) -> bool {
    try_poll_all_backends(client, db, telemetry)
        .await
        .unwrap_or(false)
}

/// Builds the normalized OpenRouter/OpenAI-extended model object for `/v1/models`.
#[allow(clippy::too_many_arguments)]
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

    /// The poll entry points share one process-wide gate. Tests that call them take this lock
    /// first, so one test's gate never makes another test skip its poll. It is an async mutex:
    /// the guard lives across the poll awaits.
    static TEST_POLL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn poll_test_guard() -> tokio::sync::MutexGuard<'static, ()> {
        TEST_POLL_LOCK.lock().await
    }

    /// A second trigger while a pass runs skips the upstream instead of stacking a second fan-out.
    #[tokio::test]
    async fn poll_gate_coalesces_overlapping_polls() {
        let env = crate::testutil::TestEnv::new().await;
        env.mock.set_delay_ms(300);
        let _guard = poll_test_guard().await;

        let first = poll_all_backends(&env.state.http, &env.state.db, &env.state.telemetry);
        let second = poll_all_backends(&env.state.http, &env.state.db, &env.state.telemetry);
        let (_first_changed, _second_changed) = tokio::join!(first, second);

        assert_eq!(env.mock.hits(), 1, "only one pass may reach the upstream");
    }

    /// A duplicate id in the upstream model list is dropped at parse time. A later pass sees the
    /// same id set and returns "unchanged", so no auto sync runs on every cycle.
    #[tokio::test]
    async fn duplicate_model_ids_do_not_repoll() {
        let env = crate::testutil::TestEnv::new().await;
        env.mock.set_body(crate::testutil::MockBody::Json(
            json!({
                "object": "list",
                "data": [
                    { "id": "alpha", "n_ctx": 4096 },
                    { "id": "alpha", "n_ctx": 4096 }
                ]
            })
            .to_string(),
        ));
        let _guard = poll_test_guard().await;

        let first =
            poll_all_backends(&env.state.http, &env.state.db, &env.state.telemetry).await;
        assert!(first, "the first pass discovers alpha");
        let second =
            poll_all_backends(&env.state.http, &env.state.db, &env.state.telemetry).await;
        assert!(!second, "a duplicate id must not look like a change");

        let rows: Vec<_> = env
            .db
            .snapshot()
            .discovered_models
            .iter()
            .filter(|m| m.upstream_id == "alpha")
            .cloned()
            .collect();
        assert_eq!(rows.len(), 1, "one stored row per upstream id");
    }
}
