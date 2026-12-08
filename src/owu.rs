use crate::db::ConfigDb;
use crate::telemetry::TelemetryStore;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwuSyncResult {
    pub synced_count: usize,
    pub skipped_count: usize,
    pub updated_models: Vec<String>,
    pub message: String,
}

/// Writes the Open WebUI sync status on the blocking pool. The write also rebuilds the config
/// snapshot, so it must not run on a Tokio worker.
async fn record_sync_status(db: &ConfigDb, msg: &str) {
    let db_c = db.clone();
    let msg = msg.to_string();
    let _ = tokio::task::spawn_blocking(move || db_c.update_owu_sync_status(&msg)).await;
}

/// Non-destructively syncs discovered context limits (`params.compact_token_threshold`)
/// and optional capabilities into Open WebUI via `GET /api/v1/models/export` (fallback `/api/v1/models`)
/// + `POST /api/v1/models/import`.
pub async fn sync_open_webui(
    client: &Client,
    db: &ConfigDb,
    telemetry: &TelemetryStore,
    actor: &str,
) -> Result<OwuSyncResult, String> {
    // One sync at a time, shared with discovery. A second trigger returns at once instead of
    // stacking a second import.
    let Ok(_gate) = crate::discovery::POLL_GATE.try_lock() else {
        return Err("a discovery pass or Open WebUI sync is already running".to_string());
    };
    let cfg = db.get_owu_config();
    if cfg.base_url.trim().is_empty() || cfg.api_key.trim().is_empty() {
        return Err("Open WebUI base_url and api_key must be configured".to_string());
    }
    let base = cfg.base_url.trim_end_matches('/');

    let targets = collect_sync_targets(db, &cfg);
    if targets.is_empty() {
        let msg = "no models with known context_length to sync".to_string();
        record_sync_status(db, &msg).await;
        return Ok(OwuSyncResult {
            synced_count: 0,
            skipped_count: 0,
            updated_models: vec![],
            message: msg,
        });
    }

    let existing_json = match fetch_owu_models(client, base, &cfg.api_key).await {
        Ok(v) => v,
        Err(e) => {
            telemetry.inc_owu_sync(false);
            record_sync_status(db, &e).await;
            return Err(e);
        }
    };

    let mut existing_map: HashMap<String, Value> = HashMap::new();
    let arr = existing_json
        .as_array()
        .or_else(|| existing_json.get("data").and_then(|d| d.as_array()));
    if let Some(list) = arr {
        for item in list {
            if let Some(id) = item.get("id").and_then(|x| x.as_str()) {
                existing_map.insert(id.to_string(), normalize_owu_model_form(item, id));
            }
        }
    }

    let mut to_import: Vec<Value> = Vec::new();
    let mut updated_models = Vec::new();
    let mut skipped_count = 0usize;

    for (model_id, (threshold, in_mods, out_mods)) in targets {
        let mut record = existing_map
            .get(&model_id)
            .cloned()
            .unwrap_or_else(|| default_model_form(&model_id, &model_id));

        let cur_thresh = record
            .pointer("/params/compact_token_threshold")
            .and_then(|x| x.as_i64());

        let mut dirty = cur_thresh != Some(threshold);

        if record.get("params").and_then(|v| v.as_object()).is_none() {
            record["params"] = json!({});
        }
        record["params"]["compact_token_threshold"] = json!(threshold);

        if cfg.sync_capabilities {
            if record.get("meta").and_then(|v| v.as_object()).is_none() {
                record["meta"] = json!({});
            }
            if record["meta"]
                .get("capabilities")
                .and_then(|v| v.as_object())
                .is_none()
            {
                record["meta"]["capabilities"] = json!({});
            }
            let has_vision = in_mods.iter().any(|m| m == "image");
            let has_img_gen = out_mods.iter().any(|m| m == "image");
            if record["meta"]["capabilities"]
                .get("vision")
                .and_then(|x| x.as_bool())
                != Some(has_vision)
            {
                record["meta"]["capabilities"]["vision"] = json!(has_vision);
                dirty = true;
            }
            if record["meta"]["capabilities"]
                .get("image_generation")
                .and_then(|x| x.as_bool())
                != Some(has_img_gen)
            {
                record["meta"]["capabilities"]["image_generation"] = json!(has_img_gen);
                dirty = true;
            }
        }

        if dirty {
            updated_models.push(format!("{model_id}={threshold}"));
            to_import.push(record);
        } else {
            skipped_count += 1;
        }
    }

    if !to_import.is_empty() {
        let import_url = format!("{base}/api/v1/models/import");
        let post_res = client
            .post(&import_url)
            .bearer_auth(&cfg.api_key)
            .json(&json!({ "models": to_import }))
            .timeout(Duration::from_secs(15))
            .send()
            .await;
        let resp = match post_res {
            Ok(resp) => resp,
            Err(e) => {
                telemetry.inc_owu_sync(false);
                let msg = format!("OWU POST /api/v1/models/import failed: {e}");
                record_sync_status(db, &msg).await;
                return Err(msg);
            }
        };

        if !resp.status().is_success() {
            let status = resp.status();
            let err_txt = resp.text().await.unwrap_or_default();
            telemetry.inc_owu_sync(false);
            let msg = format!("OWU import HTTP {status}: {err_txt}");
            record_sync_status(db, &msg).await;
            telemetry.record_audit("sync", actor, &msg);
            return Err(msg);
        }
    }

    let summary = format!(
        "synced {} model(s), {} unchanged",
        updated_models.len(),
        skipped_count
    );
    record_sync_status(db, &summary).await;
    telemetry.inc_owu_sync(true);
    if !updated_models.is_empty() {
        telemetry.record_audit(
            "sync",
            actor,
            &format!("OWU sync: {} [{}]", summary, updated_models.join(", ")),
        );
    }

    Ok(OwuSyncResult {
        synced_count: updated_models.len(),
        skipped_count,
        updated_models,
        message: summary,
    })
}

async fn fetch_owu_models(client: &Client, base: &str, api_key: &str) -> Result<Value, String> {
    let export_url = format!("{base}/api/v1/models/export");
    if let Ok(r) = client
        .get(&export_url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(10))
        .send()
        .await
    {
        if r.status().is_success() {
            if let Ok(v) = r.json::<Value>().await {
                return Ok(v);
            }
        }
    }

    let list_url = format!("{base}/api/v1/models");
    let resp = client
        .get(&list_url)
        .bearer_auth(api_key)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| format!("OWU GET /api/v1/models failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "OWU GET /api/v1/models returned HTTP {}",
            resp.status()
        ));
    }
    resp.json::<Value>()
        .await
        .map_err(|e| format!("OWU invalid JSON: {e}"))
}

fn default_model_form(id: &str, name: &str) -> Value {
    json!({
        "id": id,
        "name": name,
        "base_model_id": null,
        "meta": { "capabilities": {} },
        "params": {},
        "is_active": true
    })
}

/// Normalizes an OWU `/api/v1/models` item (which nests stored overrides under `info.params`/`info.meta`
/// or sets `info: null` for uncustomized models) or an `/api/v1/models/export` `ModelForm` into a valid
/// top-level `ModelForm` shape for `/api/v1/models/import`.
fn normalize_owu_model_form(item: &Value, id: &str) -> Value {
    if let Some(info) = item.get("info").and_then(|v| v.as_object()) {
        if info.contains_key("params") || info.contains_key("meta") {
            return Value::Object(info.clone());
        }
    }
    // Export format already has top-level `params` or `meta` without an `info` wrapper
    if item.get("info").is_none() && (item.get("params").is_some() || item.get("meta").is_some()) {
        return item.clone();
    }
    // Fallback `/api/v1/models` item where `info` is `null` or empty: build clean ModelForm
    let name = item.get("name").and_then(|v| v.as_str()).unwrap_or(id);
    default_model_form(id, name)
}

fn default_modalities_for_discovered(modality: &str) -> (Vec<String>, Vec<String>) {
    match modality {
        "embedding" => (vec!["text".into()], vec!["text".into()]),
        "tts" => (vec!["text".into()], vec!["audio".into()]),
        "asr" => (vec!["audio".into()], vec!["text".into()]),
        "image" => (vec!["text".into(), "image".into()], vec!["image".into()]),
        "video" => (vec!["text".into(), "image".into()], vec!["video".into()]),
        _ => (vec!["text".into(), "image".into()], vec!["text".into()]),
    }
}

fn collect_sync_targets(
    db: &ConfigDb,
    cfg: &crate::db::OwuConfig,
) -> HashMap<String, (i64, Vec<String>, Vec<String>)> {
    let ratio = cfg.compact_ratio.clamp(0.1, 1.0);
    let snap = db.snapshot();

    let enabled_backends: HashSet<&str> = snap
        .backends
        .iter()
        .filter(|b| b.enabled)
        .map(|b| b.id.as_str())
        .collect();

    let mut ctx_by_key: HashMap<(String, String), i64> = HashMap::new();
    for d in &snap.discovered_models {
        if enabled_backends.contains(d.backend_id.as_str()) {
            if let Some(c) = d.context_length {
                ctx_by_key.insert((d.backend_id.clone(), d.upstream_id.clone()), c);
            }
        }
    }

    let mut out = HashMap::new();

    let include_global = if let Some(ref cid) = cfg.client_id {
        let client = snap
            .clients_by_id
            .get(cid)
            .and_then(|&idx| snap.clients.get(idx));
        if !client.map(|c| c.enabled).unwrap_or(false) {
            return out;
        }

        for ex in snap
            .exposures
            .iter()
            .filter(|e| e.enabled && e.client_id == *cid)
        {
            if let Some(ref bid) = ex.backend_id {
                if !enabled_backends.contains(bid.as_str()) {
                    continue;
                }
            }
            let base_ctx = ex.context_override.or_else(|| {
                if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
                    ctx_by_key.get(&(bid.clone(), um.clone())).copied()
                } else {
                    snap.model_aliases_by_name
                        .get(&ex.model_name)
                        .and_then(|&idx| snap.model_aliases.get(idx))
                        .filter(|a| enabled_backends.contains(a.backend_id.as_str()))
                        .and_then(|a| {
                            a.context_override.or_else(|| {
                                ctx_by_key
                                    .get(&(a.backend_id.clone(), a.upstream_model.clone()))
                                    .copied()
                            })
                        })
                        .or_else(|| {
                            snap.discovered_models
                                .iter()
                                .find(|d| {
                                    d.upstream_id == ex.model_name
                                        && enabled_backends.contains(d.backend_id.as_str())
                                })
                                .and_then(|d| d.context_length)
                        })
                }
            });
            if let Some(c) = base_ctx {
                let thresh = ((c as f64) * ratio).round() as i64;
                out.insert(
                    ex.model_name.clone(),
                    (
                        thresh,
                        ex.input_modalities.clone(),
                        ex.output_modalities.clone(),
                    ),
                );
            }
        }

        // If the bound client has allow_all_models = true, also include global aliases + discovered models
        client.map(|c| c.enabled && c.allow_all_models).unwrap_or(false)
    } else {
        true
    };

    if include_global {
        for a in snap
            .model_aliases
            .iter()
            .filter(|a| a.enabled && enabled_backends.contains(a.backend_id.as_str()))
        {
            let c = a.context_override.or_else(|| {
                ctx_by_key
                    .get(&(a.backend_id.clone(), a.upstream_model.clone()))
                    .copied()
            });
            if let Some(ctx) = c {
                let thresh = ((ctx as f64) * ratio).round() as i64;
                out.entry(a.alias_name.clone()).or_insert_with(|| {
                    (
                        thresh,
                        a.input_modalities.clone(),
                        a.output_modalities.clone(),
                    )
                });
            }
        }
        for d in &snap.discovered_models {
            if !enabled_backends.contains(d.backend_id.as_str()) {
                continue;
            }
            if let Some(ctx) = d.context_length {
                let thresh = ((ctx as f64) * ratio).round() as i64;
                let (in_m, out_m) = default_modalities_for_discovered(&d.modality);
                out.entry(d.upstream_id.clone())
                    .or_insert_with(|| (thresh, in_m, out_m));
            }
        }
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_handles_null_info_cleanly() {
        let raw = json!({
            "id": "flash-next",
            "name": "Flash Next",
            "owned_by": "openai",
            "info": null
        });
        let norm = normalize_owu_model_form(&raw, "flash-next");
        assert_eq!(norm["id"], "flash-next");
        assert_eq!(norm["name"], "Flash Next");
        assert!(norm.get("info").is_none());
        assert!(norm.get("params").unwrap().is_object());
        assert!(norm.get("meta").unwrap().is_object());
    }

    #[test]
    fn embedding_model_never_gets_vision() {
        let (in_m, out_m) = default_modalities_for_discovered("embedding");
        assert!(!in_m.iter().any(|m| m == "image"));
        assert_eq!(out_m, vec!["text"]);
    }
}
