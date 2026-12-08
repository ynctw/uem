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
    pub retired_count: usize,
    pub updated_models: Vec<String>,
    pub message: String,
}

/// Why one Open WebUI sync attempt stopped. Callers map each case to its own answer.
#[derive(Debug)]
pub enum OwuSyncError {
    /// Sync is disabled, or `base_url` / `api_key` are not configured.
    Disabled,
    /// A discovery pass or another sync holds the single-flight gate.
    Busy,
    /// Open WebUI answered with an error, or was unreachable.
    Remote(String),
}

impl std::fmt::Display for OwuSyncError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OwuSyncError::Disabled => f.write_str("Open WebUI sync is disabled or not configured"),
            OwuSyncError::Busy => {
                f.write_str("a discovery pass or Open WebUI sync is already running")
            }
            OwuSyncError::Remote(msg) => f.write_str(msg),
        }
    }
}

/// Writes the Open WebUI sync status on the blocking pool. The write also rebuilds the config
/// snapshot, so it must not run on a Tokio worker.
async fn record_sync_status(db: &ConfigDb, msg: &str) {
    let db_c = db.clone();
    let msg = msg.to_string();
    let _ = tokio::task::spawn_blocking(move || db_c.update_owu_sync_status(&msg)).await;
}

/// Non-destructively syncs discovered context limits (`params.compact_token_threshold`) and
/// optional capabilities into Open WebUI via `GET /api/v1/models/export` (fallback
/// `/api/v1/models`) and `POST /api/v1/models/import`. Then retires the models an earlier sync
/// imported and this sync no longer covers.
pub async fn sync_open_webui(
    client: &Client,
    db: &ConfigDb,
    telemetry: &TelemetryStore,
    actor: &str,
) -> Result<OwuSyncResult, OwuSyncError> {
    // One sync at a time, shared with discovery. A second trigger returns at once instead of
    // stacking a second import.
    let Ok(_gate) = crate::discovery::POLL_GATE.try_lock() else {
        return Err(OwuSyncError::Busy);
    };
    let cfg = db.get_owu_config();
    if !cfg.enabled || cfg.base_url.trim().is_empty() || cfg.api_key.trim().is_empty() {
        return Err(OwuSyncError::Disabled);
    }
    let base = cfg.base_url.trim_end_matches('/');

    let targets = collect_sync_targets(db, &cfg);
    if targets.is_empty() {
        // "Nothing to sync" must never read as "retire every imported model".
        let msg = "no models with known context_length to sync".to_string();
        record_sync_status(db, &msg).await;
        return Ok(OwuSyncResult {
            synced_count: 0,
            skipped_count: 0,
            retired_count: 0,
            updated_models: vec![],
            message: msg,
        });
    }
    let mut target_ids: Vec<String> = targets.keys().cloned().collect();
    target_ids.sort();

    let existing_json = match fetch_owu_models(client, base, &cfg.api_key).await {
        Ok(v) => v,
        Err(e) => {
            telemetry.inc_owu_sync(false);
            record_sync_status(db, &e).await;
            return Err(OwuSyncError::Remote(e));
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
                return Err(OwuSyncError::Remote(msg));
            }
        };

        if !resp.status().is_success() {
            let status = resp.status();
            let err_txt = resp.text().await.unwrap_or_default();
            telemetry.inc_owu_sync(false);
            let msg = format!("OWU import HTTP {status}: {err_txt}");
            record_sync_status(db, &msg).await;
            telemetry.record_audit("sync", actor, &msg);
            return Err(OwuSyncError::Remote(msg));
        }
    }

    let retired_count = retire_stale_models(client, &cfg.api_key, base, db, &target_ids).await;

    let summary = format!(
        "synced {} model(s), {} unchanged, retired {} stale",
        updated_models.len(),
        skipped_count,
        retired_count
    );
    record_sync_status(db, &summary).await;
    telemetry.inc_owu_sync(true);
    if !updated_models.is_empty() || retired_count > 0 {
        telemetry.record_audit(
            "sync",
            actor,
            &format!("OWU sync: {} [{}]", summary, updated_models.join(", ")),
        );
    }

    Ok(OwuSyncResult {
        synced_count: updated_models.len(),
        skipped_count,
        retired_count,
        updated_models,
        message: summary,
    })
}

/// Deletes OWU models an earlier sync imported and this sync no longer covers. A failed delete
/// stays in the stored id set, so the next sync retries it.
async fn retire_stale_models(
    client: &Client,
    api_key: &str,
    base: &str,
    db: &ConfigDb,
    target_ids: &[String],
) -> usize {
    let db_c = db.clone();
    let Ok(previous) = tokio::task::spawn_blocking(move || db_c.get_owu_imported_ids()).await else {
        return 0;
    };
    let live: HashSet<&str> = target_ids.iter().map(String::as_str).collect();
    let delete_url = format!("{base}/api/v1/models/model/delete");
    let mut retired = 0usize;
    let mut keep: Vec<String> = target_ids.to_vec();
    for id in previous.iter().filter(|id| !live.contains(id.as_str())) {
        let res = client
            .post(&delete_url)
            .bearer_auth(api_key)
            .json(&json!({ "id": id }))
            .timeout(Duration::from_secs(10))
            .send()
            .await;
        match res {
            Ok(r) if r.status().is_success() => retired += 1,
            Ok(r) => {
                tracing::warn!(model = %id, status = %r.status(), "OWU stale model delete failed");
                keep.push(id.clone());
            }
            Err(e) => {
                tracing::warn!(model = %id, error = %e, "OWU stale model delete failed");
                keep.push(id.clone());
            }
        }
    }
    let db_c = db.clone();
    let _ = tokio::task::spawn_blocking(move || db_c.set_owu_imported_ids(&keep)).await;
    retired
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
    let mut form = if let Some(info) = item.get("info").and_then(|v| v.as_object()) {
        if info.contains_key("params") || info.contains_key("meta") {
            Value::Object(info.clone())
        } else {
            default_model_form(
                id,
                item.get("name").and_then(|v| v.as_str()).unwrap_or(id),
            )
        }
    } else if item.get("params").is_some() || item.get("meta").is_some() {
        // Export format already has top-level `params` or `meta` without an `info` wrapper.
        item.clone()
    } else {
        // `/api/v1/models` item where `info` is `null` or empty: build a clean ModelForm.
        default_model_form(
            id,
            item.get("name").and_then(|v| v.as_str()).unwrap_or(id),
        )
    };
    // `/import` keys each record by `id`. Items whose `info` object lost `id` or `name` import
    // as anonymous models, so re-add both on every path. A name stored in `info` wins; an outer
    // display name covers `info` objects that carry only params and meta.
    let name = form
        .get("name")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| item.get("name").and_then(|v| v.as_str()).map(str::to_string))
        .unwrap_or_else(|| id.to_string());
    form["id"] = json!(id);
    form["name"] = json!(name);
    form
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
                            // Same pick as the router: healthy-first, not first-in-table.
                            crate::proxy::find_discovered_for_upstream(&snap, &ex.model_name)
                                .and_then(|(_, d)| d.context_length)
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
    fn normalize_owu_form_always_has_id() {
        // Export item without `id` or `name`.
        let raw = json!({ "params": { "compact_token_threshold": 128 }, "meta": {} });
        let norm = normalize_owu_model_form(&raw, "brave");
        assert_eq!(norm["id"], "brave");
        assert_eq!(norm["name"], "brave");

        // `/api/v1/models` item whose `info` object carries no identity keys.
        let raw2 = json!({
            "id": "brave",
            "name": "Brave",
            "info": { "params": { "a": 1 }, "meta": {} }
        });
        let norm2 = normalize_owu_model_form(&raw2, "brave");
        assert_eq!(norm2["id"], "brave");
        assert_eq!(norm2["name"], "Brave");
        assert_eq!(norm2["params"]["a"], 1);

        // `info` object that kept a different name: `id` still keys the record.
        let raw3 = json!({ "id": "brave", "info": { "name": "Stored", "params": {} } });
        let norm3 = normalize_owu_model_form(&raw3, "brave");
        assert_eq!(norm3["id"], "brave");
        assert_eq!(norm3["name"], "Stored");
    }

    #[test]
    fn embedding_model_never_gets_vision() {
        let (in_m, out_m) = default_modalities_for_discovered("embedding");
        assert!(!in_m.iter().any(|m| m == "image"));
        assert_eq!(out_m, vec!["text"]);
    }
}
