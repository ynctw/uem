use crate::db::ConfigDb;
use crate::telemetry::TelemetryStore;
use chrono::Utc;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwuSyncResult {
    pub synced_count: usize,
    pub skipped_count: usize,
    pub updated_models: Vec<String>,
    pub message: String,
}

/// Non-destructively syncs discovered context limits (`params.compact_token_threshold`)
/// and optional capabilities into Open WebUI via `GET /api/v1/models` + `POST /api/v1/models/import`.
pub async fn sync_open_webui(
    client: &Client,
    db: &ConfigDb,
    telemetry: &TelemetryStore,
    actor: &str,
) -> Result<OwuSyncResult, String> {
    let mut cfg = db.get_owu_config();
    if cfg.base_url.trim().is_empty() || cfg.api_key.trim().is_empty() {
        return Err("Open WebUI base_url and api_key must be configured".to_string());
    }
    let base = cfg.base_url.trim_end_matches('/');

    // 1. Collect target (model_id -> (threshold, input_modalities, output_modalities))
    let targets = collect_sync_targets(db, &cfg);
    if targets.is_empty() {
        return Ok(OwuSyncResult {
            synced_count: 0,
            skipped_count: 0,
            updated_models: vec![],
            message: "no models with known context_length to sync".to_string(),
        });
    }

    // 2. Fetch existing OWU model records so we merge non-destructively
    let existing_url = format!("{base}/api/v1/models");
    let existing_resp = client
        .get(&existing_url)
        .bearer_auth(&cfg.api_key)
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| {
            telemetry.inc_owu_sync(false);
            format!("OWU GET /api/v1/models failed: {e}")
        })?;

    if !existing_resp.status().is_success() {
        telemetry.inc_owu_sync(false);
        return Err(format!("OWU GET /api/v1/models returned HTTP {}", existing_resp.status()));
    }

    let existing_json: Value = existing_resp.json().await.map_err(|e| {
        telemetry.inc_owu_sync(false);
        format!("OWU invalid JSON: {e}")
    })?;

    let mut existing_map: HashMap<String, Value> = HashMap::new();
    let arr = existing_json
        .as_array()
        .or_else(|| existing_json.get("data").and_then(|d| d.as_array()));
    if let Some(list) = arr {
        for item in list {
            if let Some(id) = item.get("id").and_then(|x| x.as_str()) {
                existing_map.insert(id.to_string(), item.clone());
            }
        }
    }

    // 3. Build merged import batch only for models that changed
    let mut to_import: Vec<Value> = Vec::new();
    let mut updated_models = Vec::new();
    let mut skipped_count = 0usize;

    for (model_id, (threshold, in_mods, out_mods)) in targets {
        let mut record = existing_map.get(&model_id).cloned().unwrap_or_else(|| {
            json!({
                "id": model_id,
                "name": model_id,
                "base_model_id": null,
                "meta": { "capabilities": {} },
                "params": {},
                "is_active": true
            })
        });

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
            if record["meta"].get("capabilities").and_then(|v| v.as_object()).is_none() {
                record["meta"]["capabilities"] = json!({});
            }
            let has_vision = in_mods.iter().any(|m| m == "image");
            let has_img_gen = out_mods.iter().any(|m| m == "image");
            if record["meta"]["capabilities"].get("vision").and_then(|x| x.as_bool()) != Some(has_vision) {
                record["meta"]["capabilities"]["vision"] = json!(has_vision);
                dirty = true;
            }
            if has_img_gen
                && record["meta"]["capabilities"]
                    .get("image_generation")
                    .and_then(|x| x.as_bool())
                    != Some(true)
            {
                record["meta"]["capabilities"]["image_generation"] = json!(true);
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
        let resp = client
            .post(&import_url)
            .bearer_auth(&cfg.api_key)
            .json(&json!({ "models": to_import }))
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(|e| {
                telemetry.inc_owu_sync(false);
                format!("OWU POST /api/v1/models/import failed: {e}")
            })?;

        if !resp.status().is_success() {
            let status = resp.status();
            let err_txt = resp.text().await.unwrap_or_default();
            telemetry.inc_owu_sync(false);
            let msg = format!("OWU import HTTP {status}: {err_txt}");
            cfg.last_sync_at = Some(Utc::now().to_rfc3339());
            cfg.last_sync_status = Some(msg.clone());
            let _ = db.set_owu_config(&cfg);
            telemetry.record_audit("sync", actor, &msg);
            return Err(msg);
        }
    }

    let summary = format!(
        "synced {} model(s), {} unchanged",
        updated_models.len(),
        skipped_count
    );
    cfg.last_sync_at = Some(Utc::now().to_rfc3339());
    cfg.last_sync_status = Some(summary.clone());
    let _ = db.set_owu_config(&cfg);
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

fn collect_sync_targets(
    db: &ConfigDb,
    cfg: &crate::db::OwuConfig,
) -> HashMap<String, (i64, Vec<String>, Vec<String>)> {
    let ratio = cfg.compact_ratio.clamp(0.1, 1.0);
    let discovered = db.list_discovered_models();
    let aliases = db.list_model_aliases();
    let mut ctx_by_key: HashMap<(String, String), i64> = HashMap::new();
    for d in &discovered {
        if let Some(c) = d.context_length {
            ctx_by_key.insert((d.backend_id.clone(), d.upstream_id.clone()), c);
        }
    }

    let mut out = HashMap::new();

    // If OWU is bound to a specific client profile, prefer its exposures
    if let Some(ref cid) = cfg.client_id {
        let exposures = db.list_client_exposures(Some(cid));
        for ex in exposures.into_iter().filter(|e| e.enabled) {
            let base_ctx = ex.context_override.or_else(|| {
                if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
                    ctx_by_key.get(&(bid.clone(), um.clone())).copied()
                } else {
                    aliases
                        .iter()
                        .find(|a| a.alias_name == ex.model_name)
                        .and_then(|a| {
                            a.context_override.or_else(|| {
                                ctx_by_key
                                    .get(&(a.backend_id.clone(), a.upstream_model.clone()))
                                    .copied()
                            })
                        })
                        .or_else(|| {
                            discovered
                                .iter()
                                .find(|d| d.upstream_id == ex.model_name)
                                .and_then(|d| d.context_length)
                        })
                }
            });
            if let Some(c) = base_ctx {
                let thresh = ((c as f64) * ratio).round() as i64;
                out.insert(
                    ex.model_name,
                    (thresh, ex.input_modalities, ex.output_modalities),
                );
            }
        }
        if !out.is_empty() {
            return out;
        }
    }

    // Otherwise sync all aliases + discovered models with context_length
    for a in aliases.into_iter().filter(|a| a.enabled) {
        let c = a
            .context_override
            .or_else(|| ctx_by_key.get(&(a.backend_id.clone(), a.upstream_model.clone())).copied());
        if let Some(ctx) = c {
            let thresh = ((ctx as f64) * ratio).round() as i64;
            out.insert(a.alias_name, (thresh, a.input_modalities, a.output_modalities));
        }
    }
    for d in discovered {
        if let Some(ctx) = d.context_length {
            let thresh = ((ctx as f64) * ratio).round() as i64;
            out.entry(d.upstream_id).or_insert_with(|| {
                (
                    thresh,
                    vec!["text".into(), "image".into()],
                    vec!["text".into()],
                )
            });
        }
    }
    out
}
