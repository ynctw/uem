//! Admin REST endpoints for Per-Client Modules (PCM) and SMB-gated Scratch/Log storage.

use super::{db_err_response, err, on_db, AdminActor};
use crate::db::LoggingStorageConfig;
use crate::modules::{merge_module_values, redact_module_values, ModuleScanResult};
use crate::proxy::AppState;
use crate::storage::{probe_storage_path, resolve_network_path, StorageTarget};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::sync::Arc;

// ---- Per-Client Modules (PCM) ----

async fn build_modules_payload(state: &AppState, scan: ModuleScanResult) -> Response {
    let ids: Vec<String> = scan.modules.iter().map(|m| m.manifest.id.clone()).collect();
    let stored_map = on_db(&state.db, move |db| Ok(db.get_module_values_batch(&ids)))
        .await
        .unwrap_or_default();
    let mut modules_json = Vec::with_capacity(scan.modules.len());
    for loaded in scan.modules {
        let stored = stored_map
            .get(&loaded.manifest.id)
            .cloned()
            .unwrap_or_default();
        let (values, has_secrets) = redact_module_values(&loaded.manifest, &stored);
        modules_json.push(json!({
            "file_name": loaded.file_name,
            "manifest": loaded.manifest,
            "values": values,
            "has_secrets": has_secrets,
        }));
    }
    Json(json!({
        "modules_dir": scan.modules_dir,
        "modules": modules_json,
        "errors": scan.errors,
    }))
    .into_response()
}

pub async fn handle_list_modules(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    let scan = state.modules.snapshot();
    build_modules_payload(&state, scan).await
}

pub async fn handle_refresh_modules(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
) -> Response {
    let store = state.modules.clone();
    let scan = tokio::task::spawn_blocking(move || store.refresh())
        .await
        .unwrap_or_else(|_| state.modules.snapshot());
    state.telemetry.record_audit(
        "admin",
        &actor,
        &format!(
            "refreshed per-client modules ({} loaded, {} errors)",
            scan.modules.len(),
            scan.errors.len()
        ),
    );
    build_modules_payload(&state, scan).await
}

#[derive(Deserialize)]
pub struct SaveModuleSettingsReq {
    #[serde(default)]
    pub values: Map<String, Value>,
    #[serde(default)]
    pub clear_fields: Vec<String>,
}

pub async fn handle_save_module_settings(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Path(module_id): Path<String>,
    Json(req): Json<SaveModuleSettingsReq>,
) -> Response {
    let Some(manifest) = state.modules.find_manifest(&module_id) else {
        return err(
            StatusCode::NOT_FOUND,
            &format!("module '{module_id}' not found (refresh modules if newly added)"),
        );
    };

    let mid_read = module_id.clone();
    let existing = match on_db(&state.db, move |db| Ok(db.get_module_values(&mid_read))).await {
        Ok(m) => m,
        Err(e) => return db_err_response(e),
    };

    let merged = match merge_module_values(&manifest, &existing, &req.values, &req.clear_fields) {
        Ok(m) => m,
        Err(msg) => return err(StatusCode::BAD_REQUEST, &msg),
    };

    let mid_write = module_id.clone();
    let merged_write = merged.clone();
    if let Err(e) = on_db(&state.db, move |db| {
        db.set_module_values(&mid_write, &merged_write)
    })
    .await
    {
        return db_err_response(e);
    }

    state.telemetry.record_audit(
        "admin",
        &actor,
        &format!("updated settings for module '{module_id}'"),
    );
    let (redacted, has_secrets) = redact_module_values(&manifest, &merged);
    Json(json!({
        "ok": true,
        "id": module_id,
        "values": redacted,
        "has_secrets": has_secrets,
    }))
    .into_response()
}

// ---- Network-Only Scratch & Log Storage ----

fn storage_response_json(state: &AppState, cfg: &LoggingStorageConfig) -> Value {
    let active_paths = state.telemetry.active_paths().map(|(s, l, a)| {
        json!({
            "scratch_dir": s,
            "log_dir": l,
            "archive_dir": a,
        })
    });
    json!({
        "logging_enabled": cfg.logging_enabled,
        "active_logging_enabled": state.telemetry.is_logging_enabled(),
        "scratch_path": cfg.scratch_path,
        "log_path": cfg.log_path,
        "scratch_verified": cfg.scratch_is_verified(),
        "scratch_verified_path": cfg.scratch_verified_path,
        "scratch_verified_resolved": cfg.scratch_verified_resolved,
        "scratch_verified_fs": cfg.scratch_verified_fs,
        "scratch_verified_at": cfg.scratch_verified_at,
        "log_verified": cfg.log_is_verified(),
        "log_verified_path": cfg.log_verified_path,
        "log_verified_resolved": cfg.log_verified_resolved,
        "log_verified_fs": cfg.log_verified_fs,
        "log_verified_at": cfg.log_verified_at,
        "can_enable_logging": cfg.both_verified(),
        "smb_mount_map_configured": !state.config.smb_mount_map().entries.is_empty(),
        "active_paths": active_paths,
    })
}

pub async fn handle_get_storage(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    let cfg = match on_db(&state.db, |db| Ok(db.get_logging_storage_config())).await {
        Ok(c) => c,
        Err(e) => return db_err_response(e),
    };
    Json(storage_response_json(&state, &cfg)).into_response()
}

#[derive(Deserialize)]
pub struct TestStorageReq {
    pub target: StorageTarget,
    pub path: String,
}

pub async fn handle_test_storage(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(req): Json<TestStorageReq>,
) -> Response {
    let _storage_guard = state.storage_lock.lock().await;
    let mount_map = state.config.smb_mount_map();
    let allow_local = state.config.allow_local_storage_for_tests;
    let raw_path = req.path.trim().to_string();
    let target = req.target;

    let probe_res = tokio::task::spawn_blocking(move || {
        let resolved = resolve_network_path(&raw_path, &mount_map, allow_local)?;
        probe_storage_path(target, &resolved)?;
        Ok::<_, String>(resolved)
    })
    .await
    .map_err(|e| format!("storage probe task failed: {e}"))
    .and_then(|r| r);

    let resolved = match probe_res {
        Ok(r) => r,
        Err(msg) => return err(StatusCode::BAD_REQUEST, &msg),
    };

    let now = Utc::now().to_rfc3339();
    let resolved_str = resolved.resolved_path.display().to_string();
    let fs_type = resolved.fs_type.clone();
    let raw_saved = resolved.raw_path.clone();
    let now_c = now.clone();
    let resolved_c = resolved_str.clone();
    let fs_c = fs_type.clone();

    let updated = match on_db(&state.db, move |db| {
        let mut cfg = db.get_logging_storage_config();
        match target {
            StorageTarget::Scratch => {
                // Only update the active path automatically when logging is currently off;
                // when logging is active, keep the active path intact until POST /api/admin/storage applies it.
                if !cfg.logging_enabled {
                    cfg.scratch_path = raw_saved.clone();
                }
                cfg.scratch_verified_path = Some(raw_saved);
                cfg.scratch_verified_resolved = Some(resolved_c);
                cfg.scratch_verified_fs = Some(fs_c);
                cfg.scratch_verified_at = Some(now_c);
            }
            StorageTarget::Logs => {
                if !cfg.logging_enabled {
                    cfg.log_path = raw_saved.clone();
                }
                cfg.log_verified_path = Some(raw_saved);
                cfg.log_verified_resolved = Some(resolved_c);
                cfg.log_verified_fs = Some(fs_c);
                cfg.log_verified_at = Some(now_c);
            }
        }
        db.set_logging_storage_config(&cfg)?;
        Ok(cfg)
    })
    .await
    {
        Ok(c) => c,
        Err(e) => return db_err_response(e),
    };

    state.telemetry.record_audit(
        "admin",
        &actor,
        &format!(
            "verified {:?} storage path '{}' (fs={})",
            target, resolved.raw_path, fs_type
        ),
    );

    Json(json!({
        "ok": true,
        "target": target,
        "path": resolved.raw_path,
        "resolved_path": resolved_str,
        "fs_type": fs_type,
        "tested_at": now,
        "storage": storage_response_json(&state, &updated),
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct SetStorageReq {
    #[serde(default)]
    pub scratch_path: Option<String>,
    #[serde(default)]
    pub log_path: Option<String>,
    pub logging_enabled: bool,
}

pub async fn handle_set_storage(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(req): Json<SetStorageReq>,
) -> Response {
    let _storage_guard = state.storage_lock.lock().await;
    let mut cfg = match on_db(&state.db, |db| Ok(db.get_logging_storage_config())).await {
        Ok(c) => c,
        Err(e) => return db_err_response(e),
    };

    if let Some(sp) = req.scratch_path {
        let trimmed = sp.trim().to_string();
        if trimmed != cfg.scratch_path {
            cfg.scratch_path = trimmed;
            if !cfg.scratch_is_verified() {
                cfg.scratch_verified_path = None;
                cfg.scratch_verified_resolved = None;
                cfg.scratch_verified_fs = None;
                cfg.scratch_verified_at = None;
            }
        }
    }
    if let Some(lp) = req.log_path {
        let trimmed = lp.trim().to_string();
        if trimmed != cfg.log_path {
            cfg.log_path = trimmed;
            if !cfg.log_is_verified() {
                cfg.log_verified_path = None;
                cfg.log_verified_resolved = None;
                cfg.log_verified_fs = None;
                cfg.log_verified_at = None;
            }
        }
    }

    if req.logging_enabled {
        if !cfg.both_verified() {
            return err(
                StatusCode::BAD_REQUEST,
                "both scratch and log storage locations must pass Test Read/Write before enabling logging",
            );
        }
        let mount_map = state.config.smb_mount_map();
        let allow_local = state.config.allow_local_storage_for_tests;
        let sp = cfg.scratch_path.clone();
        let lp = cfg.log_path.clone();
        let tel = state.telemetry.clone();

        let activate_res = tokio::task::spawn_blocking(move || {
            let scratch_res = resolve_network_path(&sp, &mount_map, allow_local)?;
            let log_res = resolve_network_path(&lp, &mount_map, allow_local)?;
            let archive_dir = log_res.resolved_path.join("archive");
            tel.configure_storage(
                &scratch_res.resolved_path,
                &log_res.resolved_path,
                &archive_dir,
                scratch_res.is_network_fs,
            )?;
            Ok::<_, String>((scratch_res, log_res))
        })
        .await
        .map_err(|e| format!("activate storage task failed: {e}"))
        .and_then(|r| r);

        if let Err(msg) = activate_res {
            return err(StatusCode::BAD_REQUEST, &msg);
        }
        cfg.logging_enabled = true;
    } else {
        // Record the disable audit event before shutting down scratch storage so it isn't dropped.
        state.telemetry.record_audit(
            "admin",
            &actor,
            "disabled logging and scratch storage",
        );
        let tel = state.telemetry.clone();
        let _ = tokio::task::spawn_blocking(move || tel.disable_storage()).await;
        cfg.logging_enabled = false;
    }

    let cfg_save = cfg.clone();
    if let Err(e) = on_db(&state.db, move |db| db.set_logging_storage_config(&cfg_save)).await {
        return db_err_response(e);
    }

    state.settings_notify.notify_waiters();
    if cfg.logging_enabled {
        state.telemetry.record_audit(
            "admin",
            &actor,
            "enabled logging and scratch storage",
        );
    }

    Json(storage_response_json(&state, &cfg)).into_response()
}
