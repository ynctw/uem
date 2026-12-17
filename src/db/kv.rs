//! `kv_settings` documents: dynamic settings, the Open WebUI config, and the model ids the last
//! Open WebUI sync imported.

use super::error::DbError;
use super::models::{DynamicSettings, LoggingStorageConfig, OwuConfig};
use super::ConfigDb;
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

fn default_owu_config() -> OwuConfig {
    OwuConfig {
        enabled: false,
        base_url: "http://open-webui:8080".to_string(),
        api_key: String::new(),
        has_api_key: false,
        clear_api_key: false,
        client_id: None,
        compact_ratio: 1.0,
        sync_capabilities: true,
        last_sync_at: None,
        last_sync_status: None,
    }
}

impl ConfigDb {
    pub(super) fn read_dynamic_settings_locked(conn: &Connection) -> DynamicSettings {
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'dynamic_settings'",
                [],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or(DynamicSettings {
                global_capture_bodies: false,
                flush_interval_minutes: 720,
                archive_after_days: 30,
                poll_interval_seconds: 30,
            })
    }

    pub fn get_dynamic_settings(&self) -> DynamicSettings {
        self.snapshot().settings.clone()
    }

    pub fn set_dynamic_settings(&self, ds: &DynamicSettings) -> Result<(), DbError> {
        {
            let conn = self.lock_conn()?;
            conn.execute(
                "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('dynamic_settings', ?1)",
                params![serde_json::to_string(ds)?],
            )
            ?;
        }
        self.reload_snapshot()?;
        Ok(())
    }

    pub(super) fn serialize_owu_storage(cfg: &OwuConfig) -> Result<String, DbError> {
        serde_json::to_string(&json!({
            "enabled": cfg.enabled,
            "base_url": cfg.base_url,
            "api_key": cfg.api_key,
            "client_id": cfg.client_id,
            "compact_ratio": cfg.compact_ratio,
            "sync_capabilities": cfg.sync_capabilities,
            "last_sync_at": cfg.last_sync_at,
            "last_sync_status": cfg.last_sync_status,
        }))
        .map_err(DbError::from)
    }

    pub(super) fn read_owu_config_locked(conn: &Connection) -> OwuConfig {
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'owu_config'",
                [],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        let mut cfg: OwuConfig = raw
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_else(default_owu_config);
        cfg.has_api_key = !cfg.api_key.is_empty();
        cfg.clear_api_key = false;
        cfg
    }

    /// The stored `OwuConfig` a fresh database starts with. `ensure_bootstrap` inserts it.
    pub(super) fn default_owu_config() -> OwuConfig {
        default_owu_config()
    }

    /// Reads the Open WebUI config from the snapshot, so no caller needs the connection lock.
    /// Both writers below reload the snapshot, so a write is visible immediately.
    pub fn get_owu_config(&self) -> OwuConfig {
        self.snapshot().owu.clone()
    }

    /// Saves OWU config atomically under a single DB lock.
    /// Preserves stored `api_key` if incoming `api_key` is empty unless `clear_api_key` is true.
    pub fn set_owu_config(&self, incoming: &OwuConfig) -> Result<OwuConfig, DbError> {
        let base_trimmed = incoming.base_url.trim().trim_end_matches('/');
        if !base_trimmed.is_empty()
            && !base_trimmed.starts_with("http://")
            && !base_trimmed.starts_with("https://")
        {
            return Err(DbError::invalid("Open WebUI base_url must start with http:// or https://"));
        }
        let conn = self.lock_conn()?;
        let clean_client_id = incoming
            .client_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if let Some(ref cid) = clean_client_id {
            let exists: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM client_profiles WHERE id = ?1)",
                    params![cid],
                    |r| r.get::<_, i64>(0),
                )
                .map(|v| v != 0)
                .unwrap_or(false);
            if !exists {
                return Err(DbError::invalid(format!("Open WebUI client_id '{cid}' not found")));
            }
        }
        let existing = Self::read_owu_config_locked(&conn);
        let final_key = if incoming.clear_api_key {
            String::new()
        } else if incoming.api_key.trim().is_empty() {
            existing.api_key
        } else {
            incoming.api_key.clone()
        };
        let merged = OwuConfig {
            enabled: incoming.enabled,
            base_url: base_trimmed.to_string(),
            has_api_key: !final_key.is_empty(),
            api_key: final_key,
            clear_api_key: false,
            client_id: clean_client_id,
            compact_ratio: incoming.compact_ratio.clamp(0.1, 1.0),
            sync_capabilities: incoming.sync_capabilities,
            last_sync_at: incoming.last_sync_at.clone().or(existing.last_sync_at),
            last_sync_status: incoming
                .last_sync_status
                .clone()
                .or(existing.last_sync_status),
        };
        conn.execute(
            "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('owu_config', ?1)",
            params![Self::serialize_owu_storage(&merged)?],
        )
        ?;
        drop(conn);
        self.reload_snapshot()?;
        Ok(merged)
    }

    /// Atomically updates only `last_sync_at` and `last_sync_status` without clobbering concurrent admin edits.
    pub fn update_owu_sync_status(&self, status: &str) {
        let Ok(conn) = self.lock_conn() else { return };
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'owu_config'",
                [],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        let Some(s) = raw else { return };
        let Ok(mut val) = serde_json::from_str::<Value>(&s) else {
            return;
        };
        val["last_sync_at"] = json!(Utc::now().to_rfc3339());
        val["last_sync_status"] = json!(status);
        if let Ok(encoded) = serde_json::to_string(&val) {
            let _ = conn.execute(
                "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('owu_config', ?1)",
                params![encoded],
            );
            drop(conn);
            let _ = self.reload_snapshot();
        }
    }

    /// Model ids the last successful Open WebUI sync covered. Used to retire stale OWU models.
    pub fn get_owu_imported_ids(&self) -> Vec<String> {
        let Ok(conn) = self.lock_conn() else {
            return vec![];
        };
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'owu_imported_ids'",
                [],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str::<Vec<String>>(&s).ok())
            .unwrap_or_default()
    }

    pub fn set_owu_imported_ids(&self, ids: &[String]) {
        let Ok(conn) = self.lock_conn() else { return };
        let Ok(encoded) = serde_json::to_string(ids) else {
            return;
        };
        let _ = conn.execute(
            "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('owu_imported_ids', ?1)",
            params![encoded],
        );
    }

    pub fn get_logging_storage_config(&self) -> LoggingStorageConfig {
        let Ok(conn) = self.lock_conn() else {
            return LoggingStorageConfig::default();
        };
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'logging_storage_config'",
                [],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default()
    }

    pub fn set_logging_storage_config(&self, cfg: &LoggingStorageConfig) -> Result<(), DbError> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('logging_storage_config', ?1)",
            params![serde_json::to_string(cfg)?],
        )?;
        Ok(())
    }

    pub fn get_module_values(&self, module_id: &str) -> serde_json::Map<String, Value> {
        let Ok(conn) = self.lock_conn() else {
            return serde_json::Map::new();
        };
        let key = format!("pcm_values:{module_id}");
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str::<serde_json::Map<String, Value>>(&s).ok())
            .unwrap_or_default()
    }

    pub fn get_module_values_batch(
        &self,
        module_ids: &[String],
    ) -> std::collections::HashMap<String, serde_json::Map<String, Value>> {
        let mut out = std::collections::HashMap::new();
        let Ok(conn) = self.lock_conn() else {
            return out;
        };
        for mid in module_ids {
            let key = format!("pcm_values:{mid}");
            let raw: Option<String> = conn
                .query_row(
                    "SELECT value FROM kv_settings WHERE key = ?1",
                    params![key],
                    |r| r.get(0),
                )
                .optional()
                .ok()
                .flatten();
            let map = raw
                .and_then(|s| serde_json::from_str::<serde_json::Map<String, Value>>(&s).ok())
                .unwrap_or_default();
            out.insert(mid.clone(), map);
        }
        out
    }

    pub fn set_module_values(
        &self,
        module_id: &str,
        values: &serde_json::Map<String, Value>,
    ) -> Result<(), DbError> {
        let conn = self.lock_conn()?;
        let key = format!("pcm_values:{module_id}");
        conn.execute(
            "INSERT OR REPLACE INTO kv_settings (key, value) VALUES (?1, ?2)",
            params![key, serde_json::to_string(values)?],
        )?;
        Ok(())
    }
}
