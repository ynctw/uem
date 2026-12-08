use crate::auth::{generate_api_key, generate_secret_hex, hash_password};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Backend {
    pub id: String,
    pub name: String,
    pub kind: String, // llamacpp | basalt | vllm | sglang | tts | asr | image | video | generic
    pub base_url: String,
    pub api_key: Option<String>,
    pub enabled: bool,
    pub healthy: bool,
    pub last_seen_at: Option<String>,
    pub last_error: Option<String>,
    pub manual_voices: Vec<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredModel {
    pub backend_id: String,
    pub upstream_id: String,
    pub modality: String, // text | embedding | tts | asr | image | video
    pub context_length: Option<i64>,
    pub max_output_tokens: Option<i64>,
    pub raw_meta: Value,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredVoice {
    pub backend_id: String,
    pub upstream_voice: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelAlias {
    pub id: String,
    pub alias_name: String,
    pub backend_id: String,
    pub upstream_model: String,
    pub modality: String,
    pub default_params: Value,
    pub input_modalities: Vec<String>,
    pub output_modalities: Vec<String>,
    pub supported_parameters: Vec<String>,
    pub context_override: Option<i64>,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoiceAlias {
    pub id: String,
    pub alias_name: String,
    pub backend_id: String,
    pub upstream_model: Option<String>,
    pub upstream_voice: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientProfile {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub allow_all_models: bool,
    pub capture_bodies: bool,
    pub default_params: Value,
    pub enabled: bool,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientModelExposure {
    pub id: String,
    pub client_id: String,
    pub model_name: String, // alias_name or upstream_id exposed to this client
    pub backend_id: Option<String>,
    pub upstream_model: Option<String>,
    pub input_modalities: Vec<String>,
    pub output_modalities: Vec<String>,
    pub supported_parameters: Vec<String>,
    pub context_override: Option<i64>,
    pub param_overrides: Value,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: String,
    pub name: String,
    pub role: String, // admin | client
    pub client_id: Option<String>,
    pub key_prefix: String,
    pub enabled: bool,
    pub created_at: String,
    pub last_used_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwuConfig {
    pub enabled: bool,
    pub base_url: String,
    pub api_key: String,
    pub client_id: Option<String>,
    pub compact_ratio: f64,
    pub sync_capabilities: bool,
    pub last_sync_at: Option<String>,
    pub last_sync_status: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamicSettings {
    pub global_capture_bodies: bool,
    pub flush_interval_minutes: u64,
    pub archive_after_days: u64,
    pub poll_interval_seconds: u64,
}

#[derive(Clone)]
pub struct ConfigDb {
    conn: Arc<Mutex<Connection>>,
}

impl ConfigDb {
    pub fn open(path: &Path) -> Result<Self, String> {
        let conn = Connection::open(path).map_err(|e| format!("open config db: {e}"))?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS kv_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS admin_users (
                username TEXT PRIMARY KEY,
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS backends (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL,
                base_url TEXT NOT NULL,
                api_key TEXT,
                enabled INTEGER NOT NULL DEFAULT 1,
                healthy INTEGER NOT NULL DEFAULT 0,
                last_seen_at TEXT,
                last_error TEXT,
                manual_voices_json TEXT NOT NULL DEFAULT '[]',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS discovered_models (
                backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
                upstream_id TEXT NOT NULL,
                modality TEXT NOT NULL,
                context_length INTEGER,
                max_output_tokens INTEGER,
                raw_meta_json TEXT NOT NULL DEFAULT '{}',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (backend_id, upstream_id)
            );

            CREATE TABLE IF NOT EXISTS discovered_voices (
                backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
                upstream_voice TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (backend_id, upstream_voice)
            );

            CREATE TABLE IF NOT EXISTS model_aliases (
                id TEXT PRIMARY KEY,
                alias_name TEXT NOT NULL UNIQUE,
                backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
                upstream_model TEXT NOT NULL,
                modality TEXT NOT NULL DEFAULT 'text',
                default_params_json TEXT NOT NULL DEFAULT '{}',
                input_modalities_json TEXT NOT NULL DEFAULT '[\"text\",\"image\"]',
                output_modalities_json TEXT NOT NULL DEFAULT '[\"text\"]',
                supported_parameters_json TEXT NOT NULL DEFAULT '[\"temperature\",\"top_p\",\"max_tokens\",\"stop\",\"seed\",\"tools\",\"tool_choice\"]',
                context_override INTEGER,
                enabled INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS voice_aliases (
                id TEXT PRIMARY KEY,
                alias_name TEXT NOT NULL UNIQUE,
                backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
                upstream_model TEXT,
                upstream_voice TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1
            );

            CREATE TABLE IF NOT EXISTS client_profiles (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL UNIQUE,
                description TEXT,
                allow_all_models INTEGER NOT NULL DEFAULT 1,
                capture_bodies INTEGER NOT NULL DEFAULT 0,
                default_params_json TEXT NOT NULL DEFAULT '{}',
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS client_model_exposures (
                id TEXT PRIMARY KEY,
                client_id TEXT NOT NULL REFERENCES client_profiles(id) ON DELETE CASCADE,
                model_name TEXT NOT NULL,
                backend_id TEXT REFERENCES backends(id) ON DELETE CASCADE,
                upstream_model TEXT,
                input_modalities_json TEXT NOT NULL DEFAULT '[\"text\",\"image\"]',
                output_modalities_json TEXT NOT NULL DEFAULT '[\"text\"]',
                supported_parameters_json TEXT NOT NULL DEFAULT '[\"temperature\",\"top_p\",\"max_tokens\",\"stop\",\"seed\",\"tools\",\"tool_choice\"]',
                context_override INTEGER,
                param_overrides_json TEXT NOT NULL DEFAULT '{}',
                enabled INTEGER NOT NULL DEFAULT 1,
                UNIQUE(client_id, model_name)
            );

            CREATE TABLE IF NOT EXISTS api_keys (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                role TEXT NOT NULL,
                client_id TEXT REFERENCES client_profiles(id) ON DELETE CASCADE,
                key_hash TEXT NOT NULL UNIQUE,
                key_prefix TEXT NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1,
                created_at TEXT NOT NULL,
                last_used_at TEXT
            );
            ",
        )
        .map_err(|e| format!("init config schema: {e}"))?;

        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        Ok(db)
    }

    pub fn ensure_bootstrap(
        &self,
        admin_username: &str,
        admin_password_env: Option<&str>,
        flush_interval_minutes: u64,
        archive_after_days: u64,
        poll_interval_seconds: u64,
    ) -> Result<(Option<String>, Option<String>), String> {
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();

        // Session signing secret
        let has_secret: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'session_secret'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        if has_secret.is_none() {
            let secret = generate_secret_hex(32);
            conn.execute(
                "INSERT INTO kv_settings (key, value) VALUES ('session_secret', ?1)",
                params![secret],
            )
            .map_err(|e| e.to_string())?;
        }

        // Dynamic settings defaults
        let has_dyn: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'dynamic_settings'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        if has_dyn.is_none() {
            let ds = DynamicSettings {
                global_capture_bodies: false,
                flush_interval_minutes,
                archive_after_days,
                poll_interval_seconds,
            };
            conn.execute(
                "INSERT INTO kv_settings (key, value) VALUES ('dynamic_settings', ?1)",
                params![serde_json::to_string(&ds).unwrap()],
            )
            .map_err(|e| e.to_string())?;
        }

        // OWU defaults
        let has_owu: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'owu_config'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        if has_owu.is_none() {
            let owu = OwuConfig {
                enabled: false,
                base_url: "http://open-webui:8080".to_string(),
                api_key: String::new(),
                client_id: None,
                compact_ratio: 1.0,
                sync_capabilities: true,
                last_sync_at: None,
                last_sync_status: None,
            };
            conn.execute(
                "INSERT INTO kv_settings (key, value) VALUES ('owu_config', ?1)",
                params![serde_json::to_string(&owu).unwrap()],
            )
            .map_err(|e| e.to_string())?;
        }

        // Admin user
        let user_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM admin_users", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let mut generated_pw = None;
        if user_count == 0 {
            let pw = match admin_password_env {
                Some(p) => p.to_string(),
                None => {
                    let p = generate_secret_hex(12);
                    generated_pw = Some(p.clone());
                    p
                }
            };
            let hash = hash_password(&pw)?;
            conn.execute(
                "INSERT INTO admin_users (username, password_hash, created_at) VALUES (?1, ?2, ?3)",
                params![admin_username, hash, now],
            )
            .map_err(|e| e.to_string())?;
        }

        // Default client profile ("default")
        let client_count: i64 = conn
            .query_row("SELECT COUNT(*) FROM client_profiles", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        if client_count == 0 {
            let cid = Uuid::new_v4().to_string();
            conn.execute(
                "INSERT INTO client_profiles (id, name, description, allow_all_models, capture_bodies, default_params_json, enabled, created_at)
                 VALUES (?1, 'default', 'Default client profile', 1, 0, '{}', 1, ?2)",
                params![cid, now],
            )
            .map_err(|e| e.to_string())?;
        }

        // Bootstrap admin API key if none exists
        let admin_key_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM api_keys WHERE role = 'admin'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())?;
        let mut generated_admin_key = None;
        if admin_key_count == 0 {
            let (raw, hash, prefix) = generate_api_key("uem_admin");
            let kid = Uuid::new_v4().to_string();
            conn.execute(
                "INSERT INTO api_keys (id, name, role, client_id, key_hash, key_prefix, enabled, created_at)
                 VALUES (?1, 'bootstrap-admin', 'admin', NULL, ?2, ?3, 1, ?4)",
                params![kid, hash, prefix, now],
            )
            .map_err(|e| e.to_string())?;
            generated_admin_key = Some(raw);
        }

        Ok((generated_pw, generated_admin_key))
    }

    pub fn get_session_secret(&self) -> String {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT value FROM kv_settings WHERE key = 'session_secret'",
            [],
            |r| r.get(0),
        )
        .unwrap_or_else(|_| "fallback-secret".to_string())
    }

    pub fn get_admin_password_hash(&self, username: &str) -> Option<String> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT password_hash FROM admin_users WHERE username = ?1",
            params![username],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    pub fn update_admin_password(&self, username: &str, new_password: &str) -> Result<(), String> {
        let hash = hash_password(new_password)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE admin_users SET password_hash = ?1 WHERE username = ?2",
            params![hash, username],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn get_dynamic_settings(&self) -> DynamicSettings {
        let conn = self.conn.lock().unwrap();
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

    pub fn set_dynamic_settings(&self, ds: &DynamicSettings) -> Result<(), String> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('dynamic_settings', ?1)",
            params![serde_json::to_string(ds).map_err(|e| e.to_string())?],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn get_owu_config(&self) -> OwuConfig {
        let conn = self.conn.lock().unwrap();
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'owu_config'",
                [],
                |r| r.get(0),
            )
            .optional()
            .ok()
            .flatten();
        raw.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or(OwuConfig {
                enabled: false,
                base_url: "http://open-webui:8080".to_string(),
                api_key: String::new(),
                client_id: None,
                compact_ratio: 1.0,
                sync_capabilities: true,
                last_sync_at: None,
                last_sync_status: None,
            })
    }

    pub fn set_owu_config(&self, cfg: &OwuConfig) -> Result<(), String> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('owu_config', ?1)",
            params![serde_json::to_string(cfg).map_err(|e| e.to_string())?],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    // ---- Backends ----

    pub fn list_backends(&self) -> Vec<Backend> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT id, name, kind, base_url, api_key, enabled, healthy, last_seen_at, last_error, manual_voices_json, created_at
                 FROM backends ORDER BY name ASC",
            )
            .unwrap();
        stmt.query_map([], |r| {
            let voices_str: String = r.get(9)?;
            Ok(Backend {
                id: r.get(0)?,
                name: r.get(1)?,
                kind: r.get(2)?,
                base_url: r.get(3)?,
                api_key: r.get(4)?,
                enabled: r.get::<_, i64>(5)? != 0,
                healthy: r.get::<_, i64>(6)? != 0,
                last_seen_at: r.get(7)?,
                last_error: r.get(8)?,
                manual_voices: serde_json::from_str(&voices_str).unwrap_or_default(),
                created_at: r.get(10)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn get_backend(&self, id: &str) -> Option<Backend> {
        self.list_backends().into_iter().find(|b| b.id == id)
    }

    pub fn upsert_backend(
        &self,
        id: Option<String>,
        name: String,
        kind: String,
        base_url: String,
        api_key: Option<String>,
        enabled: bool,
        manual_voices: Vec<String>,
    ) -> Result<Backend, String> {
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        let clean_url = base_url.trim_end_matches('/').to_string();
        let voices_json = serde_json::to_string(&manual_voices).map_err(|e| e.to_string())?;

        if let Some(existing_id) = id {
            let updated = conn
                .execute(
                    "UPDATE backends SET name=?1, kind=?2, base_url=?3, api_key=?4, enabled=?5, manual_voices_json=?6 WHERE id=?7",
                    params![name, kind, clean_url, api_key, enabled as i64, voices_json, existing_id],
                )
                .map_err(|e| e.to_string())?;
            if updated == 0 {
                return Err("backend not found".to_string());
            }
            drop(conn);
            return self.get_backend(&existing_id).ok_or_else(|| "backend not found".to_string());
        }

        let new_id = Uuid::new_v4().to_string();
        conn.execute(
            "INSERT INTO backends (id, name, kind, base_url, api_key, enabled, healthy, manual_voices_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?8)",
            params![new_id, name, kind, clean_url, api_key, enabled as i64, voices_json, now],
        )
        .map_err(|e| e.to_string())?;
        drop(conn);
        self.get_backend(&new_id).ok_or_else(|| "insert failed".to_string())
    }

    pub fn delete_backend(&self, id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().unwrap();
        let n = conn
            .execute("DELETE FROM backends WHERE id = ?1", params![id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    pub fn update_backend_health(&self, id: &str, healthy: bool, error: Option<&str>) {
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        let _ = conn.execute(
            "UPDATE backends SET healthy = ?1, last_seen_at = CASE WHEN ?1 = 1 THEN ?2 ELSE last_seen_at END, last_error = ?3 WHERE id = ?4",
            params![healthy as i64, now, error, id],
        );
    }

    // ---- Discovered models & voices ----

    pub fn replace_discovered_models(&self, backend_id: &str, models: &[DiscoveredModel]) {
        let conn = self.conn.lock().unwrap();
        let _ = conn.execute(
            "DELETE FROM discovered_models WHERE backend_id = ?1",
            params![backend_id],
        );
        for m in models {
            let _ = conn.execute(
                "INSERT OR REPLACE INTO discovered_models (backend_id, upstream_id, modality, context_length, max_output_tokens, raw_meta_json, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    m.backend_id,
                    m.upstream_id,
                    m.modality,
                    m.context_length,
                    m.max_output_tokens,
                    serde_json::to_string(&m.raw_meta).unwrap_or_else(|_| "{}".to_string()),
                    m.updated_at
                ],
            );
        }
    }

    pub fn list_discovered_models(&self) -> Vec<DiscoveredModel> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT backend_id, upstream_id, modality, context_length, max_output_tokens, raw_meta_json, updated_at
                 FROM discovered_models ORDER BY upstream_id ASC",
            )
            .unwrap();
        stmt.query_map([], |r| {
            let meta_s: String = r.get(5)?;
            Ok(DiscoveredModel {
                backend_id: r.get(0)?,
                upstream_id: r.get(1)?,
                modality: r.get(2)?,
                context_length: r.get(3)?,
                max_output_tokens: r.get(4)?,
                raw_meta: serde_json::from_str(&meta_s).unwrap_or_else(|_| json!({})),
                updated_at: r.get(6)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn replace_discovered_voices(&self, backend_id: &str, voices: &[String]) {
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        let _ = conn.execute(
            "DELETE FROM discovered_voices WHERE backend_id = ?1",
            params![backend_id],
        );
        for v in voices {
            let _ = conn.execute(
                "INSERT OR REPLACE INTO discovered_voices (backend_id, upstream_voice, updated_at) VALUES (?1, ?2, ?3)",
                params![backend_id, v, now],
            );
        }
    }

    pub fn list_discovered_voices(&self) -> Vec<DiscoveredVoice> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT backend_id, upstream_voice, updated_at FROM discovered_voices ORDER BY upstream_voice ASC")
            .unwrap();
        stmt.query_map([], |r| {
            Ok(DiscoveredVoice {
                backend_id: r.get(0)?,
                upstream_voice: r.get(1)?,
                updated_at: r.get(2)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    // ---- Model Aliases ----

    pub fn list_model_aliases(&self) -> Vec<ModelAlias> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT id, alias_name, backend_id, upstream_model, modality, default_params_json, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, enabled
                 FROM model_aliases ORDER BY alias_name ASC",
            )
            .unwrap();
        stmt.query_map([], |r| {
            let dp: String = r.get(5)?;
            let im: String = r.get(6)?;
            let om: String = r.get(7)?;
            let sp: String = r.get(8)?;
            Ok(ModelAlias {
                id: r.get(0)?,
                alias_name: r.get(1)?,
                backend_id: r.get(2)?,
                upstream_model: r.get(3)?,
                modality: r.get(4)?,
                default_params: serde_json::from_str(&dp).unwrap_or_else(|_| json!({})),
                input_modalities: serde_json::from_str(&im).unwrap_or_else(|_| vec!["text".into(), "image".into()]),
                output_modalities: serde_json::from_str(&om).unwrap_or_else(|_| vec!["text".into()]),
                supported_parameters: serde_json::from_str(&sp).unwrap_or_default(),
                context_override: r.get(9)?,
                enabled: r.get::<_, i64>(10)? != 0,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn upsert_model_alias(&self, mut a: ModelAlias) -> Result<ModelAlias, String> {
        let conn = self.conn.lock().unwrap();
        if a.id.is_empty() {
            a.id = Uuid::new_v4().to_string();
        }
        conn.execute(
            "INSERT OR REPLACE INTO model_aliases
             (id, alias_name, backend_id, upstream_model, modality, default_params_json, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, enabled)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                a.id,
                a.alias_name,
                a.backend_id,
                a.upstream_model,
                a.modality,
                serde_json::to_string(&a.default_params).unwrap_or_else(|_| "{}".into()),
                serde_json::to_string(&a.input_modalities).unwrap_or_else(|_| "[\"text\",\"image\"]".into()),
                serde_json::to_string(&a.output_modalities).unwrap_or_else(|_| "[\"text\"]".into()),
                serde_json::to_string(&a.supported_parameters).unwrap_or_else(|_| "[]".into()),
                a.context_override,
                a.enabled as i64
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(a)
    }

    pub fn delete_model_alias(&self, id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().unwrap();
        let n = conn
            .execute("DELETE FROM model_aliases WHERE id = ?1", params![id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    // ---- Voice Aliases ----

    pub fn list_voice_aliases(&self) -> Vec<VoiceAlias> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT id, alias_name, backend_id, upstream_model, upstream_voice, enabled FROM voice_aliases ORDER BY alias_name ASC")
            .unwrap();
        stmt.query_map([], |r| {
            Ok(VoiceAlias {
                id: r.get(0)?,
                alias_name: r.get(1)?,
                backend_id: r.get(2)?,
                upstream_model: r.get(3)?,
                upstream_voice: r.get(4)?,
                enabled: r.get::<_, i64>(5)? != 0,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn upsert_voice_alias(&self, mut v: VoiceAlias) -> Result<VoiceAlias, String> {
        let conn = self.conn.lock().unwrap();
        if v.id.is_empty() {
            v.id = Uuid::new_v4().to_string();
        }
        conn.execute(
            "INSERT OR REPLACE INTO voice_aliases (id, alias_name, backend_id, upstream_model, upstream_voice, enabled)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![v.id, v.alias_name, v.backend_id, v.upstream_model, v.upstream_voice, v.enabled as i64],
        )
        .map_err(|e| e.to_string())?;
        Ok(v)
    }

    pub fn delete_voice_alias(&self, id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().unwrap();
        let n = conn
            .execute("DELETE FROM voice_aliases WHERE id = ?1", params![id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    // ---- Client Profiles & Model Exposures ----

    pub fn list_clients(&self) -> Vec<ClientProfile> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT id, name, description, allow_all_models, capture_bodies, default_params_json, enabled, created_at FROM client_profiles ORDER BY name ASC")
            .unwrap();
        stmt.query_map([], |r| {
            let dp: String = r.get(5)?;
            Ok(ClientProfile {
                id: r.get(0)?,
                name: r.get(1)?,
                description: r.get(2)?,
                allow_all_models: r.get::<_, i64>(3)? != 0,
                capture_bodies: r.get::<_, i64>(4)? != 0,
                default_params: serde_json::from_str(&dp).unwrap_or_else(|_| json!({})),
                enabled: r.get::<_, i64>(6)? != 0,
                created_at: r.get(7)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn get_client(&self, id: &str) -> Option<ClientProfile> {
        self.list_clients().into_iter().find(|c| c.id == id)
    }

    pub fn upsert_client(&self, mut c: ClientProfile) -> Result<ClientProfile, String> {
        let conn = self.conn.lock().unwrap();
        if c.id.is_empty() {
            c.id = Uuid::new_v4().to_string();
        }
        if c.created_at.is_empty() {
            c.created_at = Utc::now().to_rfc3339();
        }
        conn.execute(
            "INSERT OR REPLACE INTO client_profiles (id, name, description, allow_all_models, capture_bodies, default_params_json, enabled, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                c.id,
                c.name,
                c.description,
                c.allow_all_models as i64,
                c.capture_bodies as i64,
                serde_json::to_string(&c.default_params).unwrap_or_else(|_| "{}".into()),
                c.enabled as i64,
                c.created_at
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(c)
    }

    pub fn delete_client(&self, id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().unwrap();
        let n = conn
            .execute("DELETE FROM client_profiles WHERE id = ?1", params![id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    pub fn list_client_exposures(&self, client_id: Option<&str>) -> Vec<ClientModelExposure> {
        let conn = self.conn.lock().unwrap();
        let sql = if client_id.is_some() {
            "SELECT id, client_id, model_name, backend_id, upstream_model, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, param_overrides_json, enabled
             FROM client_model_exposures WHERE client_id = ?1 ORDER BY model_name ASC"
        } else {
            "SELECT id, client_id, model_name, backend_id, upstream_model, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, param_overrides_json, enabled
             FROM client_model_exposures ORDER BY client_id, model_name ASC"
        };
        let mut stmt = conn.prepare(sql).unwrap();
        let map_row = |r: &rusqlite::Row<'_>| -> rusqlite::Result<ClientModelExposure> {
            let im: String = r.get(5)?;
            let om: String = r.get(6)?;
            let sp: String = r.get(7)?;
            let po: String = r.get(9)?;
            Ok(ClientModelExposure {
                id: r.get(0)?,
                client_id: r.get(1)?,
                model_name: r.get(2)?,
                backend_id: r.get(3)?,
                upstream_model: r.get(4)?,
                input_modalities: serde_json::from_str(&im).unwrap_or_else(|_| vec!["text".into(), "image".into()]),
                output_modalities: serde_json::from_str(&om).unwrap_or_else(|_| vec!["text".into()]),
                supported_parameters: serde_json::from_str(&sp).unwrap_or_default(),
                context_override: r.get(8)?,
                param_overrides: serde_json::from_str(&po).unwrap_or_else(|_| json!({})),
                enabled: r.get::<_, i64>(10)? != 0,
            })
        };
        if let Some(cid) = client_id {
            stmt.query_map(params![cid], map_row)
                .unwrap()
                .filter_map(Result::ok)
                .collect()
        } else {
            stmt.query_map([], map_row)
                .unwrap()
                .filter_map(Result::ok)
                .collect()
        }
    }

    pub fn upsert_client_exposure(&self, mut ex: ClientModelExposure) -> Result<ClientModelExposure, String> {
        let conn = self.conn.lock().unwrap();
        if ex.id.is_empty() {
            ex.id = Uuid::new_v4().to_string();
        }
        conn.execute(
            "INSERT OR REPLACE INTO client_model_exposures
             (id, client_id, model_name, backend_id, upstream_model, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, param_overrides_json, enabled)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                ex.id,
                ex.client_id,
                ex.model_name,
                ex.backend_id,
                ex.upstream_model,
                serde_json::to_string(&ex.input_modalities).unwrap_or_else(|_| "[\"text\",\"image\"]".into()),
                serde_json::to_string(&ex.output_modalities).unwrap_or_else(|_| "[\"text\"]".into()),
                serde_json::to_string(&ex.supported_parameters).unwrap_or_else(|_| "[]".into()),
                ex.context_override,
                serde_json::to_string(&ex.param_overrides).unwrap_or_else(|_| "{}".into()),
                ex.enabled as i64
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(ex)
    }

    pub fn delete_client_exposure(&self, id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().unwrap();
        let n = conn
            .execute("DELETE FROM client_model_exposures WHERE id = ?1", params![id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    // ---- API Keys ----

    pub fn list_api_keys(&self) -> Vec<ApiKeyRecord> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT id, name, role, client_id, key_prefix, enabled, created_at, last_used_at FROM api_keys ORDER BY created_at DESC")
            .unwrap();
        stmt.query_map([], |r| {
            Ok(ApiKeyRecord {
                id: r.get(0)?,
                name: r.get(1)?,
                role: r.get(2)?,
                client_id: r.get(3)?,
                key_prefix: r.get(4)?,
                enabled: r.get::<_, i64>(5)? != 0,
                created_at: r.get(6)?,
                last_used_at: r.get(7)?,
            })
        })
        .unwrap()
        .filter_map(Result::ok)
        .collect()
    }

    pub fn create_api_key(
        &self,
        name: String,
        role: String,
        client_id: Option<String>,
    ) -> Result<(ApiKeyRecord, String), String> {
        let prefix_tag = if role == "admin" { "uem_admin" } else { "uem_client" };
        let (raw, key_hash, key_prefix) = generate_api_key(prefix_tag);
        let id = Uuid::new_v4().to_string();
        let now = Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO api_keys (id, name, role, client_id, key_hash, key_prefix, enabled, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7)",
            params![id, name, role, client_id, key_hash, key_prefix, now],
        )
        .map_err(|e| e.to_string())?;
        Ok((
            ApiKeyRecord {
                id,
                name,
                role,
                client_id,
                key_prefix,
                enabled: true,
                created_at: now,
                last_used_at: None,
            },
            raw,
        ))
    }

    pub fn revoke_api_key(&self, id: &str) -> Result<bool, String> {
        let conn = self.conn.lock().unwrap();
        let n = conn
            .execute("DELETE FROM api_keys WHERE id = ?1", params![id])
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    }

    pub fn authenticate_key(&self, raw_key: &str) -> Option<ApiKeyRecord> {
        let key_hash = crate::auth::sha256_hex(raw_key);
        let conn = self.conn.lock().unwrap();
        let rec: Option<ApiKeyRecord> = conn
            .query_row(
                "SELECT id, name, role, client_id, key_prefix, enabled, created_at, last_used_at
                 FROM api_keys WHERE key_hash = ?1 AND enabled = 1",
                params![key_hash],
                |r| {
                    Ok(ApiKeyRecord {
                        id: r.get(0)?,
                        name: r.get(1)?,
                        role: r.get(2)?,
                        client_id: r.get(3)?,
                        key_prefix: r.get(4)?,
                        enabled: r.get::<_, i64>(5)? != 0,
                        created_at: r.get(6)?,
                        last_used_at: r.get(7)?,
                    })
                },
            )
            .optional()
            .ok()
            .flatten();
        if let Some(ref r) = rec {
            let now = Utc::now().to_rfc3339();
            let _ = conn.execute(
                "UPDATE api_keys SET last_used_at = ?1 WHERE id = ?2",
                params![now, r.id],
            );
        }
        rec
    }
}
