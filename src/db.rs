use crate::auth::{generate_api_key, generate_secret_hex, hash_password, sha256_hex};
use arc_swap::ArcSwap;
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

fn default_true() -> bool {
    true
}

fn default_text_modality() -> String {
    "text".to_string()
}

fn default_json_object() -> Value {
    json!({})
}

fn default_input_modalities() -> Vec<String> {
    vec!["text".to_string(), "image".to_string()]
}

fn default_output_modalities() -> Vec<String> {
    vec!["text".to_string()]
}

fn default_supported_parameters() -> Vec<String> {
    vec![
        "temperature".to_string(),
        "top_p".to_string(),
        "max_tokens".to_string(),
        "stop".to_string(),
        "seed".to_string(),
        "tools".to_string(),
        "tool_choice".to_string(),
    ]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Backend {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub base_url: String,
    #[serde(skip_serializing, default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub has_api_key: bool,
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
    pub modality: String,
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
    #[serde(default)]
    pub id: String,
    pub alias_name: String,
    pub backend_id: String,
    pub upstream_model: String,
    #[serde(default = "default_text_modality")]
    pub modality: String,
    #[serde(default = "default_json_object")]
    pub default_params: Value,
    #[serde(default = "default_input_modalities")]
    pub input_modalities: Vec<String>,
    #[serde(default = "default_output_modalities")]
    pub output_modalities: Vec<String>,
    #[serde(default = "default_supported_parameters")]
    pub supported_parameters: Vec<String>,
    #[serde(default)]
    pub context_override: Option<i64>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoiceAlias {
    #[serde(default)]
    pub id: String,
    pub alias_name: String,
    pub backend_id: String,
    #[serde(default)]
    pub upstream_model: Option<String>,
    pub upstream_voice: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientProfile {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default = "default_true")]
    pub allow_all_models: bool,
    #[serde(default)]
    pub capture_bodies: bool,
    #[serde(default = "default_json_object")]
    pub default_params: Value,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientModelExposure {
    #[serde(default)]
    pub id: String,
    pub client_id: String,
    pub model_name: String,
    #[serde(default)]
    pub backend_id: Option<String>,
    #[serde(default)]
    pub upstream_model: Option<String>,
    #[serde(default = "default_input_modalities")]
    pub input_modalities: Vec<String>,
    #[serde(default = "default_output_modalities")]
    pub output_modalities: Vec<String>,
    #[serde(default = "default_supported_parameters")]
    pub supported_parameters: Vec<String>,
    #[serde(default)]
    pub context_override: Option<i64>,
    #[serde(default = "default_json_object")]
    pub param_overrides: Value,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: String,
    pub name: String,
    pub role: String,
    pub client_id: Option<String>,
    #[serde(skip_serializing)]
    pub key_hash: String,
    pub key_prefix: String,
    pub enabled: bool,
    pub created_at: String,
    pub last_used_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwuConfig {
    pub enabled: bool,
    pub base_url: String,
    #[serde(skip_serializing, default)]
    pub api_key: String,
    #[serde(default)]
    pub has_api_key: bool,
    #[serde(skip_serializing, default)]
    pub clear_api_key: bool,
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

/// Lock-free, pre-indexed in-memory snapshot for the inference hot path
/// (zero SQLite queries and zero per-request HashMap allocations per /v1/* request).
#[derive(Debug, Clone)]
pub struct ConfigSnapshot {
    pub session_secret: String,
    pub settings: DynamicSettings,
    /// Open WebUI integration config. Part of the snapshot so no read of it needs the connection
    /// lock.
    pub owu: OwuConfig,
    pub backends: Vec<Backend>,
    pub discovered_models: Vec<DiscoveredModel>,
    pub discovered_voices: Vec<DiscoveredVoice>,
    pub model_aliases: Vec<ModelAlias>,
    pub voice_aliases: Vec<VoiceAlias>,
    pub clients: Vec<ClientProfile>,
    pub exposures: Vec<ClientModelExposure>,
    pub api_keys_by_hash: HashMap<String, ApiKeyRecord>,
    // Pre-indexed O(1) lookup tables
    pub backends_by_id: HashMap<String, usize>,
    pub clients_by_id: HashMap<String, usize>,
    pub model_aliases_by_name: HashMap<String, usize>,
    pub voice_aliases_by_name: HashMap<String, usize>,
    pub exposures_by_client_model: HashMap<(String, String), usize>,
    pub discovered_by_upstream: HashMap<String, Vec<usize>>,
}

#[derive(Clone)]
pub struct ConfigDb {
    conn: Arc<Mutex<Connection>>,
    snapshot: Arc<ArcSwap<ConfigSnapshot>>,
    pending_key_touches: Arc<Mutex<HashMap<String, String>>>,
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

            CREATE TABLE IF NOT EXISTS video_jobs (
                job_id TEXT PRIMARY KEY,
                backend_id TEXT NOT NULL,
                client_id TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            ",
        )
        .map_err(|e| format!("init config schema: {e}"))?;

        let empty = ConfigSnapshot {
            session_secret: generate_secret_hex(32),
            settings: DynamicSettings {
                global_capture_bodies: false,
                flush_interval_minutes: 720,
                archive_after_days: 30,
                poll_interval_seconds: 30,
            },
            owu: Self::read_owu_config_locked(&conn),
            backends: vec![],
            discovered_models: vec![],
            discovered_voices: vec![],
            model_aliases: vec![],
            voice_aliases: vec![],
            clients: vec![],
            exposures: vec![],
            api_keys_by_hash: HashMap::new(),
            backends_by_id: HashMap::new(),
            clients_by_id: HashMap::new(),
            model_aliases_by_name: HashMap::new(),
            voice_aliases_by_name: HashMap::new(),
            exposures_by_client_model: HashMap::new(),
            discovered_by_upstream: HashMap::new(),
        };

        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
            snapshot: Arc::new(ArcSwap::from_pointee(empty)),
            pending_key_touches: Arc::new(Mutex::new(HashMap::new())),
        };
        Ok(db)
    }

    pub fn snapshot(&self) -> Arc<ConfigSnapshot> {
        self.snapshot.load_full()
    }

    fn lock_conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>, String> {
        self.conn
            .lock()
            .map_err(|_| "config db mutex poisoned".to_string())
    }

    pub fn reload_snapshot(&self) -> Result<(), String> {
        let conn = self.lock_conn()?;
        let snap = Self::build_snapshot_locked(&conn)?;
        self.snapshot.store(Arc::new(snap));
        Ok(())
    }

    fn build_snapshot_locked(conn: &Connection) -> Result<ConfigSnapshot, String> {
        let session_secret: String = conn
            .query_row(
                "SELECT value FROM kv_settings WHERE key = 'session_secret'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| format!("missing session_secret: {e}"))?;

        let settings = Self::read_dynamic_settings_locked(conn);
        let owu = Self::read_owu_config_locked(conn);
        let backends = Self::read_backends_locked(conn)?;
        let discovered_models = Self::read_discovered_models_locked(conn)?;
        let discovered_voices = Self::read_discovered_voices_locked(conn)?;
        let model_aliases = Self::read_model_aliases_locked(conn)?;
        let voice_aliases = Self::read_voice_aliases_locked(conn)?;
        let clients = Self::read_clients_locked(conn)?;
        let exposures = Self::read_exposures_locked(conn, None)?;
        let keys = Self::read_api_keys_locked(conn)?;

        let mut api_keys_by_hash = HashMap::with_capacity(keys.len());
        for k in keys {
            if k.enabled {
                api_keys_by_hash.insert(k.key_hash.clone(), k);
            }
        }

        let mut backends_by_id = HashMap::with_capacity(backends.len());
        for (i, b) in backends.iter().enumerate() {
            backends_by_id.insert(b.id.clone(), i);
        }

        let mut clients_by_id = HashMap::with_capacity(clients.len());
        for (i, c) in clients.iter().enumerate() {
            clients_by_id.insert(c.id.clone(), i);
        }

        let mut model_aliases_by_name = HashMap::with_capacity(model_aliases.len());
        for (i, a) in model_aliases.iter().enumerate() {
            if a.enabled {
                model_aliases_by_name.insert(a.alias_name.clone(), i);
            }
        }

        let mut voice_aliases_by_name = HashMap::with_capacity(voice_aliases.len());
        for (i, v) in voice_aliases.iter().enumerate() {
            if v.enabled {
                voice_aliases_by_name.insert(v.alias_name.clone(), i);
            }
        }

        let mut exposures_by_client_model = HashMap::with_capacity(exposures.len());
        for (i, e) in exposures.iter().enumerate() {
            if e.enabled {
                exposures_by_client_model.insert((e.client_id.clone(), e.model_name.clone()), i);
            }
        }

        let mut discovered_by_upstream: HashMap<String, Vec<usize>> = HashMap::new();
        for (i, dm) in discovered_models.iter().enumerate() {
            discovered_by_upstream
                .entry(dm.upstream_id.clone())
                .or_default()
                .push(i);
        }

        Ok(ConfigSnapshot {
            session_secret,
            settings,
            owu,
            backends,
            discovered_models,
            discovered_voices,
            model_aliases,
            voice_aliases,
            clients,
            exposures,
            api_keys_by_hash,
            backends_by_id,
            clients_by_id,
            model_aliases_by_name,
            voice_aliases_by_name,
            exposures_by_client_model,
            discovered_by_upstream,
        })
    }

    pub fn ensure_bootstrap(
        &self,
        admin_username: &str,
        admin_password_env: Option<&str>,
        flush_interval_minutes: u64,
        archive_after_days: u64,
        poll_interval_seconds: u64,
    ) -> Result<(Option<String>, Option<String>), String> {
        let (generated_pw, generated_admin_key) = {
            let conn = self.lock_conn()?;
            let now = Utc::now().to_rfc3339();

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
                    params![serde_json::to_string(&ds).map_err(|e| e.to_string())?],
                )
                .map_err(|e| e.to_string())?;
            }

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
                    has_api_key: false,
                    clear_api_key: false,
                    client_id: None,
                    compact_ratio: 1.0,
                    sync_capabilities: true,
                    last_sync_at: None,
                    last_sync_status: None,
                };
                conn.execute(
                    "INSERT INTO kv_settings (key, value) VALUES ('owu_config', ?1)",
                    params![Self::serialize_owu_storage(&owu)?],
                )
                .map_err(|e| e.to_string())?;
            }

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

            (generated_pw, generated_admin_key)
        };

        self.reload_snapshot()?;
        Ok((generated_pw, generated_admin_key))
    }

    pub fn get_session_secret(&self) -> String {
        self.snapshot().session_secret.clone()
    }

    pub fn get_admin_password_hash(&self, username: &str) -> Option<String> {
        let conn = self.lock_conn().ok()?;
        conn.query_row(
            "SELECT password_hash FROM admin_users WHERE username = ?1",
            params![username],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    /// Atomically updates an existing admin user's password and rotates `session_secret`.
    pub fn update_admin_password(&self, username: &str, new_password: &str) -> Result<(), String> {
        let hash = hash_password(new_password)?;
        {
            let conn = self.lock_conn()?;
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
            let n = tx
                .execute(
                    "UPDATE admin_users SET password_hash = ?1 WHERE username = ?2",
                    params![hash, username],
                )
                .map_err(|e| e.to_string())?;
            if n == 0 {
                return Err(format!("admin user '{username}' not found"));
            }
            let new_secret = generate_secret_hex(32);
            tx.execute(
                "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('session_secret', ?1)",
                params![new_secret],
            )
            .map_err(|e| e.to_string())?;
            tx.commit().map_err(|e| e.to_string())?;
        }
        self.reload_snapshot()?;
        Ok(())
    }

    fn read_dynamic_settings_locked(conn: &Connection) -> DynamicSettings {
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

    pub fn set_dynamic_settings(&self, ds: &DynamicSettings) -> Result<(), String> {
        {
            let conn = self.lock_conn()?;
            conn.execute(
                "INSERT OR REPLACE INTO kv_settings (key, value) VALUES ('dynamic_settings', ?1)",
                params![serde_json::to_string(ds).map_err(|e| e.to_string())?],
            )
            .map_err(|e| e.to_string())?;
        }
        self.reload_snapshot()?;
        Ok(())
    }

    fn serialize_owu_storage(cfg: &OwuConfig) -> Result<String, String> {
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
        .map_err(|e| e.to_string())
    }

    fn read_owu_config_locked(conn: &Connection) -> OwuConfig {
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
            .unwrap_or(OwuConfig {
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
            });
        cfg.has_api_key = !cfg.api_key.is_empty();
        cfg.clear_api_key = false;
        cfg
    }

    /// Reads the Open WebUI config from the snapshot, so no caller needs the connection lock.
    /// Both writers below reload the snapshot, so a write is visible immediately.
    pub fn get_owu_config(&self) -> OwuConfig {
        self.snapshot().owu.clone()
    }

    /// Saves OWU config atomically under a single DB lock.
    /// Preserves stored `api_key` if incoming `api_key` is empty unless `clear_api_key` is true.
    pub fn set_owu_config(&self, incoming: &OwuConfig) -> Result<OwuConfig, String> {
        let conn = self.lock_conn()?;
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
            base_url: incoming.base_url.trim_end_matches('/').to_string(),
            has_api_key: !final_key.is_empty(),
            api_key: final_key,
            clear_api_key: false,
            client_id: incoming
                .client_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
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
        .map_err(|e| e.to_string())?;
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

    // ---- Persistent Video Job Ownership ----

    pub fn record_video_job(&self, job_id: &str, backend_id: &str, client_id: &str) {
        if let Ok(conn) = self.lock_conn() {
            let _ = conn.execute(
                "INSERT OR REPLACE INTO video_jobs (job_id, backend_id, client_id, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![job_id, backend_id, client_id, Utc::now().to_rfc3339()],
            );
            let _ = conn.execute(
                "DELETE FROM video_jobs WHERE rowid <= (
                    SELECT rowid FROM video_jobs ORDER BY rowid DESC LIMIT 1 OFFSET 2000
                 )",
                [],
            );
        }
    }

    pub fn lookup_video_job(&self, job_id: &str) -> Option<(String, String)> {
        let conn = self.lock_conn().ok()?;
        conn.query_row(
            "SELECT backend_id, client_id FROM video_jobs WHERE job_id = ?1",
            params![job_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .ok()
    }

    /// Deletes video job rows created more than `days` ago. Returns the deleted row count.
    pub fn purge_video_jobs_older_than(&self, days: u64) -> usize {
        let cutoff = chrono::Duration::try_days(days.min(36_500) as i64)
            .map(|d| (Utc::now() - d).to_rfc3339())
            .unwrap_or_else(|| Utc::now().to_rfc3339());
        let Ok(conn) = self.lock_conn() else {
            return 0;
        };
        conn.execute("DELETE FROM video_jobs WHERE created_at < ?1", params![cutoff])
            .unwrap_or(0)
    }

    // ---- Backends ----

    fn read_backends_locked(conn: &Connection) -> Result<Vec<Backend>, String> {
        let mut stmt = conn
            .prepare(
                "SELECT id, name, kind, base_url, api_key, enabled, healthy, last_seen_at, last_error, manual_voices_json, created_at
                 FROM backends ORDER BY name ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                let voices_str: String = r.get(9)?;
                let api_key: Option<String> = r.get(4)?;
                let has_api_key = api_key.as_deref().map(|s| !s.is_empty()).unwrap_or(false);
                Ok(Backend {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    kind: r.get(2)?,
                    base_url: r.get(3)?,
                    api_key,
                    has_api_key,
                    enabled: r.get::<_, i64>(5)? != 0,
                    healthy: r.get::<_, i64>(6)? != 0,
                    last_seen_at: r.get(7)?,
                    last_error: r.get(8)?,
                    manual_voices: serde_json::from_str(&voices_str).unwrap_or_default(),
                    created_at: r.get(10)?,
                })
            })
            .map_err(|e| e.to_string())?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn get_backend(&self, id: &str) -> Option<Backend> {
        let snap = self.snapshot();
        snap.backends_by_id
            .get(id)
            .and_then(|&idx| snap.backends.get(idx))
            .cloned()
    }

    /// Upserts a backend by `id` (or by `name` if `id` is omitted/empty) using `UPDATE`
    /// so foreign keys never cascade. Preserves stored `api_key` when `api_key` is None/empty
    /// unless `clear_api_key` is explicitly set to `true`.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_backend(
        &self,
        id: Option<String>,
        name: String,
        kind: String,
        base_url: String,
        api_key: Option<String>,
        clear_api_key: bool,
        enabled: bool,
        manual_voices: Vec<String>,
    ) -> Result<Backend, String> {
        if name.trim().is_empty() {
            return Err("backend name cannot be empty".to_string());
        }
        let clean_url = base_url.trim().trim_end_matches('/').to_string();
        if !clean_url.starts_with("http://") && !clean_url.starts_with("https://") {
            return Err("backend base_url must start with http:// or https://".to_string());
        }
        let voices_json = serde_json::to_string(&manual_voices).map_err(|e| e.to_string())?;
        let key_opt = if clear_api_key {
            None
        } else {
            api_key.filter(|s| !s.trim().is_empty())
        };

        let target_id = {
            let conn = self.lock_conn()?;
            let existing_id: Option<String> =
                if let Some(eid) = id.as_deref().filter(|s| !s.is_empty()) {
                    conn.query_row("SELECT id FROM backends WHERE id = ?1", params![eid], |r| {
                        r.get(0)
                    })
                    .optional()
                    .map_err(|e| e.to_string())?
                } else {
                    conn.query_row(
                        "SELECT id FROM backends WHERE name = ?1",
                        params![name],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|e| e.to_string())?
                };

            if let Some(eid) = existing_id {
                if clear_api_key {
                    conn.execute(
                        "UPDATE backends SET name=?1, kind=?2, base_url=?3, api_key=NULL, enabled=?4, manual_voices_json=?5 WHERE id=?6",
                        params![name, kind, clean_url, enabled as i64, voices_json, eid],
                    )
                    .map_err(|e| e.to_string())?;
                } else {
                    conn.execute(
                        "UPDATE backends SET name=?1, kind=?2, base_url=?3, api_key=COALESCE(?4, api_key), enabled=?5, manual_voices_json=?6 WHERE id=?7",
                        params![name, kind, clean_url, key_opt, enabled as i64, voices_json, eid],
                    )
                    .map_err(|e| e.to_string())?;
                }
                eid
            } else {
                let new_id = id
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let now = Utc::now().to_rfc3339();
                conn.execute(
                    "INSERT INTO backends (id, name, kind, base_url, api_key, enabled, healthy, manual_voices_json, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?8)",
                    params![new_id, name, kind, clean_url, key_opt, enabled as i64, voices_json, now],
                )
                .map_err(|e| e.to_string())?;
                new_id
            }
        };

        self.reload_snapshot()?;
        self.get_backend(&target_id)
            .ok_or_else(|| "backend not found after upsert".to_string())
    }

    pub fn delete_backend(&self, id: &str) -> Result<bool, String> {
        let n = {
            let conn = self.lock_conn()?;
            let n = conn
                .execute("DELETE FROM backends WHERE id = ?1", params![id])
                .map_err(|e| e.to_string())?;
            // Job rows of a deleted backend could only ever answer 503.
            let _ = conn.execute("DELETE FROM video_jobs WHERE backend_id = ?1", params![id]);
            n
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

    pub fn update_backend_health_no_reload(&self, id: &str, healthy: bool, error: Option<&str>) {
        if let Ok(conn) = self.lock_conn() {
            let now = Utc::now().to_rfc3339();
            let _ = conn.execute(
                "UPDATE backends SET healthy = ?1, last_seen_at = CASE WHEN ?1 = 1 THEN ?2 ELSE last_seen_at END, last_error = ?3 WHERE id = ?4",
                params![healthy as i64, now, error, id],
            );
        }
    }

    // ---- Discovered models & voices ----

    fn read_discovered_models_locked(conn: &Connection) -> Result<Vec<DiscoveredModel>, String> {
        let mut stmt = conn
            .prepare(
                "SELECT backend_id, upstream_id, modality, context_length, max_output_tokens, raw_meta_json, updated_at
                 FROM discovered_models ORDER BY upstream_id ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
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
            .map_err(|e| e.to_string())?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn replace_discovered_models_no_reload(&self, backend_id: &str, models: &[DiscoveredModel]) {
        if let Ok(conn) = self.lock_conn() {
            if let Ok(tx) = conn.unchecked_transaction() {
                let _ = tx.execute(
                    "DELETE FROM discovered_models WHERE backend_id = ?1",
                    params![backend_id],
                );
                for m in models {
                    let _ = tx.execute(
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
                let _ = tx.commit();
            }
        }
    }

    pub fn list_discovered_models(&self) -> Vec<DiscoveredModel> {
        self.snapshot().discovered_models.clone()
    }

    fn read_discovered_voices_locked(conn: &Connection) -> Result<Vec<DiscoveredVoice>, String> {
        let mut stmt = conn
            .prepare("SELECT backend_id, upstream_voice, updated_at FROM discovered_voices ORDER BY upstream_voice ASC")
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(DiscoveredVoice {
                    backend_id: r.get(0)?,
                    upstream_voice: r.get(1)?,
                    updated_at: r.get(2)?,
                })
            })
            .map_err(|e| e.to_string())?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn replace_discovered_voices_no_reload(&self, backend_id: &str, voices: &[String]) {
        if let Ok(conn) = self.lock_conn() {
            if let Ok(tx) = conn.unchecked_transaction() {
                let now = Utc::now().to_rfc3339();
                let _ = tx.execute(
                    "DELETE FROM discovered_voices WHERE backend_id = ?1",
                    params![backend_id],
                );
                for v in voices {
                    let _ = tx.execute(
                        "INSERT OR REPLACE INTO discovered_voices (backend_id, upstream_voice, updated_at) VALUES (?1, ?2, ?3)",
                        params![backend_id, v, now],
                    );
                }
                let _ = tx.commit();
            }
        }
    }

    // ---- Model Aliases (UPDATE in place — never cascades) ----

    fn read_model_aliases_locked(conn: &Connection) -> Result<Vec<ModelAlias>, String> {
        let mut stmt = conn
            .prepare(
                "SELECT id, alias_name, backend_id, upstream_model, modality, default_params_json, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, enabled
                 FROM model_aliases ORDER BY alias_name ASC",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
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
                    input_modalities: serde_json::from_str(&im)
                        .unwrap_or_else(|_| default_input_modalities()),
                    output_modalities: serde_json::from_str(&om)
                        .unwrap_or_else(|_| default_output_modalities()),
                    supported_parameters: serde_json::from_str(&sp).unwrap_or_default(),
                    context_override: r.get(9)?,
                    enabled: r.get::<_, i64>(10)? != 0,
                })
            })
            .map_err(|e| e.to_string())?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn list_model_aliases(&self) -> Vec<ModelAlias> {
        self.snapshot().model_aliases.clone()
    }

    pub fn upsert_model_alias(&self, mut a: ModelAlias) -> Result<ModelAlias, String> {
        if a.alias_name.trim().is_empty() || a.backend_id.trim().is_empty() || a.upstream_model.trim().is_empty() {
            return Err("alias_name, backend_id, and upstream_model are required".to_string());
        }
        if a.default_params.is_null() {
            a.default_params = json!({});
        } else if !a.default_params.is_object() {
            return Err("default_params must be a JSON object".to_string());
        }
        {
            let conn = self.lock_conn()?;
            let existing_id: Option<String> = if !a.id.is_empty() {
                conn.query_row(
                    "SELECT id FROM model_aliases WHERE id = ?1",
                    params![a.id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
            } else {
                conn.query_row(
                    "SELECT id FROM model_aliases WHERE alias_name = ?1",
                    params![a.alias_name],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
            };

            let dp = serde_json::to_string(&a.default_params).unwrap_or_else(|_| "{}".into());
            let im = serde_json::to_string(&a.input_modalities)
                .unwrap_or_else(|_| "[\"text\",\"image\"]".into());
            let om = serde_json::to_string(&a.output_modalities)
                .unwrap_or_else(|_| "[\"text\"]".into());
            let sp = serde_json::to_string(&a.supported_parameters).unwrap_or_else(|_| "[]".into());

            if let Some(eid) = existing_id {
                a.id = eid;
                conn.execute(
                    "UPDATE model_aliases SET alias_name=?1, backend_id=?2, upstream_model=?3, modality=?4,
                     default_params_json=?5, input_modalities_json=?6, output_modalities_json=?7,
                     supported_parameters_json=?8, context_override=?9, enabled=?10 WHERE id=?11",
                    params![
                        a.alias_name,
                        a.backend_id,
                        a.upstream_model,
                        a.modality,
                        dp,
                        im,
                        om,
                        sp,
                        a.context_override,
                        a.enabled as i64,
                        a.id
                    ],
                )
                .map_err(|e| e.to_string())?;
            } else {
                if a.id.is_empty() {
                    a.id = Uuid::new_v4().to_string();
                }
                conn.execute(
                    "INSERT INTO model_aliases
                     (id, alias_name, backend_id, upstream_model, modality, default_params_json, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, enabled)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        a.id,
                        a.alias_name,
                        a.backend_id,
                        a.upstream_model,
                        a.modality,
                        dp,
                        im,
                        om,
                        sp,
                        a.context_override,
                        a.enabled as i64
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
        }
        self.reload_snapshot()?;
        Ok(a)
    }

    pub fn delete_model_alias(&self, id: &str) -> Result<bool, String> {
        let n = {
            let conn = self.lock_conn()?;
            conn.execute("DELETE FROM model_aliases WHERE id = ?1", params![id])
                .map_err(|e| e.to_string())?
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

    // ---- Voice Aliases ----

    fn read_voice_aliases_locked(conn: &Connection) -> Result<Vec<VoiceAlias>, String> {
        let mut stmt = conn
            .prepare("SELECT id, alias_name, backend_id, upstream_model, upstream_voice, enabled FROM voice_aliases ORDER BY alias_name ASC")
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(VoiceAlias {
                    id: r.get(0)?,
                    alias_name: r.get(1)?,
                    backend_id: r.get(2)?,
                    upstream_model: r.get(3)?,
                    upstream_voice: r.get(4)?,
                    enabled: r.get::<_, i64>(5)? != 0,
                })
            })
            .map_err(|e| e.to_string())?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn list_voice_aliases(&self) -> Vec<VoiceAlias> {
        self.snapshot().voice_aliases.clone()
    }

    pub fn upsert_voice_alias(&self, mut v: VoiceAlias) -> Result<VoiceAlias, String> {
        if v.alias_name.trim().is_empty() || v.backend_id.trim().is_empty() || v.upstream_voice.trim().is_empty() {
            return Err("alias_name, backend_id, and upstream_voice are required".to_string());
        }
        v.upstream_model = v
            .upstream_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        {
            let conn = self.lock_conn()?;
            let existing_id: Option<String> = if !v.id.is_empty() {
                conn.query_row(
                    "SELECT id FROM voice_aliases WHERE id = ?1",
                    params![v.id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
            } else {
                conn.query_row(
                    "SELECT id FROM voice_aliases WHERE alias_name = ?1",
                    params![v.alias_name],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
            };

            if let Some(eid) = existing_id {
                v.id = eid;
                conn.execute(
                    "UPDATE voice_aliases SET alias_name=?1, backend_id=?2, upstream_model=?3, upstream_voice=?4, enabled=?5 WHERE id=?6",
                    params![
                        v.alias_name,
                        v.backend_id,
                        v.upstream_model,
                        v.upstream_voice,
                        v.enabled as i64,
                        v.id
                    ],
                )
                .map_err(|e| e.to_string())?;
            } else {
                if v.id.is_empty() {
                    v.id = Uuid::new_v4().to_string();
                }
                conn.execute(
                    "INSERT INTO voice_aliases (id, alias_name, backend_id, upstream_model, upstream_voice, enabled)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        v.id,
                        v.alias_name,
                        v.backend_id,
                        v.upstream_model,
                        v.upstream_voice,
                        v.enabled as i64
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
        }
        self.reload_snapshot()?;
        Ok(v)
    }

    pub fn delete_voice_alias(&self, id: &str) -> Result<bool, String> {
        let n = {
            let conn = self.lock_conn()?;
            conn.execute("DELETE FROM voice_aliases WHERE id = ?1", params![id])
                .map_err(|e| e.to_string())?
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

    // ---- Client Profiles & Model Exposures (UPDATE in place — NEVER cascades!) ----

    fn read_clients_locked(conn: &Connection) -> Result<Vec<ClientProfile>, String> {
        let mut stmt = conn
            .prepare("SELECT id, name, description, allow_all_models, capture_bodies, default_params_json, enabled, created_at FROM client_profiles ORDER BY name ASC")
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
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
            .map_err(|e| e.to_string())?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn upsert_client(&self, mut c: ClientProfile) -> Result<ClientProfile, String> {
        if c.name.trim().is_empty() {
            return Err("client name cannot be empty".to_string());
        }
        if c.default_params.is_null() {
            c.default_params = json!({});
        } else if !c.default_params.is_object() {
            return Err("default_params must be a JSON object".to_string());
        }
        {
            let conn = self.lock_conn()?;
            let existing: Option<(String, String, Option<String>)> = if !c.id.is_empty() {
                conn.query_row(
                    "SELECT id, created_at, description FROM client_profiles WHERE id = ?1",
                    params![c.id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(|e| e.to_string())?
            } else {
                conn.query_row(
                    "SELECT id, created_at, description FROM client_profiles WHERE name = ?1",
                    params![c.name],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(|e| e.to_string())?
            };

            let dp = serde_json::to_string(&c.default_params).unwrap_or_else(|_| "{}".into());

            if let Some((eid, created_at, prev_desc)) = existing {
                c.id = eid;
                c.created_at = created_at;
                c.description = match c.description {
                    None => prev_desc,
                    Some(ref s) if s.trim().is_empty() => None,
                    other => other,
                };
                conn.execute(
                    "UPDATE client_profiles SET name=?1, description=?2, allow_all_models=?3, capture_bodies=?4, default_params_json=?5, enabled=?6 WHERE id=?7",
                    params![
                        c.name,
                        c.description,
                        c.allow_all_models as i64,
                        c.capture_bodies as i64,
                        dp,
                        c.enabled as i64,
                        c.id
                    ],
                )
                .map_err(|e| e.to_string())?;
            } else {
                if c.id.is_empty() {
                    c.id = Uuid::new_v4().to_string();
                }
                if c.created_at.is_empty() {
                    c.created_at = Utc::now().to_rfc3339();
                }
                conn.execute(
                    "INSERT INTO client_profiles (id, name, description, allow_all_models, capture_bodies, default_params_json, enabled, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    params![
                        c.id,
                        c.name,
                        c.description,
                        c.allow_all_models as i64,
                        c.capture_bodies as i64,
                        dp,
                        c.enabled as i64,
                        c.created_at
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
        }
        self.reload_snapshot()?;
        Ok(c)
    }

    pub fn delete_client(&self, id: &str) -> Result<bool, String> {
        let n = {
            let conn = self.lock_conn()?;
            let n = conn
                .execute("DELETE FROM client_profiles WHERE id = ?1", params![id])
                .map_err(|e| e.to_string())?;
            let _ = conn.execute("DELETE FROM video_jobs WHERE client_id = ?1", params![id]);
            n
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

    fn read_exposures_locked(
        conn: &Connection,
        client_id: Option<&str>,
    ) -> Result<Vec<ClientModelExposure>, String> {
        let sql = if client_id.is_some() {
            "SELECT id, client_id, model_name, backend_id, upstream_model, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, param_overrides_json, enabled
             FROM client_model_exposures WHERE client_id = ?1 ORDER BY model_name ASC"
        } else {
            "SELECT id, client_id, model_name, backend_id, upstream_model, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, param_overrides_json, enabled
             FROM client_model_exposures ORDER BY client_id, model_name ASC"
        };
        let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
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
                input_modalities: serde_json::from_str(&im)
                    .unwrap_or_else(|_| default_input_modalities()),
                output_modalities: serde_json::from_str(&om)
                    .unwrap_or_else(|_| default_output_modalities()),
                supported_parameters: serde_json::from_str(&sp).unwrap_or_default(),
                context_override: r.get(8)?,
                param_overrides: serde_json::from_str(&po).unwrap_or_else(|_| json!({})),
                enabled: r.get::<_, i64>(10)? != 0,
            })
        };
        if let Some(cid) = client_id {
            let rows = stmt
                .query_map(params![cid], map_row)
                .map_err(|e| e.to_string())?;
            Ok(rows.filter_map(Result::ok).collect())
        } else {
            let rows = stmt.query_map([], map_row).map_err(|e| e.to_string())?;
            Ok(rows.filter_map(Result::ok).collect())
        }
    }

    pub fn list_client_exposures(&self, client_id: Option<&str>) -> Vec<ClientModelExposure> {
        let snap = self.snapshot();
        match client_id {
            Some(cid) => snap
                .exposures
                .iter()
                .filter(|e| e.client_id == cid)
                .cloned()
                .collect(),
            None => snap.exposures.clone(),
        }
    }

    pub fn upsert_client_exposure(
        &self,
        mut ex: ClientModelExposure,
    ) -> Result<ClientModelExposure, String> {
        if ex.client_id.trim().is_empty() || ex.model_name.trim().is_empty() {
            return Err("client_id and model_name are required".to_string());
        }
        ex.backend_id = ex
            .backend_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        ex.upstream_model = ex
            .upstream_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if ex.backend_id.is_some() != ex.upstream_model.is_some() {
            return Err("backend_id and upstream_model must both be set or both be omitted".to_string());
        }
        if ex.param_overrides.is_null() {
            ex.param_overrides = json!({});
        } else if !ex.param_overrides.is_object() {
            return Err("param_overrides must be a JSON object".to_string());
        }
        {
            let conn = self.lock_conn()?;
            let existing_id: Option<String> = if !ex.id.is_empty() {
                conn.query_row(
                    "SELECT id FROM client_model_exposures WHERE id = ?1",
                    params![ex.id],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
            } else {
                conn.query_row(
                    "SELECT id FROM client_model_exposures WHERE client_id = ?1 AND model_name = ?2",
                    params![ex.client_id, ex.model_name],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| e.to_string())?
            };

            let im = serde_json::to_string(&ex.input_modalities)
                .unwrap_or_else(|_| "[\"text\",\"image\"]".into());
            let om = serde_json::to_string(&ex.output_modalities)
                .unwrap_or_else(|_| "[\"text\"]".into());
            let sp =
                serde_json::to_string(&ex.supported_parameters).unwrap_or_else(|_| "[]".into());
            let po = serde_json::to_string(&ex.param_overrides).unwrap_or_else(|_| "{}".into());

            if let Some(eid) = existing_id {
                ex.id = eid;
                conn.execute(
                    "UPDATE client_model_exposures SET client_id=?1, model_name=?2, backend_id=?3, upstream_model=?4,
                     input_modalities_json=?5, output_modalities_json=?6, supported_parameters_json=?7,
                     context_override=?8, param_overrides_json=?9, enabled=?10 WHERE id=?11",
                    params![
                        ex.client_id,
                        ex.model_name,
                        ex.backend_id,
                        ex.upstream_model,
                        im,
                        om,
                        sp,
                        ex.context_override,
                        po,
                        ex.enabled as i64,
                        ex.id
                    ],
                )
                .map_err(|e| e.to_string())?;
            } else {
                if ex.id.is_empty() {
                    ex.id = Uuid::new_v4().to_string();
                }
                conn.execute(
                    "INSERT INTO client_model_exposures
                     (id, client_id, model_name, backend_id, upstream_model, input_modalities_json, output_modalities_json, supported_parameters_json, context_override, param_overrides_json, enabled)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                    params![
                        ex.id,
                        ex.client_id,
                        ex.model_name,
                        ex.backend_id,
                        ex.upstream_model,
                        im,
                        om,
                        sp,
                        ex.context_override,
                        po,
                        ex.enabled as i64
                    ],
                )
                .map_err(|e| e.to_string())?;
            }
        }
        self.reload_snapshot()?;
        Ok(ex)
    }

    pub fn delete_client_exposure(&self, id: &str) -> Result<bool, String> {
        let n = {
            let conn = self.lock_conn()?;
            conn.execute(
                "DELETE FROM client_model_exposures WHERE id = ?1",
                params![id],
            )
            .map_err(|e| e.to_string())?
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

    // ---- API Keys (lock-free auth from snapshot + debounced last_used_at flush) ----

    fn read_api_keys_locked(conn: &Connection) -> Result<Vec<ApiKeyRecord>, String> {
        let mut stmt = conn
            .prepare("SELECT id, name, role, client_id, key_hash, key_prefix, enabled, created_at, last_used_at FROM api_keys ORDER BY created_at DESC")
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(ApiKeyRecord {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    role: r.get(2)?,
                    client_id: r.get(3)?,
                    key_hash: r.get(4)?,
                    key_prefix: r.get(5)?,
                    enabled: r.get::<_, i64>(6)? != 0,
                    created_at: r.get(7)?,
                    last_used_at: r.get(8)?,
                })
            })
            .map_err(|e| e.to_string())?;
        Ok(rows.filter_map(Result::ok).collect())
    }

    pub fn list_api_keys(&self) -> Vec<ApiKeyRecord> {
        let Ok(conn) = self.lock_conn() else {
            return vec![];
        };
        Self::read_api_keys_locked(&conn).unwrap_or_default()
    }

    pub fn create_api_key(
        &self,
        name: String,
        role: String,
        client_id: Option<String>,
    ) -> Result<(ApiKeyRecord, String), String> {
        let prefix_tag = if role == "admin" {
            "uem_admin"
        } else {
            "uem_client"
        };
        let (raw, key_hash, key_prefix) = generate_api_key(prefix_tag);
        let id = Uuid::new_v4().to_string();
        let now = Utc::now().to_rfc3339();
        {
            let conn = self.lock_conn()?;
            conn.execute(
                "INSERT INTO api_keys (id, name, role, client_id, key_hash, key_prefix, enabled, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1, ?7)",
                params![id, name, role, client_id, key_hash, key_prefix, now],
            )
            .map_err(|e| e.to_string())?;
        }
        self.reload_snapshot()?;
        Ok((
            ApiKeyRecord {
                id,
                name,
                role,
                client_id,
                key_hash,
                key_prefix,
                enabled: true,
                created_at: now,
                last_used_at: None,
            },
            raw,
        ))
    }

    pub fn revoke_api_key(&self, id: &str) -> Result<bool, String> {
        let n = {
            let conn = self.lock_conn()?;
            conn.execute("DELETE FROM api_keys WHERE id = ?1", params![id])
                .map_err(|e| e.to_string())?
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

    /// Zero-SQLite hot-path authentication against the in-memory `ArcSwap` snapshot.
    pub fn authenticate_key(&self, raw_key: &str) -> Option<ApiKeyRecord> {
        let key_hash = sha256_hex(raw_key);
        let snap = self.snapshot();
        let rec = snap.api_keys_by_hash.get(&key_hash)?.clone();
        if let Ok(mut touches) = self.pending_key_touches.lock() {
            touches.insert(rec.id.clone(), Utc::now().to_rfc3339());
        }
        Some(rec)
    }

    /// Flushes debounced `last_used_at` timestamps in one transaction (background timer & shutdown).
    pub fn flush_key_last_used(&self) {
        let batch: HashMap<String, String> = {
            let Ok(mut touches) = self.pending_key_touches.lock() else {
                return;
            };
            std::mem::take(&mut *touches)
        };
        if batch.is_empty() {
            return;
        }
        if let Ok(conn) = self.lock_conn() {
            if let Ok(tx) = conn.unchecked_transaction() {
                for (id, ts) in batch {
                    let _ = tx.execute(
                        "UPDATE api_keys SET last_used_at = ?1 WHERE id = ?2",
                        params![ts, id],
                    );
                }
                let _ = tx.commit();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn updating_client_preserves_keys_and_exposures() {
        let base = std::env::temp_dir().join(format!("uem-db-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let db = ConfigDb::open(&base.join("config.db")).unwrap();
        db.ensure_bootstrap("admin", Some("testpass123"), 720, 30, 30)
            .unwrap();

        let client = db
            .upsert_client(ClientProfile {
                id: String::new(),
                name: "owu".into(),
                description: Some("v1".into()),
                allow_all_models: false,
                capture_bodies: false,
                default_params: json!({}),
                enabled: true,
                created_at: String::new(),
            })
            .unwrap();

        let (_krec, raw_key) = db
            .create_api_key("owu-key".into(), "client".into(), Some(client.id.clone()))
            .unwrap();

        db.upsert_client_exposure(ClientModelExposure {
            id: String::new(),
            client_id: client.id.clone(),
            model_name: "flash-next".into(),
            backend_id: None,
            upstream_model: None,
            input_modalities: vec!["text".into(), "image".into()],
            output_modalities: vec!["text".into()],
            supported_parameters: vec!["temperature".into()],
            context_override: Some(262144),
            param_overrides: json!({}),
            enabled: true,
        })
        .unwrap();

        let updated = db
            .upsert_client(ClientProfile {
                id: String::new(),
                name: "owu".into(),
                description: None,
                allow_all_models: false,
                capture_bodies: true,
                default_params: json!({"temperature": 0.5}),
                enabled: true,
                created_at: String::new(),
            })
            .unwrap();

        assert_eq!(updated.id, client.id, "UUID must be preserved on update");
        assert_eq!(
            updated.description.as_deref(),
            Some("v1"),
            "None description preserves existing description"
        );
        assert!(
            db.authenticate_key(&raw_key).is_some(),
            "API key must survive client update"
        );
        assert_eq!(
            db.list_client_exposures(Some(&client.id)).len(),
            1,
            "exposures must survive client update"
        );

        // Video jobs survive in persistent config.db
        db.record_video_job("vid-123", "backend-1", &client.id);
        assert_eq!(
            db.lookup_video_job("vid-123"),
            Some(("backend-1".into(), client.id.clone()))
        );

        // Backend api_key clear works explicitly
        let b = db
            .upsert_backend(
                None,
                "b1".into(),
                "basalt".into(),
                "http://127.0.0.1:8080".into(),
                Some("secret".into()),
                false,
                true,
                vec![],
            )
            .unwrap();
        assert!(b.has_api_key);
        let b2 = db
            .upsert_backend(
                Some(b.id.clone()),
                "b1".into(),
                "basalt".into(),
                "http://127.0.0.1:8080".into(),
                None,
                true,
                true,
                vec![],
            )
            .unwrap();
        assert!(!b2.has_api_key);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn minimal_json_deserializes_with_defaults() {
        let c: ClientProfile = serde_json::from_str(r#"{"name":"dsh"}"#).unwrap();
        assert!(c.enabled && c.allow_all_models && c.id.is_empty());
        let a: ModelAlias = serde_json::from_str(
            r#"{"alias_name":"fast","backend_id":"b1","upstream_model":"m1"}"#,
        )
        .unwrap();
        assert!(a.enabled && a.modality == "text");
    }

    #[test]
    fn video_job_rows_follow_backend_and_age() {
        let base = std::env::temp_dir().join(format!("uem-db-jobs-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&base).unwrap();
        let db = ConfigDb::open(&base.join("config.db")).unwrap();
        db.ensure_bootstrap("admin", Some("testpass123"), 720, 30, 30)
            .unwrap();

        let backend = db
            .upsert_backend(
                None,
                "vidb".into(),
                "video".into(),
                "http://127.0.0.1:8080".into(),
                None,
                false,
                true,
                vec![],
            )
            .unwrap();
        let client = db
            .upsert_client(ClientProfile {
                id: String::new(),
                name: "vc".into(),
                description: None,
                allow_all_models: false,
                capture_bodies: false,
                default_params: json!({}),
                enabled: true,
                created_at: String::new(),
            })
            .unwrap();

        db.record_video_job("vid-a", &backend.id, &client.id);
        db.record_video_job("vid-b", &backend.id, &client.id);

        // Deleting the backend removes its job rows.
        db.delete_backend(&backend.id).unwrap();
        assert!(db.lookup_video_job("vid-a").is_none());
        assert!(db.lookup_video_job("vid-b").is_none());

        // The age purge deletes only rows older than the cutoff.
        db.record_video_job("vid-old", "gone", &client.id);
        db.record_video_job("vid-new", "gone", &client.id);
        {
            let conn = db.lock_conn().unwrap();
            conn.execute(
                "UPDATE video_jobs SET created_at = ?1 WHERE job_id = 'vid-old'",
                params!["2000-01-01T00:00:00+00:00"],
            )
            .unwrap();
        }
        assert_eq!(db.purge_video_jobs_older_than(30), 1);
        assert!(db.lookup_video_job("vid-old").is_none());
        assert!(db.lookup_video_job("vid-new").is_some());

        // Deleting the client removes its remaining job rows.
        db.delete_client(&client.id).unwrap();
        assert!(db.lookup_video_job("vid-new").is_none());

        let _ = std::fs::remove_dir_all(&base);
    }
}
