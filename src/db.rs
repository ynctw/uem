//! Config database. The root keeps connection plumbing, the lock-free snapshot, and bootstrap;
//! `db/models.rs` holds the row types, `db/schema.rs` the SQL, and `db/{backends,catalog,auth,
//! kv,video_jobs}.rs` hold the repository methods.

mod auth;
mod backends;
mod catalog;
mod kv;
mod models;
mod schema;
mod video_jobs;

pub use models::{
    Backend, ClientModelExposure, ClientProfile, ConfigSnapshot, DiscoveredModel, DynamicSettings,
    ModelAlias, OwuConfig, VoiceAlias,
};

use crate::auth::{generate_api_key, generate_secret_hex, hash_password};
use arc_swap::ArcSwap;
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

#[derive(Clone)]
pub struct ConfigDb {
    conn: Arc<Mutex<Connection>>,
    snapshot: Arc<ArcSwap<ConfigSnapshot>>,
    pending_key_touches: Arc<Mutex<HashMap<String, String>>>,
}

impl ConfigDb {
    pub fn open(path: &Path) -> Result<Self, String> {
        let conn = Connection::open(path).map_err(|e| format!("open config db: {e}"))?;
        schema::init(&conn)?;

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
                conn.execute(
                    "INSERT INTO kv_settings (key, value) VALUES ('owu_config', ?1)",
                    params![Self::serialize_owu_storage(&Self::default_owu_config())?],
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
        db.record_video_job("vid-123", "backend-1", &client.id).unwrap();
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

        db.record_video_job("vid-a", &backend.id, &client.id).unwrap();
        db.record_video_job("vid-b", &backend.id, &client.id).unwrap();
        // A different client cannot overwrite an existing job_id.
        assert!(db.record_video_job("vid-a", &backend.id, "other-client").is_err());

        // Deleting the backend removes its job rows.
        db.delete_backend(&backend.id).unwrap();
        assert!(db.lookup_video_job("vid-a").is_none());
        assert!(db.lookup_video_job("vid-b").is_none());

        // The age purge deletes only rows older than the cutoff.
        db.record_video_job("vid-old", "gone", &client.id).unwrap();
        db.record_video_job("vid-new", "gone", &client.id).unwrap();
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

    #[test]
    fn set_owu_config_rejects_unknown_client_id() {
        let dir = std::env::temp_dir().join(format!("uem-owu-cid-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let db = ConfigDb::open(&dir.join("config.db")).unwrap();
        let mut cfg = db.get_owu_config();
        cfg.enabled = true;
        cfg.base_url = "http://open-webui:8080".to_string();
        cfg.client_id = Some("nonexistent-client-id".to_string());
        assert!(db.set_owu_config(&cfg).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
