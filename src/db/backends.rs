//! Backend rows and their discovered models/voices. Updates use `UPDATE` in place so foreign
//! keys never cascade unexpectedly.

use super::models::{Backend, DiscoveredModel, DiscoveredVoice};
use super::ConfigDb;
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use uuid::Uuid;

impl ConfigDb {
    pub(super) fn read_backends_locked(conn: &Connection) -> Result<Vec<Backend>, String> {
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

    pub(super) fn read_discovered_models_locked(
        conn: &Connection,
    ) -> Result<Vec<DiscoveredModel>, String> {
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

    pub(super) fn read_discovered_voices_locked(
        conn: &Connection,
    ) -> Result<Vec<DiscoveredVoice>, String> {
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
}
