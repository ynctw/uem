//! Admin logins and API keys. Authentication reads the snapshot only; `last_used_at` updates
//! are debounced and flushed in one transaction.

use super::models::ApiKeyRecord;
use super::ConfigDb;
use crate::auth::{generate_api_key, generate_secret_hex, hash_password, sha256_hex};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;
use uuid::Uuid;

impl ConfigDb {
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

    pub(super) fn read_api_keys_locked(conn: &Connection) -> Result<Vec<ApiKeyRecord>, String> {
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
