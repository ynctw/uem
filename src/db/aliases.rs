//! Model alias and voice alias repository methods. All updaters write `UPDATE` in place —
//! never delete-and-reinsert — so foreign keys never cascade.

use super::error::DbError;
use super::models::{ModelAlias, VoiceAlias};
use super::ConfigDb;
use crate::defaults::{default_input_modalities, default_output_modalities};
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::json;
use uuid::Uuid;

const MODEL_ALIAS_COLS: &str =
    "id, alias_name, backend_id, upstream_model, modality, default_params_json,      input_modalities_json, output_modalities_json, supported_parameters_json,      context_override, enabled";

const VOICE_ALIAS_COLS: &str =
    "id, alias_name, backend_id, upstream_voice, upstream_model, enabled";

fn row_to_model_alias(r: &Row<'_>) -> rusqlite::Result<ModelAlias> {
    let dp: String = r.get(5)?;
    let im: String = r.get(6)?;
    let om: String = r.get(7)?;
    let sp: String = r.get(8)?;
    let modality: String = r.get(4)?;
    Ok(ModelAlias {
        id: r.get(0)?,
        alias_name: r.get(1)?,
        backend_id: r.get(2)?,
        upstream_model: r.get(3)?,
        default_params: serde_json::from_str(&dp).unwrap_or_else(|_| json!({})),
        input_modalities: serde_json::from_str(&im)
            .unwrap_or_else(|_| default_input_modalities()),
        output_modalities: serde_json::from_str(&om)
            .unwrap_or_else(|_| default_output_modalities()),
        supported_parameters: serde_json::from_str(&sp).unwrap_or_default(),
        modality,
        context_override: r.get(9)?,
        enabled: r.get::<_, i64>(10)? != 0,
    })
}

fn row_to_voice_alias(r: &Row<'_>) -> rusqlite::Result<VoiceAlias> {
    Ok(VoiceAlias {
        id: r.get(0)?,
        alias_name: r.get(1)?,
        backend_id: r.get(2)?,
        upstream_voice: r.get(3)?,
        upstream_model: r.get(4)?,
        enabled: r.get::<_, i64>(5)? != 0,
    })
}

impl ConfigDb {
    // ---- Model Aliases ----

    pub(super) fn read_model_aliases_locked(conn: &Connection) -> Result<Vec<ModelAlias>, DbError> {
        let mut stmt = conn.prepare(&format!(
            "SELECT {MODEL_ALIAS_COLS} FROM model_aliases ORDER BY alias_name ASC"
        ))?;
        let rows = stmt.query_map([], row_to_model_alias)?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn list_model_aliases(&self) -> Vec<ModelAlias> {
        self.snapshot().model_aliases.clone()
    }

    pub fn upsert_model_alias(&self, mut a: ModelAlias) -> Result<ModelAlias, DbError> {
        if a.alias_name.trim().is_empty() || a.backend_id.trim().is_empty() || a.upstream_model.trim().is_empty() {
            return Err(DbError::invalid("alias_name, backend_id, and upstream_model are required"));
        }
        if a.default_params.is_null() {
            a.default_params = json!({});
        } else if !a.default_params.is_object() {
            return Err(DbError::invalid("default_params must be a JSON object"));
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
                ?
            } else {
                conn.query_row(
                    "SELECT id FROM model_aliases WHERE alias_name = ?1",
                    params![a.alias_name],
                    |r| r.get(0),
                )
                .optional()
                ?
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
                ?;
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
                ?;
            }
        }
        self.reload_snapshot()?;
        Ok(a)
    }

    pub fn delete_model_alias(&self, id: &str) -> Result<bool, DbError> {
        let n = {
            let conn = self.lock_conn()?;
            conn.execute("DELETE FROM model_aliases WHERE id = ?1", params![id])
                ?
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

    // ---- Voice Aliases ----

    pub(super) fn read_voice_aliases_locked(conn: &Connection) -> Result<Vec<VoiceAlias>, DbError> {
        let mut stmt = conn.prepare(&format!(
            "SELECT {VOICE_ALIAS_COLS} FROM voice_aliases ORDER BY alias_name ASC"
        ))?;
        let rows = stmt.query_map([], row_to_voice_alias)?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn list_voice_aliases(&self) -> Vec<VoiceAlias> {
        self.snapshot().voice_aliases.clone()
    }

    pub fn upsert_voice_alias(&self, mut v: VoiceAlias) -> Result<VoiceAlias, DbError> {
        if v.alias_name.trim().is_empty() || v.backend_id.trim().is_empty() || v.upstream_voice.trim().is_empty() {
            return Err(DbError::invalid("alias_name, backend_id, and upstream_voice are required"));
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
                ?
            } else {
                conn.query_row(
                    "SELECT id FROM voice_aliases WHERE alias_name = ?1",
                    params![v.alias_name],
                    |r| r.get(0),
                )
                .optional()
                ?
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
                ?;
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
                ?;
            }
        }
        self.reload_snapshot()?;
        Ok(v)
    }

    pub fn delete_voice_alias(&self, id: &str) -> Result<bool, DbError> {
        let n = {
            let conn = self.lock_conn()?;
            conn.execute("DELETE FROM voice_aliases WHERE id = ?1", params![id])
                ?
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }

}
