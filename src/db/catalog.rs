//! Model aliases, voice aliases, client profiles, and model exposures. All updaters write
//! `UPDATE` in place — never delete-and-reinsert — so foreign keys never cascade.

use super::models::{ClientModelExposure, ClientProfile, ModelAlias, VoiceAlias};
use super::ConfigDb;
use crate::defaults::{default_input_modalities, default_output_modalities};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use uuid::Uuid;

impl ConfigDb {
    // ---- Model Aliases ----

    pub(super) fn read_model_aliases_locked(conn: &Connection) -> Result<Vec<ModelAlias>, String> {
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

    pub(super) fn read_voice_aliases_locked(conn: &Connection) -> Result<Vec<VoiceAlias>, String> {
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

    // ---- Client Profiles & Model Exposures ----

    pub(super) fn read_clients_locked(conn: &Connection) -> Result<Vec<ClientProfile>, String> {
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

    pub(super) fn read_exposures_locked(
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
}
