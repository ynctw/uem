//! Client profile and per-client model exposure repository methods. All updaters write
//! `UPDATE` in place — never delete-and-reinsert — so foreign keys never cascade.

use super::error::DbError;
use super::models::{ClientModelExposure, ClientProfile};
use super::ConfigDb;
use crate::defaults::{default_input_modalities, default_output_modalities};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension, Row};
use serde_json::json;
use uuid::Uuid;

const CLIENT_COLS: &str =
    "id, name, description, allow_all_models, capture_bodies, default_params_json,      enabled, created_at";

const EXPOSURE_COLS: &str =
    "id, client_id, model_name, backend_id, upstream_model, input_modalities_json,      output_modalities_json, supported_parameters_json, context_override,      param_overrides_json, enabled";

fn row_to_client(r: &Row<'_>) -> rusqlite::Result<ClientProfile> {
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
}

fn row_to_exposure(r: &Row<'_>) -> rusqlite::Result<ClientModelExposure> {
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
}

impl ConfigDb {
    // ---- Client Profiles & Model Exposures ----

    pub(super) fn read_clients_locked(conn: &Connection) -> Result<Vec<ClientProfile>, DbError> {
        let mut stmt = conn.prepare(&format!(
            "SELECT {CLIENT_COLS} FROM client_profiles ORDER BY name ASC"
        ))?;
        let rows = stmt.query_map([], row_to_client)?;
        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn upsert_client(&self, mut c: ClientProfile) -> Result<ClientProfile, DbError> {
        if c.name.trim().is_empty() {
            return Err(DbError::invalid("client name cannot be empty"));
        }
        if c.default_params.is_null() {
            c.default_params = json!({});
        } else if !c.default_params.is_object() {
            return Err(DbError::invalid("default_params must be a JSON object"));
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
                ?
            } else {
                conn.query_row(
                    "SELECT id, created_at, description FROM client_profiles WHERE name = ?1",
                    params![c.name],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                ?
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
                ?;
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
                ?;
            }
        }
        self.reload_snapshot()?;
        Ok(c)
    }

    pub fn delete_client(&self, id: &str) -> Result<bool, DbError> {
        let n = {
            let conn = self.lock_conn()?;
            let n = conn
                .execute("DELETE FROM client_profiles WHERE id = ?1", params![id])
                ?;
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
    ) -> Result<Vec<ClientModelExposure>, DbError> {
        let out = if let Some(cid) = client_id {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EXPOSURE_COLS} FROM client_model_exposures WHERE client_id = ?1 ORDER BY model_name ASC"
            ))?;
            let rows = stmt.query_map(params![cid], row_to_exposure)?;
            rows.filter_map(|r| r.ok()).collect()
        } else {
            let mut stmt = conn.prepare(&format!(
                "SELECT {EXPOSURE_COLS} FROM client_model_exposures ORDER BY client_id ASC, model_name ASC"
            ))?;
            let rows = stmt.query_map([], row_to_exposure)?;
            rows.filter_map(|r| r.ok()).collect()
        };
        Ok(out)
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
    ) -> Result<ClientModelExposure, DbError> {
        if ex.client_id.trim().is_empty() || ex.model_name.trim().is_empty() {
            return Err(DbError::invalid("client_id and model_name are required"));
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
            return Err(DbError::invalid("backend_id and upstream_model must both be set or both be omitted"));
        }
        if ex.param_overrides.is_null() {
            ex.param_overrides = json!({});
        } else if !ex.param_overrides.is_object() {
            return Err(DbError::invalid("param_overrides must be a JSON object"));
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
                ?
            } else {
                conn.query_row(
                    "SELECT id FROM client_model_exposures WHERE client_id = ?1 AND model_name = ?2",
                    params![ex.client_id, ex.model_name],
                    |r| r.get(0),
                )
                .optional()
                ?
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
                ?;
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
                ?;
            }
        }
        self.reload_snapshot()?;
        Ok(ex)
    }

    pub fn delete_client_exposure(&self, id: &str) -> Result<bool, DbError> {
        let n = {
            let conn = self.lock_conn()?;
            conn.execute(
                "DELETE FROM client_model_exposures WHERE id = ?1",
                params![id],
            )
            ?
        };
        if n > 0 {
            self.reload_snapshot()?;
        }
        Ok(n > 0)
    }
}
