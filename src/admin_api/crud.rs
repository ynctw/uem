use super::{db_err_response, err, on_db, AdminActor};
use crate::db::{ClientModelExposure, ClientProfile, ModelAlias, VoiceAlias};
use crate::discovery::prune_metrics_from_snapshot;
use crate::owu::sync_open_webui;
use crate::proxy::AppState;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;

// ---- Backends ----

pub async fn handle_list_backends(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    let snap = state.db.snapshot();
    Json(json!({
        "backends": snap.backends,
        "discovered_models": snap.discovered_models,
        "discovered_voices": snap.discovered_voices,
    }))
    .into_response()
}

#[derive(Deserialize)]
pub struct BackendUpsertReq {
    pub id: Option<String>,
    pub name: String,
    pub kind: String,
    pub base_url: String,
    pub api_key: Option<String>,
    #[serde(default)]
    pub clear_api_key: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub manual_voices: Vec<String>,
}

fn default_true() -> bool {
    true
}

pub async fn handle_upsert_backend(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(req): Json<BackendUpsertReq>,
) -> Response {
    let res = on_db(&state.db, move |db| {
        db.upsert_backend(
            req.id,
            req.name,
            req.kind,
            req.base_url,
            req.api_key,
            req.clear_api_key,
            req.enabled,
            req.manual_voices,
        )
    })
    .await;

    match res {
        Ok(b) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("upserted backend {}", b.name));
            let st = state.clone();
            let b_clone = b.clone();
            tokio::spawn(async move {
                let changed =
                    crate::discovery::poll_backend(&st.http, &st.db, &st.telemetry, &b_clone).await;
                if changed && st.db.get_owu_config().enabled {
                    let _ = sync_open_webui(&st.http, &st.db, &st.telemetry, "auto").await;
                }
            });
            Json(b).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_delete_backend(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Path(id): Path<String>,
) -> Response {
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_backend(&target)).await {
        Ok(true) => {
            prune_metrics_from_snapshot(&state.db, &state.telemetry);
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted backend {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "backend not found"),
        Err(e) => db_err_response(e),
    }
}


// ---- Model Aliases ----

pub async fn handle_list_aliases(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    match on_db(&state.db, |db| Ok(db.list_model_aliases())).await {
        Ok(aliases) => Json(json!({ "aliases": aliases })).into_response(),
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_upsert_alias(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(alias): Json<ModelAlias>,
) -> Response {
    let res = on_db(&state.db, move |db| db.upsert_model_alias(alias)).await;
    match res {
        Ok(a) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("upserted alias {}", a.alias_name));
            Json(a).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_delete_alias(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Path(id): Path<String>,
) -> Response {
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_model_alias(&target)).await {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted alias {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "alias not found"),
        Err(e) => db_err_response(e),
    }
}

// ---- Voice Aliases ----

pub async fn handle_list_voice_aliases(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    match on_db(&state.db, |db| Ok(db.list_voice_aliases())).await {
        Ok(voice_aliases) => Json(json!({ "voice_aliases": voice_aliases })).into_response(),
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_upsert_voice_alias(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(va): Json<VoiceAlias>,
) -> Response {
    let res = on_db(&state.db, move |db| db.upsert_voice_alias(va)).await;
    match res {
        Ok(v) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("upserted voice alias {}", v.alias_name),
            );
            Json(v).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_delete_voice_alias(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Path(id): Path<String>,
) -> Response {
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_voice_alias(&target)).await {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted voice alias {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "voice alias not found"),
        Err(e) => db_err_response(e),
    }
}

// ---- Clients & Exposures ----

pub async fn handle_list_clients(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    let snap = state.db.snapshot();
    Json(json!({
        "clients": snap.clients,
        "exposures": snap.exposures,
    }))
    .into_response()
}

pub async fn handle_upsert_client(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(cp): Json<ClientProfile>,
) -> Response {
    let res = on_db(&state.db, move |db| db.upsert_client(cp)).await;
    match res {
        Ok(c) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("upserted client {}", c.name));
            Json(c).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_delete_client(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Path(id): Path<String>,
) -> Response {
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_client(&target)).await {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted client {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "client not found"),
        Err(e) => db_err_response(e),
    }
}

#[derive(Deserialize)]
pub struct ExposuresQuery {
    pub client_id: Option<String>,
}

pub async fn handle_list_exposures(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
    Query(q): Query<ExposuresQuery>,
) -> Response {
    match on_db(&state.db, move |db| {
        Ok(db.list_client_exposures(q.client_id.as_deref()))
    })
    .await
    {
        Ok(exposures) => Json(json!({ "exposures": exposures })).into_response(),
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_upsert_exposure(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(ex): Json<ClientModelExposure>,
) -> Response {
    let res = on_db(&state.db, move |db| db.upsert_client_exposure(ex)).await;
    match res {
        Ok(e) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("upserted exposure {} for client {}", e.model_name, e.client_id),
            );
            Json(e).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_delete_exposure(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Path(id): Path<String>,
) -> Response {
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_client_exposure(&target)).await {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted exposure {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "exposure not found"),
        Err(e) => db_err_response(e),
    }
}

// ---- API Keys ----

pub async fn handle_list_keys(State(state): State<Arc<AppState>>, _actor: AdminActor) -> Response {
    match on_db(&state.db, |db| Ok(db.list_api_keys())).await {
        Ok(keys) => Json(json!({ "keys": keys })).into_response(),
        Err(e) => db_err_response(e),
    }
}

#[derive(Deserialize)]
pub struct CreateKeyReq {
    pub name: String,
    pub role: String,
    pub client_id: Option<String>,
}

pub async fn handle_create_key(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(req): Json<CreateKeyReq>,
) -> Response {
    if req.role != "admin" && req.role != "client" {
        return err(StatusCode::BAD_REQUEST, "role must be 'admin' or 'client'");
    }
    if req.role == "client" && req.client_id.as_deref().map(str::trim).filter(|s| !s.is_empty()).is_none() {
        return err(
            StatusCode::BAD_REQUEST,
            "client_id is required for client keys",
        );
    }
    let scoped_client_id = if req.role == "admin" {
        None
    } else {
        req.client_id
    };
    let res = on_db(&state.db, move |db| db.create_api_key(req.name, req.role, scoped_client_id)).await;
    match res {
        Ok((record, plaintext)) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("created {} key {}", record.role, record.name),
            );
            Json(json!({ "record": record, "key": plaintext })).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_revoke_key(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Path(id): Path<String>,
) -> Response {
    let target = id.clone();
    match on_db(&state.db, move |db| db.revoke_api_key(&target)).await {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("revoked key {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "key not found"),
        Err(e) => db_err_response(e),
    }
}

