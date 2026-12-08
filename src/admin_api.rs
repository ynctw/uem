use crate::auth::{
    constant_time_eq, extract_bearer, extract_session_cookie, sign_session, verify_password,
    verify_session, SESSION_COOKIE_NAME,
};
use crate::db::{
    ClientModelExposure, ClientProfile, DynamicSettings, ModelAlias, OwuConfig, VoiceAlias,
};
use crate::discovery::poll_all_backends;
use crate::owu::sync_open_webui;
use crate::proxy::AppState;
use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        Html, IntoResponse, Response,
    },
    Json,
};
use chrono::Utc;
use rust_embed::RustEmbed;
use serde::Deserialize;
use serde_json::json;
use std::convert::Infallible;
use std::sync::Arc;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

#[derive(RustEmbed)]
#[folder = "static/"]
struct WebAssets;

pub async fn serve_index() -> Response {
    match WebAssets::get("index.html") {
        Some(content) => Html(String::from_utf8_lossy(&content.data).to_string()).into_response(),
        None => (StatusCode::NOT_FOUND, "UI missing").into_response(),
    }
}

fn require_admin(state: &AppState, headers: &HeaderMap) -> Result<String, Response> {
    if let Some(tok) = extract_bearer(headers) {
        if let Some(rec) = state.db.authenticate_key(&tok) {
            if rec.role == "admin" {
                return Ok(format!("key:{}", rec.name));
            }
        }
        return Err(err(StatusCode::UNAUTHORIZED, "invalid admin bearer token"));
    }
    if let Some(cookie) = extract_session_cookie(headers) {
        let secret = state.db.get_session_secret();
        if let Some(user) = verify_session(&cookie, &secret, Utc::now().timestamp()) {
            return Ok(format!("user:{user}"));
        }
    }
    Err(err(StatusCode::UNAUTHORIZED, "admin authentication required"))
}

fn err(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}

// ---- Auth endpoints ----

#[derive(Deserialize)]
pub struct LoginReq {
    pub username: String,
    pub password: String,
}

pub async fn handle_login(
    State(state): State<Arc<AppState>>,
    Json(req): Json<LoginReq>,
) -> Response {
    let Some(hash) = state.db.get_admin_password_hash(&req.username) else {
        return err(StatusCode::UNAUTHORIZED, "invalid credentials");
    };
    let pw = req.password.clone();
    let ok = tokio::task::spawn_blocking(move || verify_password(&pw, &hash))
        .await
        .unwrap_or(false);
    if !ok {
        return err(StatusCode::UNAUTHORIZED, "invalid credentials");
    }
    let exp = Utc::now().timestamp() + 86400 * 7;
    let secret = state.db.get_session_secret();
    let tok = sign_session(&req.username, exp, &secret);
    let secure_attr = if state.config.tls_enabled() {
        "; Secure"
    } else {
        ""
    };
    let cookie = format!(
        "{SESSION_COOKIE_NAME}={tok}; Path=/; HttpOnly; SameSite=Strict{secure_attr}; Max-Age=604800"
    );
    let mut resp = Json(json!({ "ok": true, "username": req.username })).into_response();
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, hv);
    }
    resp
}

pub async fn handle_logout(State(state): State<Arc<AppState>>) -> Response {
    let secure_attr = if state.config.tls_enabled() {
        "; Secure"
    } else {
        ""
    };
    let cookie = format!(
        "{SESSION_COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Strict{secure_attr}; Max-Age=0"
    );
    let mut resp = Json(json!({ "ok": true })).into_response();
    if let Ok(hv) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, hv);
    }
    resp
}

pub async fn handle_me(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    match require_admin(&state, &headers) {
        Ok(actor) => Json(json!({ "authenticated": true, "actor": actor })).into_response(),
        Err(_) => (StatusCode::UNAUTHORIZED, Json(json!({ "authenticated": false }))).into_response(),
    }
}

#[derive(Deserialize)]
pub struct PasswordChangeReq {
    pub username: String,
    pub current_password: Option<String>,
    pub new_password: String,
}

pub async fn handle_change_password(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<PasswordChangeReq>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    if req.new_password.len() < 8 {
        return err(StatusCode::BAD_REQUEST, "password must be at least 8 characters");
    }
    // Session-authenticated browser users must confirm current_password
    if actor.starts_with("user:") {
        let Some(cur_pw) = req.current_password.clone() else {
            return err(StatusCode::BAD_REQUEST, "current_password is required");
        };
        let Some(cur_hash) = state.db.get_admin_password_hash(&req.username) else {
            return err(StatusCode::NOT_FOUND, "user not found");
        };
        let valid = tokio::task::spawn_blocking(move || verify_password(&cur_pw, &cur_hash))
            .await
            .unwrap_or(false);
        if !valid {
            return err(StatusCode::UNAUTHORIZED, "current_password is incorrect");
        }
    }
    let db = state.db.clone();
    let user = req.username.clone();
    let new_pw = req.new_password.clone();
    let res = tokio::task::spawn_blocking(move || db.update_admin_password(&user, &new_pw))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);

    match res {
        Ok(()) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("changed password for {} (sessions rotated)", req.username),
            );
            Json(json!({ "ok": true })).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

// ---- Overview / Status ----

pub async fn handle_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let snap = state.db.snapshot();
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "paths": {
            "data_dir": state.config.data_dir,
            "scratch_dir": state.config.scratch_dir,
            "log_dir": state.config.log_dir,
            "archive_dir": state.config.archive_dir,
        },
        "tls_enabled": state.config.tls_enabled(),
        "custom_ca_enabled": state.config.custom_ca_bundle.is_some(),
        "settings": snap.settings,
        "owu": state.db.get_owu_config(),
        "backends_count": snap.backends.len(),
        "discovered_models_count": snap.discovered_models.len(),
        "clients_count": snap.clients.len(),
    }))
    .into_response()
}

// ---- Backends ----

pub async fn handle_list_backends(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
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
    headers: HeaderMap,
    Json(req): Json<BackendUpsertReq>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.upsert_backend(
        req.id,
        req.name.clone(),
        req.kind,
        req.base_url,
        req.api_key,
        req.enabled,
        req.manual_voices,
    ) {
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
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_delete_backend(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.delete_backend(&id) {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted backend {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "backend not found"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

pub async fn handle_poll_now(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let changed = poll_all_backends(&state.http, &state.db, &state.telemetry).await;
    let owu_res = if state.db.get_owu_config().enabled {
        sync_open_webui(&state.http, &state.db, &state.telemetry, &actor)
            .await
            .ok()
    } else {
        None
    };
    let snap = state.db.snapshot();
    Json(json!({
        "changed": changed,
        "backends": snap.backends,
        "discovered_models": snap.discovered_models,
        "discovered_voices": snap.discovered_voices,
        "owu_sync": owu_res,
    }))
    .into_response()
}

// ---- Model Aliases ----

pub async fn handle_list_aliases(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    Json(json!({ "aliases": state.db.list_model_aliases() })).into_response()
}

pub async fn handle_upsert_alias(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(alias): Json<ModelAlias>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.upsert_model_alias(alias) {
        Ok(a) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("upserted alias {}", a.alias_name));
            Json(a).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_delete_alias(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.delete_model_alias(&id) {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted alias {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "alias not found"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

// ---- Voice Aliases ----

pub async fn handle_list_voice_aliases(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    Json(json!({ "voice_aliases": state.db.list_voice_aliases() })).into_response()
}

pub async fn handle_upsert_voice_alias(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(va): Json<VoiceAlias>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.upsert_voice_alias(va) {
        Ok(v) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("upserted voice alias {}", v.alias_name),
            );
            Json(v).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_delete_voice_alias(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.delete_voice_alias(&id) {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted voice alias {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "voice alias not found"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

// ---- Clients & Exposures ----

pub async fn handle_list_clients(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let snap = state.db.snapshot();
    Json(json!({
        "clients": snap.clients,
        "exposures": snap.exposures,
    }))
    .into_response()
}

pub async fn handle_upsert_client(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(cp): Json<ClientProfile>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.upsert_client(cp) {
        Ok(c) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("upserted client {}", c.name));
            Json(c).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_delete_client(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.delete_client(&id) {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted client {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "client not found"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

#[derive(Deserialize)]
pub struct ExposuresQuery {
    pub client_id: Option<String>,
}

pub async fn handle_list_exposures(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ExposuresQuery>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    Json(json!({
        "exposures": state.db.list_client_exposures(q.client_id.as_deref())
    }))
    .into_response()
}

pub async fn handle_upsert_exposure(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(ex): Json<ClientModelExposure>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.upsert_client_exposure(ex) {
        Ok(e) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("upserted exposure {} for client {}", e.model_name, e.client_id),
            );
            Json(e).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_delete_exposure(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.delete_client_exposure(&id) {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("deleted exposure {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "exposure not found"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

// ---- API Keys ----

pub async fn handle_list_keys(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    Json(json!({ "keys": state.db.list_api_keys() })).into_response()
}

#[derive(Deserialize)]
pub struct CreateKeyReq {
    pub name: String,
    pub role: String,
    pub client_id: Option<String>,
}

pub async fn handle_create_key(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<CreateKeyReq>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    if req.role != "admin" && req.role != "client" {
        return err(StatusCode::BAD_REQUEST, "role must be 'admin' or 'client'");
    }
    if req.role == "client" && req.client_id.is_none() {
        return err(StatusCode::BAD_REQUEST, "client_id is required for client keys");
    }
    match state.db.create_api_key(req.name, req.role, req.client_id) {
        Ok((record, plaintext)) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("created {} key {}", record.role, record.name),
            );
            Json(json!({ "record": record, "key": plaintext })).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_revoke_key(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.revoke_api_key(&id) {
        Ok(true) => {
            state
                .telemetry
                .record_audit("admin", &actor, &format!("revoked key {id}"));
            Json(json!({ "ok": true })).into_response()
        }
        Ok(false) => err(StatusCode::NOT_FOUND, "key not found"),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

// ---- Settings, OWU Sync & Flush ----

pub async fn handle_get_settings(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    Json(json!({
        "settings": state.db.get_dynamic_settings(),
        "owu": state.db.get_owu_config(),
    }))
    .into_response()
}

pub async fn handle_set_settings(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(ds): Json<DynamicSettings>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.set_dynamic_settings(&ds) {
        Ok(()) => {
            state.settings_notify.notify_waiters();
            state
                .telemetry
                .record_audit("admin", &actor, "updated dynamic settings");
            Json(ds).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_set_owu(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(cfg): Json<OwuConfig>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match state.db.set_owu_config(&cfg) {
        Ok(saved) => {
            state
                .telemetry
                .record_audit("admin", &actor, "updated Open WebUI sync config");
            Json(saved).into_response()
        }
        Err(e) => err(StatusCode::BAD_REQUEST, &e),
    }
}

pub async fn handle_owu_sync_now(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match sync_open_webui(&state.http, &state.db, &state.telemetry, &actor).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => err(StatusCode::BAD_GATEWAY, &e),
    }
}

pub async fn handle_flush_now(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let ds = state.db.get_dynamic_settings();
    let telemetry = state.telemetry.clone();
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || {
        db.flush_key_last_used();
        telemetry.flush_and_archive(ds.archive_after_days)
    })
    .await
    .map_err(|e| format!("flush task failed: {e}"))
    .and_then(|r| r);

    match res {
        Ok(rep) => {
            state.telemetry.record_audit(
                "flush",
                &actor,
                &format!(
                    "flushed {} reqs, {} audits, archived {} files",
                    rep.flushed_requests, rep.flushed_audits, rep.archived_files
                ),
            );
            Json(rep).into_response()
        }
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

// ---- Logs & Live Body Inspector ----

#[derive(Deserialize)]
pub struct LogsQuery {
    pub limit: Option<usize>,
    pub client: Option<String>,
}

pub async fn handle_get_logs(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<LogsQuery>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let lim = q.limit.unwrap_or(100).min(1000);
    Json(json!({
        "requests": state.telemetry.list_recent_requests(lim, q.client.as_deref()),
        "audits": state.telemetry.list_recent_audits(lim),
    }))
    .into_response()
}

pub async fn handle_get_body(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(request_id): Path<String>,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    match state.telemetry.get_body_capture(&request_id) {
        Some(cap) => Json(cap).into_response(),
        None => err(StatusCode::NOT_FOUND, "body capture not found (capture may be off or evicted)"),
    }
}

pub async fn handle_inspector_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    let rx = state.telemetry.subscribe_live();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(cap) => {
            let data = serde_json::to_string(&cap).unwrap_or_default();
            Some(Ok::<Event, Infallible>(Event::default().event("capture").data(data)))
        }
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

// ---- Prometheus /metrics ----

pub async fn handle_metrics(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(ref expected) = state.config.metrics_bearer_token {
        let got = extract_bearer(&headers).unwrap_or_default();
        if !constant_time_eq(got.as_bytes(), expected.as_bytes()) {
            return err(StatusCode::UNAUTHORIZED, "invalid metrics bearer token");
        }
    }
    let body = state.telemetry.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
        )],
        body,
    )
        .into_response()
}
