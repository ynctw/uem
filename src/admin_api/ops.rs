use super::{db_err_response, err, on_db, AdminActor};
use crate::auth::{constant_time_eq, extract_bearer};
use crate::db::{DynamicSettings, OwuConfig};
use crate::discovery::try_poll_all_backends;
use crate::owu::{sync_open_webui, OwuSyncError};
use crate::telemetry::{MAX_ARCHIVE_DAYS, MAX_FLUSH_MINUTES, MAX_POLL_SECONDS, MIN_ARCHIVE_DAYS, MIN_FLUSH_MINUTES, MIN_POLL_SECONDS};
use crate::proxy::AppState;
use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
    Json,
};
use tokio_stream::StreamExt;
use serde::Deserialize;
use serde_json::json;
use std::convert::Infallible;
use std::sync::Arc;
use tokio_stream::wrappers::BroadcastStream;

// ---- Overview / Status ----

pub async fn handle_status(State(state): State<Arc<AppState>>, _actor: AdminActor) -> Response {
    let snap = state.db.snapshot();
    let active_paths = state.telemetry.active_paths();
    let healthy_backends_count = snap.backends.iter().filter(|b| b.enabled && b.healthy).count();
    let mod_snap = state.modules.snapshot();
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "logging_enabled": state.telemetry.is_logging_enabled(),
        "paths": {
            "data_dir": state.config.data_dir,
            "modules_dir": state.config.modules_dir,
            "scratch_dir": active_paths.as_ref().map(|p| p.0.clone()),
            "log_dir": active_paths.as_ref().map(|p| p.1.clone()),
            "archive_dir": active_paths.as_ref().map(|p| p.2.clone()),
        },
        "tls_enabled": state.config.tls_enabled(),
        "custom_ca_enabled": state.config.custom_ca_bundle.is_some(),
        "settings": snap.settings,
        "owu": state.db.get_owu_config(),
        "defaults": crate::defaults::defaults_json(),
        "backends_count": snap.backends.len(),
        "healthy_backends_count": healthy_backends_count,
        "discovered_models_count": snap.discovered_models.len(),
        "aliases_count": snap.model_aliases.len(),
        "voice_aliases_count": snap.voice_aliases.len(),
        "clients_count": snap.clients.len(),
        "exposures_count": snap.exposures.len(),
        "modules_count": mod_snap.modules.iter().filter(|m| m.manifest.builtin.as_deref() != Some("owu")).count(),
    }))
    .into_response()
}


pub async fn handle_poll_now(State(state): State<Arc<AppState>>, AdminActor(actor): AdminActor) -> Response {
    let Some(changed) = try_poll_all_backends(&state.http, &state.db, &state.telemetry).await else {
        return err(
            StatusCode::CONFLICT,
            "a discovery pass or Open WebUI sync is already running",
        );
    };
    let (owu_res, owu_err) = if state.db.get_owu_config().enabled {
        match sync_open_webui(&state.http, &state.db, &state.telemetry, &actor).await {
            Ok(r) => (Some(r), None),
            Err(e) => (None, Some(e.to_string())),
        }
    } else {
        (None, None)
    };
    let snap = state.db.snapshot();
    Json(json!({
        "changed": changed,
        "backends": snap.backends,
        "discovered_models": snap.discovered_models,
        "discovered_voices": snap.discovered_voices,
        "owu_sync": owu_res,
        "owu_sync_error": owu_err,
    }))
    .into_response()
}


// ---- Settings, OWU Sync & Flush ----

pub async fn handle_get_settings(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    Json(json!({
        "settings": state.db.get_dynamic_settings(),
        "owu": state.db.get_owu_config(),
    }))
    .into_response()
}

pub(super) fn validate_dynamic_settings(ds: &DynamicSettings) -> Result<(), String> {
    if ds.flush_interval_minutes < MIN_FLUSH_MINUTES || ds.flush_interval_minutes > MAX_FLUSH_MINUTES
    {
        return Err(format!(
            "flush_interval_minutes must be between {MIN_FLUSH_MINUTES} and {MAX_FLUSH_MINUTES}"
        ));
    }
    if ds.archive_after_days < MIN_ARCHIVE_DAYS || ds.archive_after_days > MAX_ARCHIVE_DAYS {
        return Err(format!(
            "archive_after_days must be between {MIN_ARCHIVE_DAYS} and {MAX_ARCHIVE_DAYS}"
        ));
    }
    if ds.poll_interval_seconds < MIN_POLL_SECONDS || ds.poll_interval_seconds > MAX_POLL_SECONDS {
        return Err(format!(
            "poll_interval_seconds must be between {MIN_POLL_SECONDS} and {MAX_POLL_SECONDS}"
        ));
    }
    Ok(())
}

pub async fn handle_set_settings(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(ds): Json<DynamicSettings>,
) -> Response {
    if let Err(msg) = validate_dynamic_settings(&ds) {
        return err(StatusCode::BAD_REQUEST, &msg);
    }
    let ds_c = ds.clone();
    let res = on_db(&state.db, move |db| db.set_dynamic_settings(&ds_c)).await;
    match res {
        Ok(()) => {
            state.settings_notify.notify_waiters();
            state
                .telemetry
                .record_audit("admin", &actor, "updated dynamic settings");
            Json(ds).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_set_owu(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
    Json(cfg): Json<OwuConfig>,
) -> Response {
    let res = on_db(&state.db, move |db| db.set_owu_config(&cfg)).await;
    match res {
        Ok(saved) => {
            state
                .telemetry
                .record_audit("admin", &actor, "updated Open WebUI sync config");
            Json(saved).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

pub async fn handle_owu_sync_now(
    State(state): State<Arc<AppState>>,
    AdminActor(actor): AdminActor,
) -> Response {
    match sync_open_webui(&state.http, &state.db, &state.telemetry, &actor).await {
        Ok(res) => Json(res).into_response(),
        Err(OwuSyncError::Disabled) => {
            err(StatusCode::BAD_REQUEST, "Open WebUI sync is disabled or not configured")
        }
        Err(OwuSyncError::Busy) => err(
            StatusCode::CONFLICT,
            "a discovery pass or Open WebUI sync is already running",
        ),
        Err(e) => err(StatusCode::BAD_GATEWAY, &e.to_string()),
    }
}

pub async fn handle_flush_now(State(state): State<Arc<AppState>>, AdminActor(actor): AdminActor) -> Response {
    if !state.telemetry.is_logging_enabled() {
        return err(
            StatusCode::BAD_REQUEST,
            "logging is disabled; configure and verify Scratch and Log Storage in UEM Administration first",
        );
    }
    let ds = state.db.get_dynamic_settings();
    let telemetry = state.telemetry.clone();
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || {
        let purged = db.purge_video_jobs_older_than(ds.archive_after_days);
        if purged > 0 {
            tracing::info!(purged, "purged expired video job rows");
        }
        db.flush_key_last_used();
        telemetry.flush_and_archive(ds.archive_after_days)
    })
    .await
    .map_err(|e| crate::db::DbError::internal(format!("flush task failed: {e}")))
        .and_then(|r| r.map_err(crate::db::DbError::internal));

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
        Err(e) => db_err_response(e),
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
    _actor: AdminActor,
    Query(q): Query<LogsQuery>,
) -> Response {
    let lim = q.limit.unwrap_or(100).min(1000);
    let tel = state.telemetry.clone();
    let client = q.client.clone();
    let (requests, audits) = tokio::task::spawn_blocking(move || {
        let reqs = tel.list_recent_requests(lim, client.as_deref());
        let auds = tel.list_recent_audits(lim);
        (reqs, auds)
    })
    .await
    .unwrap_or_default();
    Json(json!({
        "logging_enabled": state.telemetry.is_logging_enabled(),
        "requests": requests,
        "audits": audits,
    }))
    .into_response()
}

pub async fn handle_get_body(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
    Path(request_id): Path<String>,
) -> Response {
    let tel = state.telemetry.clone();
    let cap = tokio::task::spawn_blocking(move || tel.get_body_capture(&request_id))
        .await
        .ok()
        .flatten();
    match cap {
        Some(c) => Json(c).into_response(),
        None => err(
            StatusCode::NOT_FOUND,
            "body capture not found (capture may be off or evicted)",
        ),
    }
}

pub async fn handle_inspector_stream(
    State(state): State<Arc<AppState>>,
    _actor: AdminActor,
) -> Response {
    let rx = state.telemetry.subscribe_live();
    let stream = BroadcastStream::new(rx).filter_map(|msg| match msg {
        Ok(cap) => {
            let data = serde_json::to_string(&cap).unwrap_or_default();
            Some(Ok::<Event, Infallible>(
                Event::default().event("capture").data(data),
            ))
        }
        Err(_) => None,
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

// ---- Prometheus /metrics ----

pub async fn handle_metrics(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    // The rendered text names clients, backends, and models. Without a configured token, any caller
    // could read that inventory, so the endpoint does not exist for them.
    let Some(expected) = state.config.metrics_bearer_token.as_deref() else {
        return err(StatusCode::NOT_FOUND, "not found");
    };
    let got = extract_bearer(&headers).unwrap_or_default();
    if !constant_time_eq(got.as_bytes(), expected.as_bytes()) {
        return err(StatusCode::UNAUTHORIZED, "invalid metrics bearer token");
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

