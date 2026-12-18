//! Admin REST API, Web GUI asset serving, authentication, CRUD endpoints, and operational routes.

mod assets;
mod auth;
mod crud;
mod modules_storage;
mod ops;

pub use assets::{serve_app_js, serve_index, serve_style_css};
pub use auth::{
    handle_change_password, handle_login, handle_logout, handle_me, LoginRateLimit,
};
pub use crud::{
    handle_create_key, handle_delete_alias, handle_delete_backend, handle_delete_client,
    handle_delete_exposure, handle_delete_voice_alias, handle_list_aliases, handle_list_backends,
    handle_list_clients, handle_list_exposures, handle_list_keys, handle_list_voice_aliases,
    handle_revoke_key, handle_upsert_alias, handle_upsert_backend, handle_upsert_client,
    handle_upsert_exposure, handle_upsert_voice_alias,
};
pub use modules_storage::{
    handle_get_storage, handle_list_modules, handle_refresh_modules, handle_save_module_settings,
    handle_set_storage, handle_test_storage,
};
pub use ops::{
    handle_flush_now, handle_get_body, handle_get_logs, handle_get_settings,
    handle_inspector_stream, handle_metrics, handle_owu_sync_now, handle_poll_now,
    handle_set_owu, handle_set_settings, handle_status,
};

use crate::auth::{extract_bearer, extract_session_cookie, verify_session};
use crate::db::{ConfigDb, DbError};
use crate::proxy::AppState;
use axum::{
    extract::FromRequestParts,
    http::{request::Parts, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use chrono::Utc;
use serde_json::json;
use std::sync::Arc;

/// Axum extractor that enforces admin authentication (admin Bearer key or valid session cookie)
/// and yields the authenticated actor label (`key:<name>` or `user:<username>`).
pub struct AdminActor(pub String);

impl FromRequestParts<Arc<AppState>> for AdminActor {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<AppState>,
    ) -> Result<Self, Self::Rejection> {
        require_admin(state, &parts.headers).map(AdminActor)
    }
}

pub(super) fn require_admin(state: &AppState, headers: &HeaderMap) -> Result<String, Response> {
    if let Some(tok) = extract_bearer(headers) {
        if let Some(rec) = state.db.authenticate_key(&tok) {
            if rec.role == "admin" {
                return Ok(format!("key:{}", rec.name));
            }
            // A valid client key is not an admin credential.
            return Err(err(
                StatusCode::FORBIDDEN,
                "client keys cannot use admin routes",
            ));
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

pub(super) fn db_err_response(e: DbError) -> Response {
    match e {
        DbError::InvalidInput(msg) => err(StatusCode::BAD_REQUEST, &msg),
        DbError::NotFound(msg) => err(StatusCode::NOT_FOUND, &msg),
        DbError::Conflict(msg) => err(StatusCode::CONFLICT, &msg),
        DbError::Internal(msg) => {
            tracing::error!(error = %msg, "internal database error");
            err(StatusCode::INTERNAL_SERVER_ERROR, "internal database error")
        }
    }
}

pub(super) fn err(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}

/// Runs one SQLite read or write on the blocking pool. `ConfigDb` guards its connection with a
/// `std::sync::Mutex`. A query on a Tokio worker can park that worker for the whole lock wait, so
/// admin handlers never touch the connection directly.
pub(super) async fn on_db<T, F>(db: &ConfigDb, f: F) -> Result<T, DbError>
where
    T: Send + 'static,
    F: FnOnce(&ConfigDb) -> Result<T, DbError> + Send + 'static,
{
    let db = db.clone();
    tokio::task::spawn_blocking(move || f(&db))
        .await
        .map_err(|e| DbError::internal(format!("db task join error: {e}")))
        .and_then(|r| r)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin_api::auth::client_addr_with_trust;
    use crate::admin_api::ops::validate_dynamic_settings;
    use crate::db::DynamicSettings;
    use axum::http::HeaderValue;
    use std::net::SocketAddr;

    #[test]
    fn settings_bounds_validation_rejects_extremes() {
        assert!(validate_dynamic_settings(&DynamicSettings {
            global_capture_bodies: false,
            flush_interval_minutes: 0,
            archive_after_days: 30,
            poll_interval_seconds: 30,
        })
        .is_err());
        assert!(validate_dynamic_settings(&DynamicSettings {
            global_capture_bodies: false,
            flush_interval_minutes: 720,
            archive_after_days: 0,
            poll_interval_seconds: 30,
        })
        .is_err());
        assert!(validate_dynamic_settings(&DynamicSettings {
            global_capture_bodies: false,
            flush_interval_minutes: u64::MAX,
            archive_after_days: 30,
            poll_interval_seconds: 30,
        })
        .is_err());
        assert!(validate_dynamic_settings(&DynamicSettings {
            global_capture_bodies: true,
            flush_interval_minutes: 720,
            archive_after_days: 30,
            poll_interval_seconds: 30,
        })
        .is_ok());
    }

    #[test]
    fn client_addr_ignores_spoofed_xff_when_peer_known() {
        let peer: SocketAddr = "192.168.1.50:54321".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", HeaderValue::from_static("1.2.3.4"));
        assert_eq!(client_addr_with_trust(Some(peer), &headers, false), "192.168.1.50");
    }

    #[test]
    fn client_addr_uses_rightmost_xff_when_proxy_trusted() {
        let peer: SocketAddr = "10.0.0.1:54321".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("9.9.9.9, 203.0.113.42"),
        );
        assert_eq!(client_addr_with_trust(Some(peer), &headers, true), "203.0.113.42");
    }

    #[test]
    fn client_addr_prefers_rightmost_xff_over_spoofed_x_real_ip() {
        let peer: SocketAddr = "10.0.0.1:54321".parse().unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("x-real-ip", HeaderValue::from_static("198.51.100.99"));
        headers.insert(
            "x-forwarded-for",
            HeaderValue::from_static("198.51.100.99, 203.0.113.42"),
        );
        assert_eq!(client_addr_with_trust(Some(peer), &headers, true), "203.0.113.42");
    }

    #[test]
    fn login_rate_limit_caps_random_username_flood_per_ip() {
        let lim = LoginRateLimit::new(2); // per_ip_min = 6
        for i in 0..6 {
            assert!(lim.check_login("192.0.2.10", &format!("user-{i}")).is_none());
        }
        assert!(lim.check_login("192.0.2.10", "user-new").is_some());
    }

    #[tokio::test]
    async fn serve_index_injects_package_version_in_login_splash() {
        let resp = serve_index().await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let html = String::from_utf8(body.to_vec()).unwrap();
        let expected = format!("v{}", env!("CARGO_PKG_VERSION"));
        assert!(html.contains(&expected), "missing {expected} in index.html");
        assert!(
            html.contains(&format!(r#"id="appVersion" class="mono actor-version">{expected}<"#)),
            "missing topbar #appVersion with {expected}"
        );
        assert!(!html.contains("{{UEM_VERSION}}"), "unreplaced placeholder");
        for dlg_id in [
            "dlgBackend",
            "dlgAlias",
            "dlgVoice",
            "dlgClient",
            "dlgExposure",
            "dlgBody",
        ] {
            assert!(
                html.contains(&format!(r#"<dialog id="{dlg_id}""#)),
                "missing modal dialog #{dlg_id}"
            );
        }
        assert!(!html.contains("onclick="), "inline onclick handler forbidden by CSP");
    }

    #[tokio::test]
    async fn serve_index_and_assets_have_versioned_urls_and_headers() {
        let resp = serve_index().await;
        assert_eq!(resp.status(), StatusCode::OK);
        let csp = resp
            .headers()
            .get("content-security-policy")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(csp.contains("script-src 'self';"));
        let body = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let html = String::from_utf8(body.to_vec()).unwrap();
        let ver = env!("CARGO_PKG_VERSION");
        assert!(html.contains(&format!("/assets/style.css?v={ver}")));
        assert!(html.contains(&format!("/assets/app.js?v={ver}")));

        let css = serve_style_css().await;
        assert_eq!(css.status(), StatusCode::OK);
        assert_eq!(
            css.headers().get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-cache")
        );

        let js = serve_app_js().await;
        assert_eq!(js.status(), StatusCode::OK);
        assert_eq!(
            js.headers().get("cache-control").and_then(|v| v.to_str().ok()),
            Some("no-cache")
        );
    }

    #[tokio::test]
    async fn db_err_response_sanitizes_internal_errors() {
        let resp = db_err_response(DbError::Internal("sqlite path /data/config.db failed".into()));
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(resp.into_body(), 16 * 1024)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(text.contains("internal database error"));
        assert!(!text.contains("/data/config.db"));
    }
}
