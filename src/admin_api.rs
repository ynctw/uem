use crate::auth::{
    constant_time_eq, dummy_verify_password, extract_bearer, extract_session_cookie, sign_session,
    verify_password, verify_session, SESSION_COOKIE_NAME,
};
use crate::db::{
    ClientModelExposure, ClientProfile, ConfigDb, DynamicSettings, ModelAlias, OwuConfig,
    VoiceAlias,
};
use crate::discovery::{prune_metrics_from_snapshot, try_poll_all_backends};
use crate::owu::{sync_open_webui, OwuSyncError};
use crate::proxy::AppState;
use crate::telemetry::{
    MAX_ARCHIVE_DAYS, MAX_FLUSH_MINUTES, MAX_POLL_SECONDS, MIN_ARCHIVE_DAYS, MIN_FLUSH_MINUTES,
    MIN_POLL_SECONDS,
};
use axum::{
    extract::{ConnectInfo, Extension, Path, Query, State},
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
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;

#[derive(RustEmbed)]
#[folder = "static/"]
struct WebAssets;

pub async fn serve_index() -> Response {
    match WebAssets::get("index.html") {
        Some(content) => {
            let mut resp =
                Html(String::from_utf8_lossy(&content.data).to_string()).into_response();
            let h = resp.headers_mut();
            h.insert("x-frame-options", HeaderValue::from_static("DENY"));
            h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
            h.insert("referrer-policy", HeaderValue::from_static("no-referrer"));
            h.insert(
                "content-security-policy",
                HeaderValue::from_static(
                    "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'",
                ),
            );
            resp
        }
        None => (StatusCode::NOT_FOUND, "UI missing").into_response(),
    }
}

fn require_admin(state: &AppState, headers: &HeaderMap) -> Result<String, Response> {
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

fn err(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}

// ---- Login rate limiting ----

const MAX_RATE_LIMIT_KEYS: usize = 4096;

/// Sliding-window limiter for login attempts. Enforces both a per-`(ip, username)` limit
/// (`per_min`) and a per-IP aggregate limit (`per_ip_min`) with a hard key cap so random-username
/// floods cannot bypass rate limiting or grow memory unboundedly.
pub struct LoginRateLimit {
    state: Mutex<RateLimitMaps>,
    per_min: usize,
    per_ip_min: usize,
}

struct RateLimitMaps {
    per_pair: HashMap<String, VecDeque<Instant>>,
    per_ip: HashMap<String, VecDeque<Instant>>,
}

impl LoginRateLimit {
    pub fn new(per_min: usize) -> Self {
        let per_min = per_min.max(1);
        Self {
            state: Mutex::new(RateLimitMaps {
                per_pair: HashMap::new(),
                per_ip: HashMap::new(),
            }),
            per_min,
            per_ip_min: per_min.saturating_mul(3).max(per_min),
        }
    }

    fn prune_map(map: &mut HashMap<String, VecDeque<Instant>>, now: Instant, window: Duration) {
        map.retain(|_, attempts| {
            while attempts
                .front()
                .is_some_and(|t| now.duration_since(*t) >= window)
            {
                attempts.pop_front();
            }
            !attempts.is_empty()
        });
    }

    /// Records one login attempt for `(ip, username)`. Returns `None` when allowed, or the
    /// remaining wait in whole seconds when either the per-IP or per-pair window is full.
    pub fn check_login(&self, ip: &str, username: &str) -> Option<u64> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        let window = Duration::from_secs(60);
        Self::prune_map(&mut guard.per_ip, now, window);
        Self::prune_map(&mut guard.per_pair, now, window);

        if let Some(attempts) = guard.per_ip.get(ip) {
            if attempts.len() >= self.per_ip_min {
                let age = now.duration_since(*attempts.front().unwrap_or(&now));
                return Some(window.saturating_sub(age).as_secs().clamp(1, 60));
            }
        } else if guard.per_ip.len() >= MAX_RATE_LIMIT_KEYS {
            return Some(60);
        }

        let pair_key = format!("{ip}|{username}");
        if let Some(attempts) = guard.per_pair.get(&pair_key) {
            if attempts.len() >= self.per_min {
                let age = now.duration_since(*attempts.front().unwrap_or(&now));
                return Some(window.saturating_sub(age).as_secs().clamp(1, 60));
            }
        } else if guard.per_pair.len() >= MAX_RATE_LIMIT_KEYS {
            return Some(60);
        }

        guard.per_ip.entry(ip.to_string()).or_default().push_back(now);
        guard.per_pair.entry(pair_key).or_default().push_back(now);
        None
    }
}

fn trust_proxy_headers() -> bool {
    std::env::var("UEM_TRUST_PROXY_HEADERS")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn is_secure_request(state: &AppState, headers: &HeaderMap) -> bool {
    if state.config.tls_enabled() {
        return true;
    }
    if std::env::var("UEM_COOKIE_SECURE")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
    {
        return true;
    }
    if trust_proxy_headers() {
        if let Some(proto) = headers
            .get("x-forwarded-proto")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(',').next())
            .map(str::trim)
        {
            if proto.eq_ignore_ascii_case("https") {
                return true;
            }
        }
    }
    false
}

/// Best-known source address for a request. Uses the real socket peer IP by default so
/// unauthenticated callers cannot bypass `LoginRateLimit` by spoofing forwarding headers.
/// When `UEM_TRUST_PROXY_HEADERS=1` (or `true`) is set, prefers the rightmost non-empty entry of
/// `X-Forwarded-For` (appended by the trusted proxy rather than spoofed by the client), falling
/// back to `X-Real-IP` only when `X-Forwarded-For` is absent.
fn client_addr_with_trust(peer: Option<SocketAddr>, headers: &HeaderMap, trust_proxy: bool) -> String {
    if !trust_proxy {
        if let Some(addr) = peer {
            return addr.ip().to_string();
        }
    }
    if let Some(last) = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').rev().map(str::trim).find(|s| !s.is_empty()))
    {
        return last.to_string();
    }
    if let Some(real_ip) = headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return real_ip.to_string();
    }
    if let Some(addr) = peer {
        return addr.ip().to_string();
    }
    "unknown".to_string()
}

fn client_addr(peer: Option<SocketAddr>, headers: &HeaderMap) -> String {
    client_addr_with_trust(peer, headers, trust_proxy_headers())
}

fn rate_limited(wait_secs: u64) -> Response {
    let mut resp = err(StatusCode::TOO_MANY_REQUESTS, "too many login attempts");
    if let Ok(v) = HeaderValue::from_str(&wait_secs.to_string()) {
        resp.headers_mut().insert("retry-after", v);
    }
    resp
}

/// Runs one SQLite read or write on the blocking pool. `ConfigDb` guards its connection with a
/// `std::sync::Mutex`. A query on a Tokio worker can park that worker for the whole lock wait, so
/// admin handlers never touch the connection directly.
async fn on_db<T, F>(db: &ConfigDb, f: F) -> Result<T, String>
where
    T: Send + 'static,
    F: FnOnce(&ConfigDb) -> Result<T, String> + Send + 'static,
{
    let db = db.clone();
    tokio::task::spawn_blocking(move || f(&db))
        .await
        .map_err(|e| format!("task join error: {e}"))?
}

// ---- Auth endpoints ----

#[derive(Deserialize)]
pub struct LoginReq {
    pub username: String,
    pub password: String,
}

pub async fn handle_login(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    conn: Option<Extension<ConnectInfo<SocketAddr>>>,
    Json(req): Json<LoginReq>,
) -> Response {
    // Guard against password guessing. One 60-second window per address and
    // username pair.
    let peer = conn.map(|Extension(ConnectInfo(addr))| addr);
    let ip = client_addr(peer, &headers);
    if let Some(wait) = state.login_limit.check_login(&ip, &req.username) {
        tracing::info!(target: "uem::auth", ip = %ip, user = %req.username, "login rejected by rate limit");
        return rate_limited(wait);
    }

    // Cap concurrent Argon2 verifications to protect CPU/RAM from login-flood DoS.
    // A caller that waits more than 5 seconds for a slot gets 503.
    let wait =
        tokio::time::timeout(Duration::from_secs(5), state.login_semaphore.clone().acquire_owned())
            .await;
    let Ok(Ok(_permit)) = wait else {
        tracing::warn!(target: "uem::auth", "login verification queue is full");
        return err(StatusCode::SERVICE_UNAVAILABLE, "login busy, retry later");
    };

    let lookup = req.username.clone();
    let hash_opt =
        match on_db(&state.db, move |db| Ok(db.get_admin_password_hash(&lookup))).await {
            Ok(hash) => hash,
            Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, &e),
        };
    let pw = req.password.clone();
    let ok = tokio::task::spawn_blocking(move || match hash_opt {
        Some(hash) => verify_password(&pw, &hash),
        None => {
            dummy_verify_password(&pw);
            false
        }
    })
    .await
    .unwrap_or(false);

    if !ok {
        return err(StatusCode::UNAUTHORIZED, "invalid credentials");
    }

    let exp = Utc::now().timestamp() + 86400 * 7;
    let secret = state.db.get_session_secret();
    let tok = sign_session(&req.username, exp, &secret);
    let secure_attr = if is_secure_request(&state, &headers) {
        "; Secure"
    } else {
        ""
    };
    let cookie = format!(
        "{SESSION_COOKIE_NAME}={tok}; Path=/; HttpOnly; SameSite=Strict{secure_attr}; Max-Age=604800"
    );
    let mut resp = Json(json!({ "ok": true, "username": req.username })).into_response();
    match HeaderValue::from_str(&cookie) {
        Ok(hv) => {
            resp.headers_mut().insert(header::SET_COOKIE, hv);
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to encode Set-Cookie header");
            return err(StatusCode::INTERNAL_SERVER_ERROR, "failed to issue session cookie");
        }
    }
    resp
}

pub async fn handle_logout(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let secure_attr = if is_secure_request(&state, &headers) {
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
        Ok(actor) => {
            let username = actor.strip_prefix("user:").map(|s| s.to_string());
            Json(json!({ "authenticated": true, "actor": actor, "username": username }))
                .into_response()
        }
        Err(_) => (StatusCode::UNAUTHORIZED, Json(json!({ "authenticated": false })))
            .into_response(),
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
        return err(
            StatusCode::BAD_REQUEST,
            "password must be at least 8 characters",
        );
    }
    // The account whose password changes is the identity the caller authenticated as. For a
    // session, the body cannot point at a different account.
    let target_user = match actor.strip_prefix("user:") {
        Some(subject) => {
            if !req.username.trim().is_empty() && req.username != subject {
                return err(
                    StatusCode::FORBIDDEN,
                    "a session can only change its own account password",
                );
            }
            subject.to_string()
        }
        None => {
            if req.username.trim().is_empty() {
                return err(StatusCode::BAD_REQUEST, "username is required");
            }
            req.username.clone()
        }
    };
    // Session-authenticated browser users must confirm current_password
    if actor.starts_with("user:") {
        let Some(cur_pw) = req.current_password.clone() else {
            return err(StatusCode::BAD_REQUEST, "current_password is required");
        };
        let wait = tokio::time::timeout(
            Duration::from_secs(5),
            state.login_semaphore.clone().acquire_owned(),
        )
        .await;
        let Ok(Ok(_permit)) = wait else {
            return err(StatusCode::SERVICE_UNAVAILABLE, "auth busy, retry later");
        };
        let cur_hash = {
            let lookup = target_user.clone();
            match on_db(&state.db, move |db| {
                Ok(db.get_admin_password_hash(&lookup))
            })
            .await
            {
                Ok(Some(hash)) => hash,
                Ok(None) => return err(StatusCode::NOT_FOUND, "user not found"),
                Err(e) => return err(StatusCode::INTERNAL_SERVER_ERROR, &e),
            }
        };
        let valid = tokio::task::spawn_blocking(move || verify_password(&cur_pw, &cur_hash))
            .await
            .unwrap_or(false);
        if !valid {
            return err(StatusCode::UNAUTHORIZED, "current_password is incorrect");
        }
    }
    let db = state.db.clone();
    let user = target_user.clone();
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
                &format!("changed password for {target_user} (sessions rotated)"),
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
        "defaults": crate::defaults::defaults_json(),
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
    headers: HeaderMap,
    Json(req): Json<BackendUpsertReq>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || {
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
    .await
    .map_err(|e| format!("task join error: {e}"))
    .and_then(|r| r);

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
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

pub async fn handle_poll_now(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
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

// ---- Model Aliases ----

pub async fn handle_list_aliases(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
    match on_db(&state.db, |db| Ok(db.list_model_aliases())).await {
        Ok(aliases) => Json(json!({ "aliases": aliases })).into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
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
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || db.upsert_model_alias(alias))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);
    match res {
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
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_model_alias(&target)).await {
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
    match on_db(&state.db, |db| Ok(db.list_voice_aliases())).await {
        Ok(voice_aliases) => Json(json!({ "voice_aliases": voice_aliases })).into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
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
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || db.upsert_voice_alias(va))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);
    match res {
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
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_voice_alias(&target)).await {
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
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || db.upsert_client(cp))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);
    match res {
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
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_client(&target)).await {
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
    match on_db(&state.db, move |db| {
        Ok(db.list_client_exposures(q.client_id.as_deref()))
    })
    .await
    {
        Ok(exposures) => Json(json!({ "exposures": exposures })).into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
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
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || db.upsert_client_exposure(ex))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);
    match res {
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
    let target = id.clone();
    match on_db(&state.db, move |db| db.delete_client_exposure(&target)).await {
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
    match on_db(&state.db, |db| Ok(db.list_api_keys())).await {
        Ok(keys) => Json(json!({ "keys": keys })).into_response(),
        Err(e) => err(StatusCode::INTERNAL_SERVER_ERROR, &e),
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
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || db.create_api_key(req.name, req.role, scoped_client_id))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);
    match res {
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
    let target = id.clone();
    match on_db(&state.db, move |db| db.revoke_api_key(&target)).await {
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

pub fn validate_dynamic_settings(ds: &DynamicSettings) -> Result<(), String> {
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
    headers: HeaderMap,
    Json(ds): Json<DynamicSettings>,
) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
    if let Err(msg) = validate_dynamic_settings(&ds) {
        return err(StatusCode::BAD_REQUEST, &msg);
    }
    let db = state.db.clone();
    let ds_c = ds.clone();
    let res = tokio::task::spawn_blocking(move || db.set_dynamic_settings(&ds_c))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);
    match res {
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
    let db = state.db.clone();
    let res = tokio::task::spawn_blocking(move || db.set_owu_config(&cfg))
        .await
        .map_err(|e| format!("task join error: {e}"))
        .and_then(|r| r);
    match res {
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

pub async fn handle_flush_now(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let actor = match require_admin(&state, &headers) {
        Ok(a) => a,
        Err(r) => return r,
    };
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
        "requests": requests,
        "audits": audits,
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
    headers: HeaderMap,
) -> Response {
    if let Err(r) = require_admin(&state, &headers) {
        return r;
    }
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
