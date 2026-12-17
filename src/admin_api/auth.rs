use super::{db_err_response, err, on_db, require_admin, AdminActor};
use crate::auth::{dummy_verify_password, sign_session, verify_password, SESSION_COOKIE_NAME};
use crate::proxy::AppState;
use axum::{
    extract::{ConnectInfo, Extension, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use chrono::Utc;
use serde::Deserialize;
use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
pub(super) fn client_addr_with_trust(peer: Option<SocketAddr>, headers: &HeaderMap, trust_proxy: bool) -> String {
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
            Err(e) => return db_err_response(e),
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
    AdminActor(actor): AdminActor,
    Json(req): Json<PasswordChangeReq>,
) -> Response {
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
                Err(e) => return db_err_response(e),
            }
        };
        let valid = tokio::task::spawn_blocking(move || verify_password(&cur_pw, &cur_hash))
            .await
            .unwrap_or(false);
        if !valid {
            return err(StatusCode::UNAUTHORIZED, "current_password is incorrect");
        }
    }
    let user = target_user.clone();
    let new_pw = req.new_password.clone();
    let res = on_db(&state.db, move |db| db.update_admin_password(&user, &new_pw)).await;

    match res {
        Ok(()) => {
            state.telemetry.record_audit(
                "admin",
                &actor,
                &format!("changed password for {target_user} (sessions rotated)"),
            );
            Json(json!({ "ok": true })).into_response()
        }
        Err(e) => db_err_response(e),
    }
}

