mod admin_api;
mod auth;
mod cli;
mod config;
mod db;
mod defaults;
mod discovery;
mod owu;
mod proxy;
mod telemetry;
mod tls;
mod traits;
#[cfg(test)]
mod testutil;

use axum::{
    extract::DefaultBodyLimit,
    routing::{delete, get, post},
    Router,
};
use clap::{Parser, Subcommand};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, Semaphore};
use tower_http::cors::CorsLayer;

#[derive(Parser, Debug)]
#[command(name = "uem", about = "Unified Endpoint Management (UEM) AI Gateway")]
struct Cli {
    #[command(subcommand)]
    command: Option<TopCommand>,
}

#[derive(Subcommand, Debug)]
enum TopCommand {
    /// Run the UEM HTTP/HTTPS gateway and embedded Web GUI
    Serve,
    /// Manage a running UEM instance via its Admin REST API
    Ctl {
        #[arg(long, env = "UEM_URL", default_value = "http://127.0.0.1:8090")]
        url: String,
        #[arg(long, env = "UEM_ADMIN_TOKEN")]
        token: String,
        #[arg(long, env = "UEM_CUSTOM_CA_BUNDLE")]
        ca_bundle: Option<PathBuf>,
        #[command(subcommand)]
        cmd: Box<cli::CtlCommand>,
    },
}

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let parsed = Cli::parse();
    match parsed.command.unwrap_or(TopCommand::Serve) {
        TopCommand::Serve => {
            if let Err(e) = run_server().await {
                eprintln!("fatal: {e}");
                std::process::exit(1);
            }
        }
        TopCommand::Ctl {
            url,
            token,
            ca_bundle,
            cmd,
        } => {
            if let Err(e) = cli::run_ctl(&url, &token, ca_bundle.as_deref(), *cmd).await {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
    }
}

async fn run_server() -> Result<(), String> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "uem=info,tower_http=warn".into()),
        )
        .init();

    let cfg = config::RuntimeConfig::from_env();
    cfg.validate()?;
    cfg.ensure_dirs().map_err(|e| format!("create dirs: {e}"))?;
    if cfg.metrics_bearer_token.is_none() {
        tracing::warn!("UEM_METRICS_TOKEN is not set; GET /metrics answers 404");
    }

    let db_path = cfg.data_dir.join("config.db");
    let db = db::ConfigDb::open(&db_path)?;
    let (gen_pw, gen_admin_key) = db.ensure_bootstrap(
        &cfg.admin_username,
        cfg.admin_password.as_deref(),
        cfg.flush_interval_minutes,
        cfg.archive_after_days,
        cfg.poll_interval_seconds,
    )?;

    if gen_pw.is_some() || gen_admin_key.is_some() {
        // Generated credentials go to a file inside the data directory. Container logs
        // often reach more places than the operator controls, so the values stay out of
        // the log. `UEM_BOOTSTRAP_LOG_SECRETS=1` restores logging of the values.
        let mut log_values = cfg.bootstrap_log_secrets;
        match write_bootstrap_secrets(
            &cfg.bootstrap_secrets_file,
            &cfg.admin_username,
            gen_pw.as_deref(),
            gen_admin_key.as_deref(),
        ) {
            Ok(()) => tracing::warn!(
                path = %cfg.bootstrap_secrets_file.display(),
                "BOOTSTRAPPED initial credentials written to this file (mode 0600); delete the file after you save the values"
            ),
            Err(e) => {
                tracing::error!(
                    error = %e,
                    path = %cfg.bootstrap_secrets_file.display(),
                    "could not write the bootstrap credentials file; logging the values instead"
                );
                log_values = true;
            }
        }
        if log_values {
            if let Some(pw) = gen_pw {
                tracing::warn!(
                    username = %cfg.admin_username,
                    password = %pw,
                    "BOOTSTRAPPED initial Web GUI admin password (set UEM_ADMIN_PASSWORD or change in GUI)"
                );
            }
            if let Some(key) = gen_admin_key {
                tracing::warn!(
                    admin_token = %key,
                    "BOOTSTRAPPED initial admin Bearer API key (save this for `uem ctl` and agents)"
                );
            }
        }
    }

    let telemetry = telemetry::TelemetryStore::open(
        &cfg.scratch_dir,
        &cfg.log_dir,
        &cfg.archive_dir,
        cfg.scratch_max_bodies,
        cfg.scratch_max_body_bytes,
    )?;
    let read_timeout = (cfg.upstream_read_timeout_secs > 0)
        .then(|| Duration::from_secs(cfg.upstream_read_timeout_secs));
    let http = tls::build_http_client(cfg.custom_ca_bundle.as_deref(), read_timeout)?;
    let router: Arc<dyn traits::RouteResolver> =
        Arc::new(proxy::DeterministicRouteResolver { db: db.clone() });
    let interceptor: Arc<dyn traits::TrafficInterceptor> = Arc::new(traits::NoopInterceptor);
    let settings_notify = Arc::new(Notify::new());
    let login_semaphore = Arc::new(Semaphore::new(4));

    let state = Arc::new(proxy::AppState {
        config: cfg.clone(),
        db: db.clone(),
        telemetry: telemetry.clone(),
        http: http.clone(),
        router,
        interceptor,
        settings_notify: settings_notify.clone(),
        login_semaphore,
        login_limit: Arc::new(admin_api::LoginRateLimit::new(cfg.login_rate_per_min)),
        inflight_streams: Arc::new(AtomicUsize::new(0)),
        inflight_notify: Arc::new(Notify::new()),
        stream_slots: Arc::new(Semaphore::new(cfg.max_inflight_streams)),
        multipart_slots: Arc::new(Semaphore::new(16)),
        draining: Arc::new(AtomicBool::new(false)),
        nonstream_timeout: (cfg.upstream_nonstream_timeout_secs > 0)
            .then(|| Duration::from_secs(cfg.upstream_nonstream_timeout_secs)),
    });

    // Background discovery + Open WebUI sync poller (wakes immediately on settings change)
    {
        let st = state.clone();
        tokio::spawn(async move {
            loop {
                let changed = discovery::poll_all_backends(&st.http, &st.db, &st.telemetry).await;
                if changed && st.db.get_owu_config().enabled {
                    if let Err(e) =
                        owu::sync_open_webui(&st.http, &st.db, &st.telemetry, "auto").await
                    {
                        tracing::warn!(error = %e, "auto OWU sync failed");
                    }
                }
                let secs = st
                    .db
                    .get_dynamic_settings()
                    .poll_interval_seconds
                    .clamp(telemetry::MIN_POLL_SECONDS, telemetry::MAX_POLL_SECONDS);
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(secs)) => {},
                    _ = st.settings_notify.notified() => {},
                }
            }
        });
    }

    // Background debounced API key last_used_at writer (every 60s, offloaded to spawn_blocking)
    {
        let db_bg = db.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                let db_c = db_bg.clone();
                let _ = tokio::task::spawn_blocking(move || db_c.flush_key_last_used()).await;
            }
        });
    }

    // Background scratch -> log_dir flush + 30-day archive rotator (elapsed-aware so settings edits never starve flushes)
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut last_flush = tokio::time::Instant::now();
            // Set after a failed flush so the next attempt waits 60s instead of a whole interval.
            let mut retry_in: Option<Duration> = None;
            loop {
                let ds = st.db.get_dynamic_settings();
                let mins = ds
                    .flush_interval_minutes
                    .clamp(telemetry::MIN_FLUSH_MINUTES, telemetry::MAX_FLUSH_MINUTES);
                let interval = Duration::from_secs(mins.saturating_mul(60));
                let remaining = match retry_in.take() {
                    Some(delay) => delay,
                    None => interval.saturating_sub(last_flush.elapsed()),
                };
                tokio::select! {
                    _ = tokio::time::sleep(remaining) => {
                        let tel = st.telemetry.clone();
                        let days = st.db.get_dynamic_settings().archive_after_days;
                        let db_p = st.db.clone();
                        let purged = tokio::task::spawn_blocking(move || {
                            db_p.purge_video_jobs_older_than(days)
                        })
                        .await
                        .unwrap_or(0);
                        if purged > 0 {
                            tracing::info!(purged, "purged expired video job rows");
                        }
                        match tokio::task::spawn_blocking(move || tel.flush_and_archive(days)).await {
                            Ok(Ok(rep)) => {
                                tracing::info!(
                                    flushed_requests = rep.flushed_requests,
                                    flushed_audits = rep.flushed_audits,
                                    archived_files = rep.archived_files,
                                    truncated = rep.truncated,
                                    "periodic scratch flush complete"
                                );
                                if rep.truncated {
                                    retry_in = Some(Duration::from_secs(1));
                                } else {
                                    last_flush = tokio::time::Instant::now();
                                }
                            }
                            Ok(Err(e)) => {
                                tracing::error!(error = %e, "periodic scratch flush failed");
                                retry_in = Some(Duration::from_secs(60));
                            }
                            Err(e) => {
                                tracing::error!(error = %e, "flush task join error");
                                retry_in = Some(Duration::from_secs(60));
                            }
                        }
                    }
                    _ = st.settings_notify.notified() => {
                        // Recalculate remaining time against existing last_flush without resetting timer
                    }
                }
            }
        });
    }

    let app = build_router(state.clone());

    let addr: SocketAddr = cfg
        .listen_addr
        .parse()
        .map_err(|e| format!("invalid listen_addr '{}': {e}", cfg.listen_addr))?;

    let handle = axum_server::Handle::new();
    let shutdown_handle = handle.clone();
    let draining = state.draining.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        // New inference calls answer 503 from here on, so the stream count can only fall.
        draining.store(true, Ordering::Release);
        tracing::info!("shutdown signal received — refusing new inference calls, then draining in-flight requests (15s HTTP cap) before flush");
        shutdown_handle.graceful_shutdown(Some(Duration::from_secs(15)));
    });

    let serve_res = if let (Some(cert), Some(key)) = (&cfg.tls_cert_file, &cfg.tls_key_file) {
        tracing::info!(%addr, ?cert, "starting UEM with custom TLS");
        let tls_cfg = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
            .await
            .map_err(|e| format!("load TLS cert/key: {e}"))?;
        axum_server::bind_rustls(addr, tls_cfg)
            .handle(handle)
            .serve(app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .map_err(|e| format!("TLS server error: {e}"))
    } else {
        tracing::info!(%addr, "starting UEM HTTP gateway");
        axum_server::bind(addr)
            .handle(handle)
            .serve(app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .map_err(|e| format!("HTTP server error: {e}"))
    };

    // Wait up to 5s for detached streaming tasks to finish recording telemetry before final flush.
    if !wait_for_streams(&state, Duration::from_secs(5)).await {
        tracing::warn!(
            active_streams = state.inflight_streams.load(Ordering::Acquire),
            "stream drain timed out; telemetry for active streams is lost"
        );
    }

    // Drain completed — NOW flush debounced key timestamps + scratch telemetry to disk
    let ds = state.db.get_dynamic_settings();
    let db_final = state.db.clone();
    let tel_final = state.telemetry.clone();
    match tokio::task::spawn_blocking(move || -> Result<telemetry::FlushReport, String> {
        db_final.flush_key_last_used();
        let deadline = std::time::Instant::now() + Duration::from_secs(12);
        let mut total = tel_final.flush_and_archive(ds.archive_after_days)?;
        while total.truncated && std::time::Instant::now() < deadline {
            let next = tel_final.flush_and_archive(ds.archive_after_days)?;
            total.flushed_requests += next.flushed_requests;
            total.flushed_audits += next.flushed_audits;
            total.archived_files += next.archived_files;
            total.flushed_at = next.flushed_at;
            total.truncated = next.truncated;
        }
        Ok(total)
    })
    .await
    {
        Ok(Ok(rep)) => tracing::info!(
            flushed_requests = rep.flushed_requests,
            flushed_audits = rep.flushed_audits,
            archived_files = rep.archived_files,
            truncated = rep.truncated,
            "shutdown flush complete"
        ),
        Ok(Err(e)) => tracing::error!(error = %e, "shutdown flush failed"),
        Err(e) => tracing::error!(error = %e, "shutdown flush task join error"),
    }

    serve_res
}

/// Waits for the detached stream pumps to record their telemetry. The waiter registers before it
/// reads the counter, so a decrement in between cannot be lost. Returns `false` when the budget ran
/// out while streams were still active.
async fn wait_for_streams(state: &proxy::AppState, budget: Duration) -> bool {
    let drain = async {
        loop {
            let notified = state.inflight_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if state.inflight_streams.load(Ordering::Acquire) == 0 {
                break;
            }
            notified.await;
        }
    };
    tokio::time::timeout(budget, drain).await.is_ok()
}

/// Writes generated bootstrap credentials to `path` with mode 0600. The file lives in the data
/// directory, so a normal volume backup keeps it. An operator deletes it after saving the values.
fn write_bootstrap_secrets(
    path: &std::path::Path,
    username: &str,
    password: Option<&str>,
    admin_key: Option<&str>,
) -> std::io::Result<()> {
    use std::io::Write;

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to write bootstrap secrets to a symlink",
            ));
        }
    }
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    let mut out = std::io::BufWriter::new(&mut file);
    writeln!(
        out,
        "# UEM bootstrap credentials. Delete this file after you save the values."
    )?;
    if let Some(pw) = password {
        writeln!(out, "admin username: {username}")?;
        writeln!(out, "admin password: {pw}")?;
    }
    if let Some(key) = admin_key {
        writeln!(out, "admin bearer key: {key}")?;
    }
    out.flush()?;
    Ok(())
}

/// Builds the full application router. `run_server` and the in-process router tests share this
/// function so the tests exercise the real route table, layers, and body limits.
fn build_router(state: Arc<proxy::AppState>) -> Router {
    // Only these two inference routes accept a whole uploaded file, so only they carry the large
    // body limit.
    let heavy_inference_routes = Router::new()
        .route(
            "/v1/audio/transcriptions",
            post(proxy::handle_audio_transcriptions),
        )
        .route("/v1/images/edits", post(proxy::handle_images_edits))
        .layer(DefaultBodyLimit::max(128 * 1024 * 1024))
        .layer(CorsLayer::permissive());

    // The other inference routes accept JSON bodies only.
    let inference_routes = Router::new()
        .route("/v1/models", get(proxy::handle_list_models))
        .route("/v1/chat/completions", post(proxy::handle_chat_completions))
        .route("/v1/completions", post(proxy::handle_completions))
        .route("/v1/embeddings", post(proxy::handle_embeddings))
        .route("/v1/audio/speech", post(proxy::handle_audio_speech))
        .route("/v1/audio/voices", get(proxy::handle_list_voices))
        .route("/v1/voices", get(proxy::handle_list_voices))
        .route(
            "/v1/images/generations",
            post(proxy::handle_images_generations),
        )
        .route(
            "/v1/videos/generations",
            post(proxy::handle_videos_generations),
        )
        .route(
            "/v1/videos/generations/{id}",
            get(proxy::handle_videos_status),
        )
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
        // Inference routes allow permissive CORS for browser harnesses; admin routes stay same-origin
        .layer(CorsLayer::permissive());

    // The console, its auth endpoints, and `/metrics` accept small JSON bodies only.
    let console_routes = Router::new()
        .route("/", get(admin_api::serve_index))
        .route("/api/auth/login", post(admin_api::handle_login))
        .route("/api/auth/logout", post(admin_api::handle_logout))
        .route("/api/auth/me", get(admin_api::handle_me))
        .route("/api/auth/password", post(admin_api::handle_change_password))
        .route("/api/admin/status", get(admin_api::handle_status))
        .route(
            "/api/admin/backends",
            get(admin_api::handle_list_backends).post(admin_api::handle_upsert_backend),
        )
        .route("/api/admin/backends/{id}", delete(admin_api::handle_delete_backend))
        .route("/api/admin/poll", post(admin_api::handle_poll_now))
        .route(
            "/api/admin/aliases",
            get(admin_api::handle_list_aliases).post(admin_api::handle_upsert_alias),
        )
        .route("/api/admin/aliases/{id}", delete(admin_api::handle_delete_alias))
        .route(
            "/api/admin/voice-aliases",
            get(admin_api::handle_list_voice_aliases).post(admin_api::handle_upsert_voice_alias),
        )
        .route(
            "/api/admin/voice-aliases/{id}",
            delete(admin_api::handle_delete_voice_alias),
        )
        .route(
            "/api/admin/clients",
            get(admin_api::handle_list_clients).post(admin_api::handle_upsert_client),
        )
        .route("/api/admin/clients/{id}", delete(admin_api::handle_delete_client))
        .route(
            "/api/admin/exposures",
            get(admin_api::handle_list_exposures).post(admin_api::handle_upsert_exposure),
        )
        .route("/api/admin/exposures/{id}", delete(admin_api::handle_delete_exposure))
        .route(
            "/api/admin/keys",
            get(admin_api::handle_list_keys).post(admin_api::handle_create_key),
        )
        .route("/api/admin/keys/{id}", delete(admin_api::handle_revoke_key))
        .route(
            "/api/admin/settings",
            get(admin_api::handle_get_settings).post(admin_api::handle_set_settings),
        )
        .route("/api/admin/owu", post(admin_api::handle_set_owu))
        .route("/api/admin/owu/sync", post(admin_api::handle_owu_sync_now))
        .route("/api/admin/flush", post(admin_api::handle_flush_now))
        .route("/api/admin/logs", get(admin_api::handle_get_logs))
        .route("/api/admin/logs/{request_id}/body", get(admin_api::handle_get_body))
        .route("/api/admin/inspector/stream", get(admin_api::handle_inspector_stream))
        .route("/metrics", get(admin_api::handle_metrics))
        .layer(DefaultBodyLimit::max(4 * 1024 * 1024));

    Router::new()
        .merge(heavy_inference_routes)
        .merge(inference_routes)
        .merge(console_routes)
        .with_state(state)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
mod router_tests {
    use crate::testutil::*;
    use axum::http::StatusCode;
    use serde_json::json;

    #[tokio::test]
    async fn models_fail_closed_and_a_client_key_sees_its_exposure() {
        let env = TestEnv::new().await;
        let (status, _) = status_of(env.state.clone(), get_req("/v1/models", None)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, text) = status_of(
            env.state.clone(),
            get_req("/v1/models", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(text.contains("\"object\":\"list\""), "{text}");
        assert!(text.contains("alpha"), "{text}");
    }

    /// `GET /v1/models` and the router must resolve a duplicate upstream id to the same backend.
    #[tokio::test]
    async fn listing_and_routing_pick_the_same_backend() {
        let env = TestEnv::new().await;
        // Second backend for the same upstream id. Its discovery row is written first, so a
        // first-match list scan would pick it even though it is unhealthy.
        let second = env
            .db
            .upsert_backend(
                None,
                "mock-b".to_string(),
                "llamacpp".to_string(),
                env.mock.base_url.clone(),
                None,
                false,
                true,
                vec![],
            )
            .unwrap();
        env.db
            .update_backend_health_no_reload(&second.id, false, Some("down"));
        env.db
            .update_backend_health_no_reload(&env.backend_id, true, None);
        let row = |backend_id: &str| crate::db::DiscoveredModel {
            backend_id: backend_id.to_string(),
            upstream_id: "alpha".to_string(),
            modality: "text".to_string(),
            context_length: Some(4096),
            max_output_tokens: None,
            raw_meta: json!({}),
            updated_at: String::new(),
        };
        env.db
            .replace_discovered_models_no_reload(&second.id, &[row(&second.id)]);
        env.db
            .replace_discovered_models_no_reload(&env.backend_id, &[row(&env.backend_id)]);
        env.db.reload_snapshot().unwrap();

        let open = env.add_client("listing", false);
        env.add_exposure(&open.id, "alpha", None, None);
        let key = env.new_client_key("listing-key", &open.id);

        let (status, text) = status_of(env.state.clone(), get_req("/v1/models", Some(&key))).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let listed: serde_json::Value = serde_json::from_str(&text).unwrap();
        let entry = listed["data"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["id"] == "alpha")
            .expect("alpha is listed");
        assert_eq!(entry["owned_by"], "mock-a", "{text}");

        let snap = env.db.snapshot();
        let (routed, _) =
            crate::proxy::find_discovered_for_upstream(&snap, "alpha").expect("alpha routes");
        assert_eq!(routed.name, entry["owned_by"].as_str().unwrap());

        let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
        let (status, _) = status_of(
            env.state.clone(),
            post_json("/v1/chat/completions", Some(&key), body),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(env.mock.last_body_json()["model"], "alpha");
    }

    #[tokio::test]
    async fn chat_completion_proxies_to_the_backend_and_records_one_row() {
        let env = TestEnv::new().await;
        let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
        let (status, text) = status_of(
            env.state.clone(),
            post_json("/v1/chat/completions", Some(&env.client_key), body),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(text.contains("cmpl-test"), "{text}");
        assert_eq!(env.mock.last_path(), "/v1/chat/completions");
        assert_eq!(env.mock.last_body_json()["model"], "alpha");

        let rows = env.recorded_requests(10);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, 200);
        assert_eq!(rows[0].endpoint, "/v1/chat/completions");
    }

    #[tokio::test]
    async fn unknown_model_is_rejected_for_a_restricted_client() {
        let env = TestEnv::new().await;
        let body = json!({"model": "beta", "messages": [{"role": "user", "content": "hi"}]});
        let (status, text) = status_of(
            env.state.clone(),
            post_json("/v1/chat/completions", Some(&env.client_key), body),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
    }

    #[tokio::test]
    async fn non_stream_row_stores_backend_uuid_and_no_ttft() {
        let env = TestEnv::new().await;
        let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
        let (status, _) = status_of(
            env.state.clone(),
            post_json("/v1/chat/completions", Some(&env.client_key), body),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let rows = env.recorded_requests(10);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].backend_id, env.backend_id);
        assert_eq!(rows[0].backend_name, "mock-a");
        assert_eq!(rows[0].ttft_ms, None);
        assert!(!rows[0].stream);
    }

    #[tokio::test]
    async fn rejected_calls_still_write_one_telemetry_row() {
        let env = TestEnv::new().await;

        let (status, _) = status_of(
            env.state.clone(),
            post_json(
                "/v1/chat/completions",
                Some(&env.client_key),
                json!({"messages": []}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, _) = status_of(
            env.state.clone(),
            get_req("/v1/videos/generations/bad..id", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let rows = env.recorded_requests(10);
        assert_eq!(rows.len(), 2, "both rejects must be recorded");
        assert!(rows.iter().all(|r| r.status == 400));
        assert!(rows
            .iter()
            .any(|r| r.requested_model == "<missing_model>"));
        assert!(rows.iter().all(|r| r.backend_id == "unrouted"));
    }

    /// A known job on a disabled backend answers 503. An unknown id answers 404. A malformed id
    /// answers 400. Each reject writes exactly one telemetry row.
    #[tokio::test]
    async fn video_job_status_maps_errors() {
        let env = TestEnv::new().await;
        env.db
            .record_video_job("vid-down", &env.backend_id, &env.client_id)
            .unwrap();
        env.db
            .upsert_backend(
                Some(env.backend_id.clone()),
                "mock-a".to_string(),
                "llamacpp".to_string(),
                env.mock.base_url.clone(),
                None,
                false,
                false,
                vec![],
            )
            .unwrap();

        let (status, _) = status_of(
            env.state.clone(),
            get_req("/v1/videos/generations/vid-down", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

        let (status, _) = status_of(
            env.state.clone(),
            get_req("/v1/videos/generations/vid-never", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, _) = status_of(
            env.state.clone(),
            // Percent-decodes to "a\u{E}b"; the control byte makes it malformed.
            get_req("/v1/videos/generations/a%0Eb", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let rows = env.recorded_requests(10);
        let vid_rows: Vec<_> = rows
            .iter()
            .filter(|r| r.endpoint == "/v1/videos/generations/{id}")
            .collect();
        assert_eq!(vid_rows.len(), 3, "each reject writes one row");
        assert!(vid_rows.iter().any(|r| r.status == 503));
        assert!(vid_rows.iter().any(|r| r.status == 404));
        assert!(vid_rows.iter().any(|r| r.status == 400));
    }

    /// `pre_forward` runs after routing and the parameter merge, and the payload it returns is
    /// forwarded unchanged.
    #[tokio::test]
    async fn pre_forward_sees_final_params_and_wins() {
        struct SpyInterceptor {
            seen: std::sync::Mutex<Option<serde_json::Value>>,
        }
        #[async_trait::async_trait]
        impl crate::traits::TrafficInterceptor for SpyInterceptor {
            fn needs_body(&self) -> bool {
                true
            }
            async fn pre_forward(
                &self,
                _ctx: &crate::traits::RouteRequestContext,
                _decision: &crate::traits::RouteDecision,
                body: Option<&serde_json::Value>,
            ) -> crate::traits::InterceptAction {
                *self.seen.lock().unwrap() = body.cloned();
                let mut modified = body.cloned().unwrap_or_else(|| json!({}));
                modified["temperature"] = json!(0.11);
                crate::traits::InterceptAction::Allow(Some(modified))
            }
        }

        let env = TestEnv::new().await;
        let owner = env.add_client("merged", false);
        env.db
            .upsert_client_exposure(crate::db::ClientModelExposure {
                id: String::new(),
                client_id: owner.id.clone(),
                model_name: "alpha".to_string(),
                backend_id: Some(env.backend_id.clone()),
                upstream_model: Some("alpha".to_string()),
                input_modalities: vec!["text".to_string()],
                output_modalities: vec!["text".to_string()],
                supported_parameters: vec![],
                context_override: Some(4096),
                param_overrides: json!({"max_tokens": 77}),
                enabled: true,
            })
            .unwrap();
        let key = env.new_client_key("merged-key", &owner.id);

        let spy = std::sync::Arc::new(SpyInterceptor {
            seen: std::sync::Mutex::new(None),
        });
        let state = env.state_with_interceptor(spy.clone());

        let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
        let (status, _) =
            status_of(state, post_json("/v1/chat/completions", Some(&key), body)).await;
        assert_eq!(status, StatusCode::OK);

        let seen = spy.seen.lock().unwrap().clone().expect("payload seen");
        assert_eq!(seen["model"], "alpha", "sees the routed model");
        assert_eq!(seen["max_tokens"], 77, "sees the merged defaults");

        let sent = env.mock.last_body_json();
        assert_eq!(sent["temperature"], 0.11, "the returned payload wins");
        assert_eq!(sent["max_tokens"], 77);
    }

    #[tokio::test]
    async fn metrics_render_the_backend_name_and_carry_no_secrets() {
        let mut env = TestEnv::new().await;
        env.set_metrics_token(Some("prom-secret".to_string()));
        let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
        status_of(
            env.state.clone(),
            post_json("/v1/chat/completions", Some(&env.client_key), body),
        )
        .await;

        let (status, text) = status_of(env.state.clone(), get_req("/metrics", Some("prom-secret")))
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(text.contains("uem_requests_total{client=\"restricted\",backend=\"mock-a\",model=\"alpha\""));
        assert!(text.contains("uem_request_duration_ms_count{client=\"restricted\",backend=\"mock-a\",model=\"alpha\"}"));
        assert!(!text.contains("uem_ttft_ms_count{"));
        assert!(!text.contains(&env.client_key));
    }

    /// `GET /v1/audio/voices` shows only voices the caller can use on `/v1/audio/speech`.
    #[tokio::test]
    async fn voice_listing_shows_only_voices_the_caller_can_use() {
        let env = TestEnv::new().await;
        let tts = env
            .db
            .upsert_backend(
                None,
                "tts-a".to_string(),
                "tts".to_string(),
                "http://127.0.0.1:9".to_string(),
                None,
                false,
                true,
                vec![],
            )
            .unwrap();
        env.add_voice_alias("narrator", &tts.id, Some("kokoro-v1"), "af_heart");
        env.add_voice_alias("choir", &tts.id, Some("kokoro-v2"), "bf_mid");

        // The admin profile reaches every voice on an enabled TTS backend.
        let (status, text) = status_of(
            env.state.clone(),
            get_req("/v1/audio/voices", Some(&env.admin_key)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(text.contains("narrator"), "{text}");

        // The restricted client has no exposure on that backend, so it sees neither alias.
        let (status, text) = status_of(
            env.state.clone(),
            get_req("/v1/audio/voices", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(!text.contains("narrator"), "{text}");
        assert!(!text.contains("choir"), "{text}");

        // One exposure that reaches the backend and the pinned model shows that voice only.
        env.add_exposure(&env.client_id, "tts-a", Some(&tts.id), Some("kokoro-v1"));
        let (status, text) = status_of(
            env.state.clone(),
            get_req("/v1/audio/voices", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(text.contains("narrator"), "{text}");
        assert!(!text.contains("choir"), "{text}");
    }

    /// The shutdown drain returns as soon as the last stream ends, and reports a timeout while a
    /// stream is still open.
    #[tokio::test]
    async fn drain_reports_active_streams() {
        let env = TestEnv::new().await;
        let budget = std::time::Duration::from_millis(50);
        let open = || env.state.inflight_streams.load(std::sync::atomic::Ordering::Acquire);

        assert!(crate::wait_for_streams(&env.state, budget).await);

        let guard = crate::proxy::StreamGuard::new(&env.state);
        assert_eq!(open(), 1);
        assert!(
            !crate::wait_for_streams(&env.state, budget).await,
            "drain finished while a stream was still open"
        );

        drop(guard);
        assert_eq!(open(), 0);
        assert!(crate::wait_for_streams(&env.state, budget).await);
    }

    /// A client that hangs up stops the upstream read and records 499, not a clean result row.
    #[tokio::test]
    async fn client_disconnect_cancels_the_pump_and_records_499() {
        let env = TestEnv::new().await;
        env.mock.set_body(MockBody::Quiet);
        let body = json!({
            "model": "alpha",
            "stream": true,
            "messages": [{"role": "user", "content": "hi"}]
        });
        let res = send(
            env.state.clone(),
            post_json("/v1/chat/completions", Some(&env.client_key), body),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        drop(res);

        let seen = wait_until(
            || {
                env.recorded_requests(10).iter().any(|r| {
                    r.status == 499 && r.error.as_deref() == Some("client_disconnected")
                })
            },
            3_000,
        )
        .await;
        assert!(seen, "no 499 client_disconnected row recorded");
        assert!(env.mock.was_cancelled(), "the upstream read kept running");
    }

    /// A client key is a valid credential, but not an admin credential.
    #[tokio::test]
    async fn client_keys_cannot_use_admin_routes() {
        let env = TestEnv::new().await;
        let (status, _) = status_of(
            env.state.clone(),
            get_req("/api/admin/status", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);

        let (status, _) =
            status_of(env.state.clone(), get_req("/api/admin/status", Some(&env.admin_key))).await;
        assert_eq!(status, StatusCode::OK);

        let (status, _) = status_of(
            env.state.clone(),
            get_req("/api/admin/status", Some("not-a-real-key")),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    /// The 128 MiB body limit covers only the two file-upload routes. Every other inference
    /// route keeps 16 MiB and the console keeps 4 MiB.
    #[tokio::test]
    async fn body_limits_are_scoped() {
        let env = TestEnv::new().await;
        let big = vec![b'x'; 17 * 1024 * 1024];

        let (status, _) = status_of(
            env.state.clone(),
            post_bytes(
                "/v1/chat/completions",
                Some(&env.client_key),
                "application/json",
                big.clone(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

        let (status, _) = status_of(
            env.state.clone(),
            post_bytes(
                "/api/admin/settings",
                Some(&env.admin_key),
                "application/json",
                big.clone(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

        // The same body passes the 128 MiB upload limit. It is not a multipart form, so the
        // handler answers 400 only after the limit check let the body through.
        let (status, text) = status_of(
            env.state.clone(),
            post_bytes(
                "/v1/audio/transcriptions",
                Some(&env.client_key),
                "multipart/form-data; boundary=x",
                big,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    }

    /// `/metrics` answers 404 while `UEM_METRICS_TOKEN` is unset. With a token set, an
    /// unauthenticated caller answers 401.
    #[tokio::test]
    async fn metrics_requires_token() {
        let env = TestEnv::new().await;
        for token in [None, Some("anything")] {
            let (status, _) = status_of(env.state.clone(), get_req("/metrics", token)).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
        }

        let mut env = TestEnv::new().await;
        env.set_metrics_token(Some("prom-secret".to_string()));
        let (status, _) = status_of(env.state.clone(), get_req("/metrics", None)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, _) = status_of(env.state.clone(), get_req("/metrics", Some("wrong"))).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        let (status, text) =
            status_of(env.state.clone(), get_req("/metrics", Some("prom-secret"))).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert!(text.contains("uem_"), "{text}");
    }

    /// Login accepts three attempts per address and username in one window, then answers 429.
    /// A second username keeps its own window.
    #[tokio::test]
    async fn login_rate_limit_blocks_the_next_attempt() {
        let env = TestEnv::new().await;
        let attempt = |username: &'static str| {
            post_json(
                "/api/auth/login",
                None,
                json!({"username": username, "password": "wrong-password"}),
            )
        };

        for i in 1..=3 {
            let (status, _) = status_of(env.state.clone(), attempt("admin")).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "attempt {i}");
        }
        let res = send(env.state.clone(), attempt("admin")).await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        let wait = header_value(&res, "retry-after").expect("retry-after header");
        let secs: u64 = wait.parse().expect("retry-after must be a number");
        assert!((1..=60).contains(&secs), "retry-after = {wait}");

        let (status, _) = status_of(env.state.clone(), attempt("other")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    /// Video status polls stream through `spawn_stream_pump` for zero-copy forwarding, but must
    /// not record `ttft_ms` or mark `stream = true`.
    #[tokio::test]
    async fn video_status_poll_records_no_ttft_and_stream_false() {
        let env = TestEnv::new().await;
        env.db
            .record_video_job("job-ttft-check", &env.backend_id, &env.client_id)
            .unwrap();
        env.mock
            .set_body(MockBody::Json(json!({"id": "job-ttft-check", "status": "completed"}).to_string()));

        let (status, text) = status_of(
            env.state.clone(),
            get_req("/v1/videos/generations/job-ttft-check", Some(&env.client_key)),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{text}");

        assert!(crate::wait_for_streams(&env.state, std::time::Duration::from_secs(2)).await);
        let rows = env.recorded_requests(10);
        let row = rows
            .iter()
            .find(|r| r.endpoint == "/v1/videos/generations/{id}")
            .expect("video status telemetry row");
        assert!(!row.stream, "video status poll should log stream=false");
        assert_eq!(row.ttft_ms, None, "video status poll should not record ttft_ms");
    }
}
