mod admin_api;
mod auth;
mod cli;
mod config;
mod db;
mod defaults;
mod discovery;
mod modules;
mod owu;
mod storage;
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

    let telemetry = telemetry::TelemetryStore::open_disabled(
        cfg.scratch_max_bodies,
        cfg.scratch_max_body_bytes,
    )?;
    let storage_cfg = db.get_logging_storage_config();
    if storage_cfg.logging_enabled && storage_cfg.both_verified() {
        let mount_map = cfg.smb_mount_map();
        match (
            storage::resolve_network_path(
                &storage_cfg.scratch_path,
                &mount_map,
                cfg.allow_local_storage_for_tests,
            ),
            storage::resolve_network_path(
                &storage_cfg.log_path,
                &mount_map,
                cfg.allow_local_storage_for_tests,
            ),
        ) {
            (Ok(sr), Ok(lr)) => {
                let archive_dir = lr.resolved_path.join("archive");
                if let Err(e) = telemetry.configure_storage(
                    &sr.resolved_path,
                    &lr.resolved_path,
                    &archive_dir,
                    sr.is_network_fs,
                ) {
                    tracing::warn!(error = %e, "saved logging storage could not be opened on boot; logging paused");
                } else {
                    tracing::info!(
                        scratch = %sr.resolved_path.display(),
                        logs = %lr.resolved_path.display(),
                        "restored verified logging storage on boot"
                    );
                }
            }
            (Err(e), _) | (_, Err(e)) => {
                tracing::warn!(error = %e, "saved logging storage mount unavailable on boot; logging paused");
            }
        }
    }
    let modules = modules::ModuleStore::new(cfg.modules_dir.clone());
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
        modules: modules.clone(),
        http: http.clone(),
        router,
        interceptor,
        settings_notify: settings_notify.clone(),
        storage_lock: Arc::new(tokio::sync::Mutex::new(())),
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

    spawn_background_tasks(&state);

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
    match tokio::task::spawn_blocking(move || -> Result<Option<telemetry::FlushReport>, String> {
        db_final.flush_key_last_used();
        if !tel_final.is_logging_enabled() {
            return Ok(None);
        }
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
        Ok(Some(total))
    })
    .await
    {
        Ok(Ok(Some(rep))) => tracing::info!(
            flushed_requests = rep.flushed_requests,
            flushed_audits = rep.flushed_audits,
            archived_files = rep.archived_files,
            truncated = rep.truncated,
            "shutdown flush complete"
        ),
        Ok(Ok(None)) => tracing::info!("logging disabled; skipping shutdown scratch flush"),
        Ok(Err(e)) => tracing::error!(error = %e, "shutdown flush failed"),
        Err(e) => tracing::error!(error = %e, "shutdown flush task join error"),
    }

    serve_res
}

fn spawn_background_tasks(state: &Arc<proxy::AppState>) {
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
        let db_bg = state.db.clone();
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
                        if !tel.is_logging_enabled() {
                            last_flush = tokio::time::Instant::now();
                            continue;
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
        .route("/assets/style.css", get(admin_api::serve_style_css))
        .route("/assets/app.js", get(admin_api::serve_app_js))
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
        .route("/api/admin/modules", get(admin_api::handle_list_modules))
        .route("/api/admin/modules/refresh", post(admin_api::handle_refresh_modules))
        .route(
            "/api/admin/modules/{id}/settings",
            post(admin_api::handle_save_module_settings),
        )
        .route(
            "/api/admin/storage",
            get(admin_api::handle_get_storage).post(admin_api::handle_set_storage),
        )
        .route("/api/admin/storage/test", post(admin_api::handle_test_storage))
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
mod router_tests;
