mod admin_api;
mod auth;
mod cli;
mod config;
mod db;
mod discovery;
mod owu;
mod proxy;
mod telemetry;
mod tls;
mod traits;

use axum::{
    extract::DefaultBodyLimit,
    routing::{delete, get, post},
    Router,
};
use clap::{Parser, Subcommand};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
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
        #[command(subcommand)]
        cmd: cli::CtlCommand,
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
        TopCommand::Ctl { url, token, cmd } => {
            if let Err(e) = cli::run_ctl(&url, &token, cmd).await {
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
    cfg.ensure_dirs().map_err(|e| format!("create dirs: {e}"))?;

    let db_path = cfg.data_dir.join("config.db");
    let db = db::ConfigDb::open(&db_path)?;
    let (gen_pw, gen_admin_key) = db.ensure_bootstrap(
        &cfg.admin_username,
        cfg.admin_password.as_deref(),
        cfg.flush_interval_minutes,
        cfg.archive_after_days,
        cfg.poll_interval_seconds,
    )?;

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

    let telemetry = telemetry::TelemetryStore::open(
        &cfg.scratch_dir,
        &cfg.log_dir,
        &cfg.archive_dir,
        cfg.scratch_max_bodies,
    )?;
    let http = tls::build_http_client(cfg.custom_ca_bundle.as_deref())?;
    let router: Arc<dyn traits::RouteResolver> =
        Arc::new(proxy::DeterministicRouteResolver { db: db.clone() });
    let interceptor: Arc<dyn traits::TrafficInterceptor> = Arc::new(traits::NoopInterceptor);

    let state = Arc::new(proxy::AppState {
        config: cfg.clone(),
        db: db.clone(),
        telemetry: telemetry.clone(),
        http: http.clone(),
        router,
        interceptor,
    });

    // Background discovery + Open WebUI sync poller
    {
        let st = state.clone();
        tokio::spawn(async move {
            loop {
                let changed = discovery::poll_all_backends(&st.http, &st.db, &st.telemetry).await;
                if changed && st.db.get_owu_config().enabled {
                    if let Err(e) = owu::sync_open_webui(&st.http, &st.db, &st.telemetry, "auto").await {
                        tracing::warn!(error = %e, "auto OWU sync failed");
                    }
                }
                let secs = st.db.get_dynamic_settings().poll_interval_seconds.max(5);
                tokio::time::sleep(Duration::from_secs(secs)).await;
            }
        });
    }

    // Background scratch -> log_dir flush + 30-day archive rotator
    {
        let st = state.clone();
        tokio::spawn(async move {
            loop {
                let ds = st.db.get_dynamic_settings();
                let mins = ds.flush_interval_minutes.max(1);
                tokio::time::sleep(Duration::from_secs(mins * 60)).await;
                match st.telemetry.flush_and_archive(ds.archive_after_days) {
                    Ok(rep) => {
                        tracing::info!(
                            flushed_requests = rep.flushed_requests,
                            flushed_audits = rep.flushed_audits,
                            archived_files = rep.archived_files,
                            "periodic scratch flush complete"
                        );
                    }
                    Err(e) => tracing::error!(error = %e, "periodic scratch flush failed"),
                }
            }
        });
    }

    let app = Router::new()
        // Web GUI
        .route("/", get(admin_api::serve_index))
        // Auth
        .route("/api/auth/login", post(admin_api::handle_login))
        .route("/api/auth/logout", post(admin_api::handle_logout))
        .route("/api/auth/me", get(admin_api::handle_me))
        .route("/api/auth/password", post(admin_api::handle_change_password))
        // Admin REST API (100% parity with Web GUI and `uem ctl`)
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
        .route("/api/admin/exposures", post(admin_api::handle_upsert_exposure))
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
        // Prometheus metrics
        .route("/metrics", get(admin_api::handle_metrics))
        // Unified OpenAI-compatible inference endpoints (text, audio, image, video)
        .route("/v1/models", get(proxy::handle_list_models))
        .route("/v1/chat/completions", post(proxy::handle_chat_completions))
        .route("/v1/completions", post(proxy::handle_completions))
        .route("/v1/embeddings", post(proxy::handle_embeddings))
        .route("/v1/audio/speech", post(proxy::handle_audio_speech))
        .route("/v1/audio/transcriptions", post(proxy::handle_audio_transcriptions))
        .route("/v1/audio/voices", get(proxy::handle_list_voices))
        .route("/v1/voices", get(proxy::handle_list_voices))
        .route("/v1/images/generations", post(proxy::handle_images_generations))
        .route("/v1/images/edits", post(proxy::handle_images_edits))
        .route("/v1/videos/generations", post(proxy::handle_videos_generations))
        .route("/v1/videos/generations/{id}", get(proxy::handle_videos_status))
        .layer(DefaultBodyLimit::max(128 * 1024 * 1024)) // 128 MB for audio/image uploads
        .layer(CorsLayer::permissive())
        .with_state(state.clone());

    let addr: SocketAddr = cfg
        .listen_addr
        .parse()
        .map_err(|e| format!("invalid listen_addr '{}': {e}", cfg.listen_addr))?;

    // Flush scratch logs on SIGTERM / Ctrl+C
    let shutdown_state = state.clone();
    let handle = axum_server::Handle::new();
    let shutdown_handle = handle.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        tracing::info!("shutdown signal received — flushing /scratch telemetry to disk");
        let ds = shutdown_state.db.get_dynamic_settings();
        if let Err(e) = shutdown_state
            .telemetry
            .flush_and_archive(ds.archive_after_days)
        {
            tracing::error!(error = %e, "shutdown flush failed");
        }
        shutdown_handle.graceful_shutdown(Some(Duration::from_secs(5)));
    });

    if let (Some(cert), Some(key)) = (&cfg.tls_cert_file, &cfg.tls_key_file) {
        tracing::info!(%addr, ?cert, "starting UEM with custom TLS");
        let tls_cfg = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
            .await
            .map_err(|e| format!("load TLS cert/key: {e}"))?;
        axum_server::bind_rustls(addr, tls_cfg)
            .handle(handle)
            .serve(app.into_make_service())
            .await
            .map_err(|e| format!("TLS server error: {e}"))?;
    } else {
        tracing::info!(%addr, "starting UEM HTTP gateway");
        axum_server::bind(addr)
            .handle(handle)
            .serve(app.into_make_service())
            .await
            .map_err(|e| format!("HTTP server error: {e}"))?;
    }

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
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
