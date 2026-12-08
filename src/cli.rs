use crate::tls::build_http_client;
use clap::Subcommand;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::path::Path;

#[derive(Subcommand, Debug)]
pub enum CtlCommand {
    /// Show UEM server status, storage paths, and counts
    Status,
    /// List backends and discovered models/voices
    Backends,
    /// Add or update a backend
    AddBackend {
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "llamacpp")]
        kind: String,
        #[arg(long)]
        url: String,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long, default_value_t = false)]
        clear_api_key: bool,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        enabled: bool,
        #[arg(long, value_delimiter = ',')]
        voices: Vec<String>,
    },
    /// Delete a backend by ID
    DeleteBackend { id: String },
    /// Trigger immediate discovery poll across all backends
    Poll,
    /// List model aliases
    Aliases,
    /// Add or update a model alias (text, audio, image, video)
    AddAlias {
        #[arg(long, default_value = "")]
        id: String,
        #[arg(long)]
        alias: String,
        #[arg(long)]
        backend_id: String,
        #[arg(long)]
        upstream_model: String,
        #[arg(long, default_value = "text")]
        modality: String,
        #[arg(long, value_delimiter = ',', default_values_t = vec!["text".to_string(), "image".to_string()])]
        input_modalities: Vec<String>,
        #[arg(long, value_delimiter = ',', default_values_t = vec!["text".to_string()])]
        output_modalities: Vec<String>,
        #[arg(long, value_delimiter = ',', default_values_t = vec!["temperature".to_string(), "top_p".to_string(), "max_tokens".to_string(), "stop".to_string(), "seed".to_string(), "tools".to_string(), "tool_choice".to_string()])]
        supported_parameters: Vec<String>,
        #[arg(long)]
        context_override: Option<i64>,
        #[arg(long, default_value = "{}")]
        default_params: String,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        enabled: bool,
    },
    /// Delete a model alias by ID
    DeleteAlias { id: String },
    /// List voice aliases
    Voices,
    /// Add or update a TTS voice alias
    AddVoice {
        #[arg(long, default_value = "")]
        id: String,
        #[arg(long)]
        alias: String,
        #[arg(long)]
        backend_id: String,
        #[arg(long)]
        upstream_voice: String,
        #[arg(long)]
        upstream_model: Option<String>,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        enabled: bool,
    },
    /// Delete a voice alias by ID
    DeleteVoice { id: String },
    /// List client profiles and model exposures
    Clients,
    /// Create or update a client profile
    AddClient {
        #[arg(long, default_value = "")]
        id: String,
        #[arg(long)]
        name: String,
        #[arg(long)]
        description: Option<String>,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        allow_all: bool,
        #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
        capture_bodies: bool,
        #[arg(long, default_value = "{}")]
        default_params: String,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        enabled: bool,
    },
    /// Delete a client profile by ID
    DeleteClient { id: String },
    /// List per-client model exposures
    Exposures {
        #[arg(long)]
        client_id: Option<String>,
    },
    /// Add or update a per-client model exposure & metadata enrichment
    AddExposure {
        #[arg(long, default_value = "")]
        id: String,
        #[arg(long)]
        client_id: String,
        #[arg(long)]
        model_name: String,
        #[arg(long)]
        backend_id: Option<String>,
        #[arg(long)]
        upstream_model: Option<String>,
        #[arg(long, value_delimiter = ',', default_values_t = vec!["text".to_string(), "image".to_string()])]
        input_modalities: Vec<String>,
        #[arg(long, value_delimiter = ',', default_values_t = vec!["text".to_string()])]
        output_modalities: Vec<String>,
        #[arg(long, value_delimiter = ',', default_values_t = vec!["temperature".to_string(), "top_p".to_string(), "max_tokens".to_string(), "stop".to_string(), "seed".to_string(), "tools".to_string(), "tool_choice".to_string()])]
        supported_parameters: Vec<String>,
        #[arg(long)]
        context_override: Option<i64>,
        #[arg(long, default_value = "{}")]
        param_overrides: String,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        enabled: bool,
    },
    /// Delete a client model exposure by ID
    DeleteExposure { id: String },
    /// List API keys
    Keys,
    /// Generate a new admin or client Bearer API key
    CreateKey {
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "client")]
        role: String,
        #[arg(long)]
        client_id: Option<String>,
    },
    /// Revoke an API key by ID
    RevokeKey { id: String },
    /// Configure Open WebUI sync settings
    SetOwu {
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        enabled: bool,
        #[arg(long)]
        base_url: String,
        #[arg(long, default_value = "")]
        api_key: String,
        #[arg(long, default_value_t = false)]
        clear_api_key: bool,
        #[arg(long)]
        client_id: Option<String>,
        #[arg(long, default_value_t = 1.0)]
        compact_ratio: f64,
        #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
        sync_capabilities: bool,
    },
    /// Trigger Open WebUI sync now
    SyncOwu,
    /// Show dynamic telemetry/poll settings and OWU config
    Settings,
    /// Update dynamic telemetry/poll settings
    SetSettings {
        #[arg(long, action = clap::ArgAction::Set)]
        global_capture_bodies: Option<bool>,
        #[arg(long)]
        flush_interval_minutes: Option<u64>,
        #[arg(long)]
        archive_after_days: Option<u64>,
        #[arg(long)]
        poll_interval_seconds: Option<u64>,
    },
    /// Flush /scratch telemetry to /logs and archive old logs now
    Flush,
    /// Show recent request and audit logs
    Logs {
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        client: Option<String>,
    },
    /// Fetch captured raw request/response body for a request_id
    Body { request_id: String },
    /// Stream live captured raw requests/responses via SSE (Ctrl-C to exit)
    Inspect,
    /// Toggle global raw body capture on or off
    Capture {
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: bool,
    },
    /// Change Web GUI admin password (rotates active sessions)
    ChangePassword {
        #[arg(long, default_value = "admin")]
        username: String,
        #[arg(long)]
        new_password: String,
    },
}

pub async fn run_ctl(
    base_url: &str,
    token: &str,
    ca_bundle: Option<&Path>,
    cmd: CtlCommand,
) -> Result<(), String> {
    let client = build_http_client(ca_bundle)?;
    let base = base_url.trim_end_matches('/');

    // Live SSE inspector stream handled separately
    if matches!(cmd, CtlCommand::Inspect) {
        let resp = client
            .get(format!("{base}/api/admin/inspector/stream"))
            .bearer_auth(token)
            .send()
            .await
            .map_err(|e| format!("SSE connect error: {e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(format!("server returned HTTP {status}: {txt}"));
        }
        eprintln!("Connected to live inspector stream (Ctrl-C to stop)...");
        let mut stream = resp.bytes_stream();
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.next().await {
            let bytes = chunk.map_err(|e| format!("stream error: {e}"))?;
            buf.extend_from_slice(&bytes);
            while let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                let raw_line: Vec<u8> = buf.drain(..=pos).collect();
                let line = String::from_utf8_lossy(&raw_line)
                    .trim_end_matches(['\r', '\n'])
                    .to_string();
                if let Some(data) = line.strip_prefix("data:") {
                    let payload = data.trim();
                    if let Ok(val) = serde_json::from_str::<Value>(payload) {
                        println!("{}", serde_json::to_string_pretty(&val).unwrap());
                    } else if !payload.is_empty() {
                        println!("{payload}");
                    }
                }
            }
        }
        return Ok(());
    }

    let get = |path: &str| {
        client
            .get(format!("{base}{path}"))
            .bearer_auth(token)
            .send()
    };
    let post = |path: &str, body: Value| {
        client
            .post(format!("{base}{path}"))
            .bearer_auth(token)
            .json(&body)
            .send()
    };
    let del = |path: &str| {
        client
            .delete(format!("{base}{path}"))
            .bearer_auth(token)
            .send()
    };

    let fetch_settings_json = || async {
        let cur_resp = get("/api/admin/settings")
            .await
            .map_err(|e| format!("request failed: {e}"))?;
        let status = cur_resp.status();
        let text = cur_resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!(
                "GET /api/admin/settings failed with HTTP {status}: {text}"
            ));
        }
        serde_json::from_str::<Value>(&text)
            .map_err(|e| format!("invalid settings JSON: {e}"))
    };

    let resp = match cmd {
        CtlCommand::Status => get("/api/admin/status").await,
        CtlCommand::Backends => get("/api/admin/backends").await,
        CtlCommand::AddBackend {
            id,
            name,
            kind,
            url,
            api_key,
            clear_api_key,
            enabled,
            voices,
        } => {
            post(
                "/api/admin/backends",
                json!({
                    "id": id,
                    "name": name,
                    "kind": kind,
                    "base_url": url,
                    "api_key": api_key,
                    "clear_api_key": clear_api_key,
                    "enabled": enabled,
                    "manual_voices": voices
                }),
            )
            .await
        }
        CtlCommand::DeleteBackend { id } => del(&format!("/api/admin/backends/{id}")).await,
        CtlCommand::Poll => post("/api/admin/poll", json!({})).await,
        CtlCommand::Aliases => get("/api/admin/aliases").await,
        CtlCommand::AddAlias {
            id,
            alias,
            backend_id,
            upstream_model,
            modality,
            input_modalities,
            output_modalities,
            supported_parameters,
            context_override,
            default_params,
            enabled,
        } => {
            let dp: Value = serde_json::from_str(&default_params)
                .map_err(|e| format!("invalid --default-params JSON: {e}"))?;
            post(
                "/api/admin/aliases",
                json!({
                    "id": id,
                    "alias_name": alias,
                    "backend_id": backend_id,
                    "upstream_model": upstream_model,
                    "modality": modality,
                    "default_params": dp,
                    "input_modalities": input_modalities,
                    "output_modalities": output_modalities,
                    "supported_parameters": supported_parameters,
                    "context_override": context_override,
                    "enabled": enabled
                }),
            )
            .await
        }
        CtlCommand::DeleteAlias { id } => del(&format!("/api/admin/aliases/{id}")).await,
        CtlCommand::Voices => get("/api/admin/voice-aliases").await,
        CtlCommand::AddVoice {
            id,
            alias,
            backend_id,
            upstream_voice,
            upstream_model,
            enabled,
        } => {
            post(
                "/api/admin/voice-aliases",
                json!({
                    "id": id,
                    "alias_name": alias,
                    "backend_id": backend_id,
                    "upstream_model": upstream_model,
                    "upstream_voice": upstream_voice,
                    "enabled": enabled
                }),
            )
            .await
        }
        CtlCommand::DeleteVoice { id } => del(&format!("/api/admin/voice-aliases/{id}")).await,
        CtlCommand::Clients => get("/api/admin/clients").await,
        CtlCommand::AddClient {
            id,
            name,
            description,
            allow_all,
            capture_bodies,
            default_params,
            enabled,
        } => {
            let dp: Value = serde_json::from_str(&default_params)
                .map_err(|e| format!("invalid --default-params JSON: {e}"))?;
            post(
                "/api/admin/clients",
                json!({
                    "id": id,
                    "name": name,
                    "description": description,
                    "allow_all_models": allow_all,
                    "capture_bodies": capture_bodies,
                    "default_params": dp,
                    "enabled": enabled,
                    "created_at": ""
                }),
            )
            .await
        }
        CtlCommand::DeleteClient { id } => del(&format!("/api/admin/clients/{id}")).await,
        CtlCommand::Exposures { client_id } => {
            let mut req = client
                .get(format!("{base}/api/admin/exposures"))
                .bearer_auth(token);
            if let Some(cid) = client_id {
                req = req.query(&[("client_id", cid)]);
            }
            req.send().await
        }
        CtlCommand::AddExposure {
            id,
            client_id,
            model_name,
            backend_id,
            upstream_model,
            input_modalities,
            output_modalities,
            supported_parameters,
            context_override,
            param_overrides,
            enabled,
        } => {
            let po: Value = serde_json::from_str(&param_overrides)
                .map_err(|e| format!("invalid --param-overrides JSON: {e}"))?;
            post(
                "/api/admin/exposures",
                json!({
                    "id": id,
                    "client_id": client_id,
                    "model_name": model_name,
                    "backend_id": backend_id,
                    "upstream_model": upstream_model,
                    "input_modalities": input_modalities,
                    "output_modalities": output_modalities,
                    "supported_parameters": supported_parameters,
                    "context_override": context_override,
                    "param_overrides": po,
                    "enabled": enabled
                }),
            )
            .await
        }
        CtlCommand::DeleteExposure { id } => del(&format!("/api/admin/exposures/{id}")).await,
        CtlCommand::Keys => get("/api/admin/keys").await,
        CtlCommand::CreateKey {
            name,
            role,
            client_id,
        } => {
            post(
                "/api/admin/keys",
                json!({ "name": name, "role": role, "client_id": client_id }),
            )
            .await
        }
        CtlCommand::RevokeKey { id } => del(&format!("/api/admin/keys/{id}")).await,
        CtlCommand::SetOwu {
            enabled,
            base_url,
            api_key,
            clear_api_key,
            client_id,
            compact_ratio,
            sync_capabilities,
        } => {
            post(
                "/api/admin/owu",
                json!({
                    "enabled": enabled,
                    "base_url": base_url,
                    "api_key": api_key,
                    "clear_api_key": clear_api_key,
                    "client_id": client_id,
                    "compact_ratio": compact_ratio,
                    "sync_capabilities": sync_capabilities
                }),
            )
            .await
        }
        CtlCommand::SyncOwu => post("/api/admin/owu/sync", json!({})).await,
        CtlCommand::Settings => get("/api/admin/settings").await,
        CtlCommand::SetSettings {
            global_capture_bodies,
            flush_interval_minutes,
            archive_after_days,
            poll_interval_seconds,
        } => {
            let mut v = fetch_settings_json().await?;
            let mut s = v["settings"].take();
            if let Some(b) = global_capture_bodies {
                s["global_capture_bodies"] = json!(b);
            }
            if let Some(m) = flush_interval_minutes {
                s["flush_interval_minutes"] = json!(m);
            }
            if let Some(d) = archive_after_days {
                s["archive_after_days"] = json!(d);
            }
            if let Some(p) = poll_interval_seconds {
                s["poll_interval_seconds"] = json!(p);
            }
            post("/api/admin/settings", s).await
        }
        CtlCommand::Flush => post("/api/admin/flush", json!({})).await,
        CtlCommand::Logs { limit, client: cl } => {
            let mut req = client
                .get(format!("{base}/api/admin/logs"))
                .bearer_auth(token)
                .query(&[("limit", limit.to_string())]);
            if let Some(c) = cl {
                req = req.query(&[("client", c)]);
            }
            req.send().await
        }
        CtlCommand::Body { request_id } => {
            get(&format!("/api/admin/logs/{request_id}/body")).await
        }
        CtlCommand::Inspect => unreachable!(),
        CtlCommand::Capture { enabled } => {
            let mut v = fetch_settings_json().await?;
            let mut s = v["settings"].take();
            s["global_capture_bodies"] = json!(enabled);
            post("/api/admin/settings", s).await
        }
        CtlCommand::ChangePassword {
            username,
            new_password,
        } => {
            post(
                "/api/auth/password",
                json!({ "username": username, "new_password": new_password }),
            )
            .await
        }
    }
    .map_err(|e| format!("HTTP error: {e}"))?;

    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if let Ok(val) = serde_json::from_str::<Value>(&text) {
        println!("{}", serde_json::to_string_pretty(&val).unwrap());
    } else {
        println!("{text}");
    }
    if !status.is_success() {
        return Err(format!("server returned HTTP {status}"));
    }
    Ok(())
}
