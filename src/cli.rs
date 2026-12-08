use clap::Subcommand;
use reqwest::Client;
use serde_json::{json, Value};

#[derive(Subcommand, Debug)]
pub enum CtlCommand {
    /// Show UEM server status, storage paths, and counts
    Status,
    /// List backends and discovered models/voices
    Backends,
    /// Add or update a backend
    AddBackend {
        #[arg(long)]
        name: String,
        #[arg(long, default_value = "llamacpp")]
        kind: String,
        #[arg(long)]
        url: String,
        #[arg(long)]
        api_key: Option<String>,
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
        #[arg(long)]
        alias: String,
        #[arg(long)]
        backend_id: String,
        #[arg(long)]
        upstream_model: String,
        #[arg(long, default_value = "text")]
        modality: String,
        #[arg(long)]
        context_override: Option<i64>,
        #[arg(long, default_value = "{}")]
        default_params: String,
    },
    /// List voice aliases
    Voices,
    /// Add or update a TTS voice alias
    AddVoice {
        #[arg(long)]
        alias: String,
        #[arg(long)]
        backend_id: String,
        #[arg(long)]
        upstream_voice: String,
        #[arg(long)]
        upstream_model: Option<String>,
    },
    /// List client profiles and model exposures
    Clients,
    /// Create or update a client profile
    AddClient {
        #[arg(long)]
        name: String,
        #[arg(long)]
        allow_all: bool,
        #[arg(long)]
        capture_bodies: bool,
        #[arg(long, default_value = "{}")]
        default_params: String,
    },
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
    /// Trigger Open WebUI sync now
    SyncOwu,
    /// Flush /scratch telemetry to /logs and archive old logs now
    Flush,
    /// Show recent request and audit logs
    Logs {
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        client: Option<String>,
    },
    /// Toggle global raw body capture on or off
    Capture {
        #[arg(long)]
        enabled: bool,
    },
}

pub async fn run_ctl(base_url: &str, token: &str, cmd: CtlCommand) -> Result<(), String> {
    let client = Client::new();
    let base = base_url.trim_end_matches('/');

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

    let resp = match cmd {
        CtlCommand::Status => get("/api/admin/status").await,
        CtlCommand::Backends => get("/api/admin/backends").await,
        CtlCommand::AddBackend {
            name,
            kind,
            url,
            api_key,
            voices,
        } => {
            post(
                "/api/admin/backends",
                json!({
                    "name": name,
                    "kind": kind,
                    "base_url": url,
                    "api_key": api_key,
                    "enabled": true,
                    "manual_voices": voices
                }),
            )
            .await
        }
        CtlCommand::DeleteBackend { id } => del(&format!("/api/admin/backends/{id}")).await,
        CtlCommand::Poll => post("/api/admin/poll", json!({})).await,
        CtlCommand::Aliases => get("/api/admin/aliases").await,
        CtlCommand::AddAlias {
            alias,
            backend_id,
            upstream_model,
            modality,
            context_override,
            default_params,
        } => {
            let dp: Value = serde_json::from_str(&default_params)
                .map_err(|e| format!("invalid --default-params JSON: {e}"))?;
            post(
                "/api/admin/aliases",
                json!({
                    "id": "",
                    "alias_name": alias,
                    "backend_id": backend_id,
                    "upstream_model": upstream_model,
                    "modality": modality,
                    "default_params": dp,
                    "input_modalities": ["text", "image"],
                    "output_modalities": ["text"],
                    "supported_parameters": ["temperature", "top_p", "max_tokens", "stop", "seed", "tools", "tool_choice"],
                    "context_override": context_override,
                    "enabled": true
                }),
            )
            .await
        }
        CtlCommand::Voices => get("/api/admin/voice-aliases").await,
        CtlCommand::AddVoice {
            alias,
            backend_id,
            upstream_voice,
            upstream_model,
        } => {
            post(
                "/api/admin/voice-aliases",
                json!({
                    "id": "",
                    "alias_name": alias,
                    "backend_id": backend_id,
                    "upstream_model": upstream_model,
                    "upstream_voice": upstream_voice,
                    "enabled": true
                }),
            )
            .await
        }
        CtlCommand::Clients => get("/api/admin/clients").await,
        CtlCommand::AddClient {
            name,
            allow_all,
            capture_bodies,
            default_params,
        } => {
            let dp: Value = serde_json::from_str(&default_params)
                .map_err(|e| format!("invalid --default-params JSON: {e}"))?;
            post(
                "/api/admin/clients",
                json!({
                    "id": "",
                    "name": name,
                    "description": null,
                    "allow_all_models": allow_all,
                    "capture_bodies": capture_bodies,
                    "default_params": dp,
                    "enabled": true,
                    "created_at": ""
                }),
            )
            .await
        }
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
        CtlCommand::SyncOwu => post("/api/admin/owu/sync", json!({})).await,
        CtlCommand::Flush => post("/api/admin/flush", json!({})).await,
        CtlCommand::Logs { limit, client } => {
            let mut path = format!("/api/admin/logs?limit={limit}");
            if let Some(c) = client {
                path.push_str(&format!("&client={c}"));
            }
            get(&path).await
        }
        CtlCommand::Capture { enabled } => {
            let cur_resp = get("/api/admin/settings")
                .await
                .map_err(|e| format!("request failed: {e}"))?;
            let mut v: Value = cur_resp.json().await.map_err(|e| e.to_string())?;
            let mut s = v["settings"].take();
            s["global_capture_bodies"] = json!(enabled);
            post("/api/admin/settings", s).await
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
