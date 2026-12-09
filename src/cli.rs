use crate::tls::build_http_client;
use clap::Subcommand;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::path::Path;

/// Where a `ctl add-*` command finds the row it updates.
struct RowLookup {
    /// Collection endpoint to read first.
    path: &'static str,
    /// Key of the array inside that response.
    list_key: &'static str,
    /// Row field with the row id.
    id_field: &'static str,
    /// Row field with the unique name.
    name_field: &'static str,
    /// Extra row field that must match, for a composite key.
    extra_field: Option<&'static str>,
}

const BACKENDS: RowLookup = RowLookup {
    path: "/api/admin/backends",
    list_key: "backends",
    id_field: "id",
    name_field: "name",
    extra_field: None,
};
const ALIASES: RowLookup = RowLookup {
    path: "/api/admin/aliases",
    list_key: "aliases",
    id_field: "id",
    name_field: "alias_name",
    extra_field: None,
};
const VOICE_ALIASES: RowLookup = RowLookup {
    path: "/api/admin/voice-aliases",
    list_key: "voice_aliases",
    id_field: "id",
    name_field: "alias_name",
    extra_field: None,
};
const CLIENTS: RowLookup = RowLookup {
    path: "/api/admin/clients",
    list_key: "clients",
    id_field: "id",
    name_field: "name",
    extra_field: None,
};
const EXPOSURES: RowLookup = RowLookup {
    path: "/api/admin/exposures",
    list_key: "exposures",
    id_field: "id",
    name_field: "model_name",
    extra_field: Some("client_id"),
};
const KEYS: RowLookup = RowLookup {
    path: "/api/admin/keys",
    list_key: "keys",
    id_field: "id",
    name_field: "name",
    extra_field: Some("role"),
};

/// Reads a collection and returns the stored row: the `--id` match first, then the name match.
/// `extra_value` must match `RowLookup::extra_field` when that field is set.
async fn find_stored_row(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    lk: &RowLookup,
    id: &str,
    name: &str,
    extra_value: Option<&str>,
) -> Result<Option<Value>, String> {
    let resp = client
        .get(format!("{base}{}", lk.path))
        .bearer_auth(token)
        .send()
        .await
        .map_err(|e| format!("lookup of the stored row failed: {e}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("GET {} failed with HTTP {status}: {text}", lk.path));
    }
    let val: Value =
        serde_json::from_str(&text).map_err(|e| format!("invalid {} JSON: {e}", lk.path))?;
    let Some(rows) = val[lk.list_key].as_array() else {
        return Ok(None);
    };
    if !id.is_empty() {
        if let Some(row) = rows.iter().find(|r| r[lk.id_field].as_str() == Some(id)) {
            return Ok(Some(row.clone()));
        }
    }
    for row in rows {
        if row[lk.name_field].as_str() != Some(name) {
            continue;
        }
        match (lk.extra_field, extra_value) {
            (Some(field), Some(want)) => {
                if row[field].as_str() == Some(want) {
                    return Ok(Some(row.clone()));
                }
            }
            (None, _) => return Ok(Some(row.clone())),
            (Some(_), None) => {}
        }
    }
    Ok(None)
}

/// Writes only the flags the operator passed. Every other field keeps its stored value.
fn apply_flags(row: &mut Value, flags: &[(&str, Option<Value>)]) {
    for (field, value) in flags {
        if let Some(v) = value {
            row[*field] = v.clone();
        }
    }
}

/// Rejects a create that lacks a field the server cannot guess.
fn require_on_create(
    stored: Option<&Value>,
    field: &str,
    value: Option<&str>,
) -> Result<(), String> {
    if stored.is_none() && value.unwrap_or("").trim().is_empty() {
        return Err(format!("--{field} is required when the row does not exist yet"));
    }
    Ok(())
}

/// Defaults for a new backend.
fn new_backend_body(name: &str) -> Value {
    json!({
        "id": "", "name": name, "kind": "llamacpp", "base_url": "", "api_key": null,
        "clear_api_key": false, "enabled": true, "manual_voices": []
    })
}

/// Defaults for a new model alias.
fn new_alias_body(alias: &str) -> Value {
    json!({
        "id": "", "alias_name": alias, "backend_id": "", "upstream_model": "", "modality": "text",
        "default_params": {},
        "input_modalities": crate::defaults::default_input_modalities(),
        "output_modalities": crate::defaults::default_output_modalities(),
        "supported_parameters": crate::defaults::default_supported_parameters(),
        "context_override": null, "enabled": true
    })
}

/// Defaults for a new voice alias.
fn new_voice_body(alias: &str) -> Value {
    json!({
        "id": "", "alias_name": alias, "backend_id": "", "upstream_model": null,
        "upstream_voice": "", "enabled": true
    })
}

/// Defaults for a new client profile. A new profile reaches no model until an operator exposes one.
fn new_client_body(name: &str) -> Value {
    json!({
        "id": "", "name": name, "description": null, "allow_all_models": false,
        "capture_bodies": false, "default_params": {}, "enabled": true, "created_at": ""
    })
}

/// Defaults for a new client model exposure.
fn new_exposure_body(client_id: &str, model_name: &str) -> Value {
    json!({
        "id": "", "client_id": client_id, "model_name": model_name, "backend_id": null,
        "upstream_model": null,
        "input_modalities": crate::defaults::default_input_modalities(),
        "output_modalities": crate::defaults::default_output_modalities(),
        "supported_parameters": crate::defaults::default_supported_parameters(),
        "context_override": null, "param_overrides": {}, "enabled": true
    })
}

/// Parses an optional JSON flag.
fn parse_json_flag(flag: &str, raw: Option<&str>) -> Result<Option<Value>, String> {
    match raw {
        Some(text) => serde_json::from_str::<Value>(text)
            .map(Some)
            .map_err(|e| format!("invalid {flag} JSON: {e}")),
        None => Ok(None),
    }
}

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
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        url: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long, default_value_t = false)]
        clear_api_key: bool,
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: Option<bool>,
        #[arg(long, value_delimiter = ',')]
        voices: Option<Vec<String>>,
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
        backend_id: Option<String>,
        #[arg(long)]
        upstream_model: Option<String>,
        #[arg(long)]
        modality: Option<String>,
        #[arg(long, value_delimiter = ',')]
        input_modalities: Option<Vec<String>>,
        #[arg(long, value_delimiter = ',')]
        output_modalities: Option<Vec<String>>,
        #[arg(long, value_delimiter = ',')]
        supported_parameters: Option<Vec<String>>,
        #[arg(long)]
        context_override: Option<i64>,
        #[arg(long)]
        default_params: Option<String>,
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: Option<bool>,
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
        backend_id: Option<String>,
        #[arg(long)]
        upstream_voice: Option<String>,
        #[arg(long)]
        upstream_model: Option<String>,
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: Option<bool>,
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
        #[arg(long, action = clap::ArgAction::Set)]
        allow_all: Option<bool>,
        #[arg(long, action = clap::ArgAction::Set)]
        capture_bodies: Option<bool>,
        #[arg(long)]
        default_params: Option<String>,
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: Option<bool>,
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
        #[arg(long, value_delimiter = ',')]
        input_modalities: Option<Vec<String>>,
        #[arg(long, value_delimiter = ',')]
        output_modalities: Option<Vec<String>>,
        #[arg(long, value_delimiter = ',')]
        supported_parameters: Option<Vec<String>>,
        #[arg(long)]
        context_override: Option<i64>,
        #[arg(long)]
        param_overrides: Option<String>,
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: Option<bool>,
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
        /// Create the key even when one with the same name and role already exists
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Revoke an API key by ID
    RevokeKey { id: String },
    /// Configure Open WebUI sync settings
    SetOwu {
        #[arg(long, action = clap::ArgAction::Set)]
        enabled: Option<bool>,
        #[arg(long)]
        base_url: Option<String>,
        #[arg(long)]
        api_key: Option<String>,
        #[arg(long, default_value_t = false)]
        clear_api_key: bool,
        #[arg(long)]
        client_id: Option<String>,
        #[arg(long)]
        compact_ratio: Option<f64>,
        #[arg(long, action = clap::ArgAction::Set)]
        sync_capabilities: Option<bool>,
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
    let client = build_http_client(ca_bundle, None)?;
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
            // Read-modify-write: a rerun must not reset the fields the operator did not pass.
            let stored = find_stored_row(&client, base, token, &BACKENDS, id.as_deref().unwrap_or(""), &name, None).await?;
            require_on_create(stored.as_ref(), "url", url.as_deref())?;
            let mut body = stored.unwrap_or_else(|| {
                let mut b = new_backend_body(&name);
                if let Some(ref custom_id) = id {
                    if !custom_id.trim().is_empty() {
                        b["id"] = json!(custom_id.trim());
                    }
                }
                b
            });
            apply_flags(
                &mut body,
                &[
                    ("kind", kind.map(|v| json!(v))),
                    ("base_url", url.map(|v| json!(v))),
                    ("api_key", api_key.map(|v| json!(v))),
                    ("enabled", enabled.map(|v| json!(v))),
                    ("manual_voices", voices.map(|v| json!(v))),
                ],
            );
            body["clear_api_key"] = json!(clear_api_key);
            // The identity field always comes from the command line, so `--id` can rename.
            body["name"] = json!(name);
            post("/api/admin/backends", body).await
        }
        CtlCommand::DeleteBackend { id } => {
            del(&format!("/api/admin/backends/{}", pct_encode(&id))).await
        }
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
            let dp = parse_json_flag("--default-params", default_params.as_deref())?;
            let stored =
                find_stored_row(&client, base, token, &ALIASES, &id, &alias, None).await?;
            require_on_create(stored.as_ref(), "backend-id", backend_id.as_deref())?;
            require_on_create(stored.as_ref(), "upstream-model", upstream_model.as_deref())?;
            let mut body = stored.unwrap_or_else(|| {
                let mut b = new_alias_body(&alias);
                if !id.trim().is_empty() {
                    b["id"] = json!(id.trim());
                }
                b
            });
            apply_flags(
                &mut body,
                &[
                    ("backend_id", backend_id.map(|v| json!(v))),
                    ("upstream_model", upstream_model.map(|v| json!(v))),
                    ("modality", modality.map(|v| json!(v))),
                    ("default_params", dp),
                    (
                        "input_modalities",
                        input_modalities.map(|v| json!(v)),
                    ),
                    (
                        "output_modalities",
                        output_modalities.map(|v| json!(v)),
                    ),
                    (
                        "supported_parameters",
                        supported_parameters.map(|v| json!(v)),
                    ),
                    ("context_override", context_override.map(|v| json!(v))),
                    ("enabled", enabled.map(|v| json!(v))),
                ],
            );
            body["alias_name"] = json!(alias);
            post("/api/admin/aliases", body).await
        }
        CtlCommand::DeleteAlias { id } => {
            del(&format!("/api/admin/aliases/{}", pct_encode(&id))).await
        }
        CtlCommand::Voices => get("/api/admin/voice-aliases").await,
        CtlCommand::AddVoice {
            id,
            alias,
            backend_id,
            upstream_voice,
            upstream_model,
            enabled,
        } => {
            let stored = find_stored_row(&client, base, token, &VOICE_ALIASES, &id, &alias, None)
                .await?;
            require_on_create(stored.as_ref(), "backend-id", backend_id.as_deref())?;
            require_on_create(stored.as_ref(), "upstream-voice", upstream_voice.as_deref())?;
            let mut body = stored.unwrap_or_else(|| {
                let mut b = new_voice_body(&alias);
                if !id.trim().is_empty() {
                    b["id"] = json!(id.trim());
                }
                b
            });
            apply_flags(
                &mut body,
                &[
                    ("backend_id", backend_id.map(|v| json!(v))),
                    ("upstream_voice", upstream_voice.map(|v| json!(v))),
                    ("upstream_model", upstream_model.map(|v| json!(v))),
                    ("enabled", enabled.map(|v| json!(v))),
                ],
            );
            body["alias_name"] = json!(alias);
            post("/api/admin/voice-aliases", body).await
        }
        CtlCommand::DeleteVoice { id } => {
            del(&format!("/api/admin/voice-aliases/{}", pct_encode(&id))).await
        }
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
            let dp = parse_json_flag("--default-params", default_params.as_deref())?;
            let stored = find_stored_row(&client, base, token, &CLIENTS, &id, &name, None).await?;
            let mut body = stored.unwrap_or_else(|| {
                let mut b = new_client_body(&name);
                if !id.trim().is_empty() {
                    b["id"] = json!(id.trim());
                }
                b
            });
            apply_flags(
                &mut body,
                &[
                    ("description", description.map(|v| json!(v))),
                    ("allow_all_models", allow_all.map(|v| json!(v))),
                    ("capture_bodies", capture_bodies.map(|v| json!(v))),
                    ("default_params", dp),
                    ("enabled", enabled.map(|v| json!(v))),
                ],
            );
            body["name"] = json!(name);
            post("/api/admin/clients", body).await
        }
        CtlCommand::DeleteClient { id } => {
            del(&format!("/api/admin/clients/{}", pct_encode(&id))).await
        }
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
            let po = parse_json_flag("--param-overrides", param_overrides.as_deref())?;
            let stored = find_stored_row(
                &client,
                base,
                token,
                &EXPOSURES,
                &id,
                &model_name,
                Some(client_id.as_str()),
            )
            .await?;
            let mut body = stored.unwrap_or_else(|| {
                let mut b = new_exposure_body(&client_id, &model_name);
                if !id.trim().is_empty() {
                    b["id"] = json!(id.trim());
                }
                b
            });
            apply_flags(
                &mut body,
                &[
                    ("backend_id", backend_id.map(|v| json!(v))),
                    ("upstream_model", upstream_model.map(|v| json!(v))),
                    (
                        "input_modalities",
                        input_modalities.map(|v| json!(v)),
                    ),
                    (
                        "output_modalities",
                        output_modalities.map(|v| json!(v)),
                    ),
                    (
                        "supported_parameters",
                        supported_parameters.map(|v| json!(v)),
                    ),
                    ("context_override", context_override.map(|v| json!(v))),
                    ("param_overrides", po),
                    ("enabled", enabled.map(|v| json!(v))),
                ],
            );
            body["client_id"] = json!(client_id);
            body["model_name"] = json!(model_name);
            post("/api/admin/exposures", body).await
        }
        CtlCommand::DeleteExposure { id } => {
            del(&format!("/api/admin/exposures/{}", pct_encode(&id))).await
        }
        CtlCommand::Keys => get("/api/admin/keys").await,
        CtlCommand::CreateKey {
            name,
            role,
            client_id,
            force,
        } => {
            // A rerun used to mint a second live key with the same name. Refuse unless --force.
            if !force {
                let dup =
                    find_stored_row(&client, base, token, &KEYS, "", &name, Some(role.as_str()))
                        .await?;
                if let Some(row) = dup {
                    return Err(format!(
                        "an API key named '{name}' with role '{role}' already exists (id '{}'); pass --force to create another",
                        row["id"].as_str().unwrap_or("unknown")
                    ));
                }
            }
            post(
                "/api/admin/keys",
                json!({ "name": name, "role": role, "client_id": client_id }),
            )
            .await
        }
        CtlCommand::RevokeKey { id } => {
            del(&format!("/api/admin/keys/{}", pct_encode(&id))).await
        }
        CtlCommand::SetOwu {
            enabled,
            base_url,
            api_key,
            clear_api_key,
            client_id,
            compact_ratio,
            sync_capabilities,
        } => {
            // Open WebUI sync is one stored object: read it first, then overwrite the passed flags.
            let settings = fetch_settings_json().await?;
            let configured = is_owu_configured(&settings["owu"]);
            if !configured && base_url.as_deref().unwrap_or("").trim().is_empty() {
                return Err(
                    "--base-url is required when Open WebUI sync is not configured yet".to_string(),
                );
            }
            let mut body = if configured {
                settings["owu"].clone()
            } else {
                json!({
                    "enabled": true, "base_url": "", "client_id": null,
                    "compact_ratio": 1.0, "sync_capabilities": true,
                    "last_sync_at": null, "last_sync_status": null
                })
            };
            apply_flags(
                &mut body,
                &[
                    ("enabled", enabled.map(|v| json!(v))),
                    ("base_url", base_url.map(|v| json!(v))),
                    ("api_key", api_key.map(|v| json!(v))),
                    ("client_id", client_id.map(|v| json!(v))),
                    ("compact_ratio", compact_ratio.map(|v| json!(v))),
                    ("sync_capabilities", sync_capabilities.map(|v| json!(v))),
                ],
            );
            body["clear_api_key"] = json!(clear_api_key);
            post("/api/admin/owu", body).await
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
            get(&format!("/api/admin/logs/{}/body", pct_encode(&request_id))).await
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

fn pct_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn is_owu_configured(owu: &Value) -> bool {
    owu.get("base_url")
        .and_then(|v| v.as_str())
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `ctl add-client` on an existing profile keeps every field the operator did not pass.
    #[test]
    fn add_client_rerun_keeps_untouched_fields() {
        let mut body = json!({
            "id": "c1",
            "name": "open-webui",
            "description": "Open WebUI bridge",
            "allow_all_models": false,
            "capture_bodies": false,
            "default_params": {"temperature": 0.2},
            "enabled": true,
            "created_at": "2026-01-01T00:00:00Z"
        });
        apply_flags(
            &mut body,
            &[
                ("description", None),
                ("allow_all_models", None),
                ("capture_bodies", Some(json!(true))),
                ("default_params", None),
                ("enabled", None),
            ],
        );
        assert_eq!(body["id"], json!("c1"));
        assert_eq!(body["allow_all_models"], json!(false));
        assert_eq!(body["capture_bodies"], json!(true));
        assert_eq!(body["default_params"], json!({"temperature": 0.2}));
        assert_eq!(body["description"], json!("Open WebUI bridge"));
        assert_eq!(body["created_at"], json!("2026-01-01T00:00:00Z"));
    }

    /// A new profile starts with no model access and no raw body capture.
    #[test]
    fn add_client_create_defaults_are_least_privilege() {
        let mut body = new_client_body("lab-box");
        apply_flags(
            &mut body,
            &[
                ("description", None),
                ("allow_all_models", None),
                ("capture_bodies", None),
                ("default_params", None),
                ("enabled", None),
            ],
        );
        assert_eq!(body["name"], json!("lab-box"));
        assert_eq!(body["allow_all_models"], json!(false));
        assert_eq!(body["capture_bodies"], json!(false));
        assert_eq!(body["default_params"], json!({}));
        assert_eq!(body["enabled"], json!(true));
    }

    /// A create fails before the request when the server cannot guess a required field.
    #[test]
    fn create_requires_the_fields_the_server_cannot_guess() {
        assert!(require_on_create(None, "backend-id", Some("b1")).is_ok());
        assert!(require_on_create(None, "backend-id", None).is_err());
        assert!(require_on_create(None, "backend-id", Some("  ")).is_err());
        assert!(require_on_create(Some(&json!({"id": "b1"})), "backend-id", None).is_ok());
    }

    /// Fresh `/api/admin/settings` always returns an `owu` object with empty `base_url`.
    #[test]
    fn owu_configured_requires_non_empty_base_url() {
        assert!(!is_owu_configured(&json!(null)));
        assert!(!is_owu_configured(&json!({"enabled": false, "base_url": ""})));
        assert!(!is_owu_configured(&json!({"enabled": false, "base_url": "   "})));
        assert!(is_owu_configured(&json!({"enabled": false, "base_url": "http://owu:8080"})));
    }

    /// A bad JSON flag reports the flag name, not a serde position.
    #[test]
    fn json_flags_report_their_name() {
        let good = parse_json_flag("--default-params", Some("{\"temperature\": 0.2}")).unwrap();
        assert_eq!(good, Some(json!({"temperature": 0.2})));
        assert!(parse_json_flag("--default-params", None).unwrap().is_none());
        let err = parse_json_flag("--default-params", Some("{oops")).unwrap_err();
        assert!(err.contains("--default-params"), "{err}");
    }
}
