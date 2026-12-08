# AGENT_GUIDE.md — Managing UEM via REST API & CLI

This guide is written for AI agents (and automation scripts) that manage a running **UEM (Unified Endpoint Management)** instance on behalf of the owner.

## What UEM Does

UEM is a single, deterministic Rust gateway sitting in front of a homelab's local AI backends (`llama.cpp`, `Basalt`, `vLLM`, `SGLang`, OpenAI-compatible TTS/ASR, Image, and Video servers).

- **Unified inference surface:** Clients call one URL (`http://<uem-host>:8090/v1`) for `/v1/models`, `/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/audio/voices`, `/v1/images/generations`, `/v1/images/edits`, and `/v1/videos/generations` (+ `GET /v1/videos/generations/{id}`).
- **Deterministic manual routing:** Every request resolves explicitly via client exposure -> model alias -> voice alias -> discovered upstream model. UEM never silently fails over or load-balances across models.
- **Metadata & Open WebUI sync:** UEM extracts live `n_ctx` from each backend (`meta.n_ctx`/`/props`, `n_ctx`/`/v1/status`, `max_model_len`, `/get_model_info`), enriches `/v1/models` per client profile (`context_length`, `architecture.input_modalities`, `architecture.output_modalities`, `supported_parameters`), and non-destructively syncs `params.compact_token_threshold` into Open WebUI via `POST /api/v1/models/import`.
- **Unified TTS voices:** UEM terminates inconsistent upstream TTS voice endpoints and exposes one consistent `GET /v1/audio/voices` (and `/v1/voices`) list plus custom voice aliasing.
- **Three-tier telemetry:** Live stats, audits, and opt-in raw body captures write to `/scratch` (RAM disk), flush to `/logs` on `flush_interval_minutes` (default 720m = 12h) and on `SIGTERM`, and compress files older than `archive_after_days` (default 30d) into `/archive/*.jsonl.zst`.

## Authentication

All Admin REST endpoints require an **admin Bearer key** (`uem_admin_...`). On first boot, UEM prints a bootstrap admin key in container logs. Additional admin or client keys can be created via `POST /api/admin/keys`.

```bash
export UEM_URL="http://10.57.1.27:8090"
export UEM_ADMIN_TOKEN="uem_admin_..."
```

Every `curl` call below passes:
```bash
-H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json"
```

Alternatively, use the bundled CLI (`uem ctl ...`), which calls the exact same REST endpoints.

---

## REST API Reference & Agent Recipes

### 1. Inspect System Status & Storage Paths
```bash
curl -s "$UEM_URL/api/admin/status" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"
# CLI: uem ctl status
```

### 2. Register & Poll Backends
Supported `kind` values: `llamacpp`, `basalt`, `vllm`, `sglang`, `tts`, `asr`, `image`, `video`, `generic`.

```bash
# Add a Basalt or llama.cpp backend
curl -s -X POST "$UEM_URL/api/admin/backends" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "name": "basalt-blackwell",
    "kind": "basalt",
    "base_url": "http://10.57.1.50:18098",
    "enabled": true,
    "manual_voices": []
  }'

# Add a TTS backend (optional manual_voices if upstream lacks /v1/audio/voices)
curl -s -X POST "$UEM_URL/api/admin/backends" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "name": "kokoro-tts",
    "kind": "tts",
    "base_url": "http://10.57.1.51:8880",
    "enabled": true,
    "manual_voices": ["af_sky", "af_bella"]
  }'

# List all backends + discovered models + discovered voices
curl -s "$UEM_URL/api/admin/backends" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"

# Force immediate discovery poll (+ OWU sync if enabled)
curl -s -X POST "$UEM_URL/api/admin/poll" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"

# Delete a backend
curl -s -X DELETE "$UEM_URL/api/admin/backends/<BACKEND_ID>" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"
```

### 3. Model Aliases (Text, Audio, Image, Video)
Map a clean downstream alias (optionally with baked-in default parameters; prefix a param key with `!` to force-override caller values).

```bash
curl -s -X POST "$UEM_URL/api/admin/aliases" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "id": "",
    "alias_name": "flash-next",
    "backend_id": "<BACKEND_ID>",
    "upstream_model": "Qwen3.8-Flash-Next-Q6_K",
    "modality": "text",
    "default_params": { "temperature": 0.6 },
    "input_modalities": ["text", "image"],
    "output_modalities": ["text"],
    "supported_parameters": ["temperature", "top_p", "max_tokens", "stop", "seed", "tools", "tool_choice"],
    "context_override": null,
    "enabled": true
  }'

# List / Delete
curl -s "$UEM_URL/api/admin/aliases" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"
curl -s -X DELETE "$UEM_URL/api/admin/aliases/<ALIAS_ID>" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"
```

### 4. TTS Voice Aliases
Map a custom downstream voice name to any upstream voice string (and optional upstream TTS model).

```bash
curl -s -X POST "$UEM_URL/api/admin/voice-aliases" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "id": "",
    "alias_name": "narrator",
    "backend_id": "<TTS_BACKEND_ID>",
    "upstream_model": "kokoro",
    "upstream_voice": "af_sky+af_bella",
    "enabled": true
  }'
```

### 5. Client Profiles, Per-Client Model Exposure & API Keys
Create isolated profiles per harness (`owu`, `dsh`, etc.) with custom exposed models, metadata enrichment, and baked-in request overrides.

```bash
# 1) Create client profile (allow_all_models=false restricts to explicit exposures)
curl -s -X POST "$UEM_URL/api/admin/clients" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "id": "",
    "name": "owu",
    "description": "Open WebUI instance on 10.57.1.27",
    "allow_all_models": false,
    "capture_bodies": false,
    "default_params": {},
    "enabled": true,
    "created_at": ""
  }'

# 2) Expose a model to that client with custom OWU metadata + param overrides
curl -s -X POST "$UEM_URL/api/admin/exposures" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "id": "",
    "client_id": "<CLIENT_ID>",
    "model_name": "flash-next",
    "backend_id": null,
    "upstream_model": null,
    "input_modalities": ["text", "image"],
    "output_modalities": ["text"],
    "supported_parameters": ["temperature", "top_p", "max_tokens", "stop", "seed", "tools", "tool_choice"],
    "context_override": null,
    "param_overrides": {},
    "enabled": true
  }'

# 3) Generate a client Bearer key (plaintext returned ONCE)
curl -s -X POST "$UEM_URL/api/admin/keys" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{ "name": "owu-prod", "role": "client", "client_id": "<CLIENT_ID>" }'

# Generate an additional admin key for another agent
curl -s -X POST "$UEM_URL/api/admin/keys" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{ "name": "cosmos-agent", "role": "admin", "client_id": null }'

# List / Revoke keys
curl -s "$UEM_URL/api/admin/keys" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"
curl -s -X DELETE "$UEM_URL/api/admin/keys/<KEY_ID>" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"
```

### 6. Configure & Trigger Open WebUI Context Sync
```bash
curl -s -X POST "$UEM_URL/api/admin/owu" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "enabled": true,
    "base_url": "http://open-webui:8080",
    "api_key": "<OWU_API_KEY>",
    "client_id": "<OWU_CLIENT_ID>",
    "compact_ratio": 1.0,
    "sync_capabilities": true
  }'

# Trigger sync immediately
curl -s -X POST "$UEM_URL/api/admin/owu/sync" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"
```

### 7. Telemetry Settings, Manual Flush, Body Inspection & Metrics
```bash
# Update flush interval, archive retention, poll interval, or global body capture
curl -s -X POST "$UEM_URL/api/admin/settings" \
  -H "Authorization: Bearer $UEM_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{
    "global_capture_bodies": false,
    "flush_interval_minutes": 720,
    "archive_after_days": 30,
    "poll_interval_seconds": 30
  }'

# Flush /scratch -> /logs and archive 30+ day files to /archive/*.jsonl.zst now
curl -s -X POST "$UEM_URL/api/admin/flush" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"

# Query recent requests & audits
curl -s "$UEM_URL/api/admin/logs?limit=50&client=owu" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"

# Fetch a captured raw request/response body by request_id
curl -s "$UEM_URL/api/admin/logs/<REQUEST_ID>/body" -H "Authorization: Bearer $UEM_ADMIN_TOKEN"

# Scrape Prometheus metrics
curl -s "$UEM_URL/metrics"
```

## Agent Best Practices
1. Always call `GET /api/admin/backends` and `GET /api/admin/clients` before creating aliases or exposures so you use real UUIDs.
2. Never assume a model's `n_ctx`—call `POST /api/admin/poll` and read `discovered_models[].context_length`.
3. Keep `global_capture_bodies` off unless actively debugging a harness payload.
4. When updating a client profile or alias, fetch the current object first and preserve untouched fields.
