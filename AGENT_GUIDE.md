# AGENT_GUIDE.md — Managing UEM via REST API & CLI

This guide is written for AI agents and automation scripts managing a running **UEM (Unified Endpoint Management)** instance.

## What UEM Does
- **Unified OpenAI-compatible surface** (`http://<uem-host>:8090/v1`): `/v1/models`, `/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/audio/voices` (`/v1/voices`), `/v1/images/generations`, `/v1/images/edits`, `/v1/videos/generations`, and `GET /v1/videos/generations/{id}` (with job ownership enforcement).
- **Deterministic manual routing:** Resolves strictly by client exposure -> model alias -> voice alias -> enabled discovered upstream model.
- **Discovery & Open WebUI sync:** Extracts live `n_ctx` (`meta.n_ctx`/`/props`, `n_ctx`/`/v1/status`, `max_model_len`, `/get_model_info`), unifies TTS voice discovery (`/v1/audio/voices`, `/v1/voices`, manual voices), enriches `/v1/models` per client profile, and non-destructively syncs `params.compact_token_threshold` + capabilities via `GET /api/v1/models/export` + `POST /api/v1/models/import`.
- **Three-tier RAM-first telemetry:** Hot stats, audits, and opt-in captured bodies write to `UEM_SCRATCH_DIR` (`/scratch` tmpfs), flush to date-bucketed JSONL in `UEM_LOG_DIR` (`/logs`) on `flush_interval_minutes` (default `720` = 12h) and after graceful drain on `SIGTERM`, and stream-compress files older than `archive_after_days` (default `30`) to `UEM_ARCHIVE_DIR` (`/archive/*.jsonl.zst`).

## Authentication
- All `/api/admin/*` endpoints require an **admin Bearer key** (`uem_admin_...`).
- All `/v1/*` inference endpoints fail closed (`401`) unless a valid `uem_client_...` (or `uem_admin_...`) Bearer key is provided (or `UEM_ALLOW_UNAUTHENTICATED_DEFAULT=true` is explicitly set).
- Stored backend and OWU `api_key` values are never returned in API responses (`has_api_key: true/false` is returned instead); omitting `api_key` on update preserves the stored secret.
- Updating a client profile, backend, alias, or exposure updates in place (preserving UUIDs, API keys, and exposures).

```bash
export UEM_URL="http://10.57.1.27:8090"
export UEM_ADMIN_TOKEN="uem_admin_..."
# Optional if UEM uses your self-signed lab TLS:
export UEM_CUSTOM_CA_BUNDLE="/path/to/lab-root-ca.pem"
```

---

## Complete Admin REST API Endpoints

| Method & Path | Purpose |
|---|---|
| `GET /api/admin/status` | Server version, storage paths, TLS flags, settings, OWU sync status, counts |
| `GET /api/admin/backends` | List backends, `discovered_models`, and `discovered_voices` |
| `POST /api/admin/backends` | Create or update backend (matches existing by `id` or `name`; omits `api_key` to keep stored) |
| `DELETE /api/admin/backends/{id}` | Delete backend |
| `POST /api/admin/poll` | Trigger concurrent discovery poll across all backends (+ OWU sync if enabled) |
| `GET /api/admin/aliases` | List model aliases |
| `POST /api/admin/aliases` | Create or update model alias (`id` or `alias_name`) |
| `DELETE /api/admin/aliases/{id}` | Delete model alias |
| `GET /api/admin/voice-aliases` | List TTS voice aliases |
| `POST /api/admin/voice-aliases` | Create or update TTS voice alias |
| `DELETE /api/admin/voice-aliases/{id}` | Delete TTS voice alias |
| `GET /api/admin/clients` | List client profiles and exposures |
| `POST /api/admin/clients` | Create or update client profile (preserves UUID, keys, and exposures) |
| `DELETE /api/admin/clients/{id}` | Delete client profile (cascades its keys & exposures) |
| `GET /api/admin/exposures[?client_id=...]` | List per-client model exposures |
| `POST /api/admin/exposures` | Create or update per-client model exposure & metadata enrichment |
| `DELETE /api/admin/exposures/{id}` | Delete client model exposure |
| `GET /api/admin/keys` | List API keys (prefix only) |
| `POST /api/admin/keys` | Generate `admin` or `client` Bearer key (plaintext returned once) |
| `DELETE /api/admin/keys/{id}` | Revoke API key |
| `GET /api/admin/settings` | Get `settings` (`global_capture_bodies`, `flush_interval_minutes`, `archive_after_days`, `poll_interval_seconds`) and `owu` |
| `POST /api/admin/settings` | Update dynamic settings (wakes poll/flush timers immediately) |
| `POST /api/admin/owu` | Update Open WebUI sync config (blank `api_key` keeps stored key) |
| `POST /api/admin/owu/sync` | Trigger Open WebUI sync immediately |
| `POST /api/admin/flush` | Flush `/scratch` -> `/logs` and archive old logs immediately |
| `GET /api/admin/logs?limit=100[&client=...]` | Query recent request stats and audit logs from `/scratch` |
| `GET /api/admin/logs/{request_id}/body` | Fetch captured raw/rewritten request & raw response body |
| `GET /api/admin/inspector/stream` | Live SSE stream of captured request/response bodies |
| `POST /api/auth/password` | Change Web GUI admin password & rotate session secret (`{"username","new_password"}`) |
| `GET /metrics` | Prometheus metrics (pass `Authorization: Bearer $UEM_METRICS_TOKEN` if configured) |

---

## `uem ctl` CLI Quick Reference (100% Parity)

```bash
uem ctl status
uem ctl backends
uem ctl add-backend --name basalt-5090 --kind basalt --url http://10.57.1.50:18098
uem ctl delete-backend <BACKEND_ID>
uem ctl poll

uem ctl aliases
uem ctl add-alias --alias flash-next --backend-id <BID> --upstream-model Qwen3.8-Flash-Next-Q6_K --default-params '{"temperature":0.6}'
uem ctl delete-alias <ALIAS_ID>

uem ctl voices
uem ctl add-voice --alias narrator --backend-id <TTS_BID> --upstream-voice "af_sky+af_bella" --upstream-model kokoro
uem ctl delete-voice <VOICE_ID>

uem ctl clients
uem ctl add-client --name owu --allow-all false --capture-bodies false
uem ctl delete-client <CLIENT_ID>

uem ctl exposures --client-id <CID>
uem ctl add-exposure --client-id <CID> --model-name flash-next --input-modalities text,image --output-modalities text
uem ctl delete-exposure <EXPOSURE_ID>

uem ctl keys
uem ctl create-key --name owu-prod --role client --client-id <CID>
uem ctl create-key --name cosmos-agent --role admin
uem ctl revoke-key <KEY_ID>

uem ctl set-owu --enabled true --base-url http://open-webui:8080 --api-key sk-... --client-id <CID> --compact-ratio 1.0
uem ctl sync-owu

uem ctl settings
uem ctl set-settings --flush-interval-minutes 720 --archive-after-days 30 --poll-interval-seconds 30
uem ctl capture --enabled true
uem ctl flush
uem ctl logs --limit 50 --client owu
uem ctl body <REQUEST_ID>
uem ctl change-password --username admin --new-password "new-strong-password"
```
