# AGENT_GUIDE.md — Managing UEM via REST API & CLI

This guide is written for AI agents and automation scripts managing a running **UEM (Unified Endpoint Management)** instance.

## What UEM Does
- **Unified OpenAI-compatible surface** (`http://<uem-host>:8090/v1`): `/v1/models`, `/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/audio/voices` (`/v1/voices`), `/v1/images/generations`, `/v1/images/edits`, `/v1/videos/generations`, and `GET /v1/videos/generations/{id}` (with persistent job ownership enforcement in `/data/config.db`).
- **Deterministic manual routing:** Resolves strictly by client exposure -> model alias -> voice alias (validated against client isolation) -> enabled discovered upstream model (healthy backends preferred deterministically).
- **Discovery & Open WebUI sync:** Extracts live `n_ctx` (`meta.n_ctx`/`/props`, `n_ctx`/`/v1/status`, `max_model_len`, `/get_model_info`), unifies TTS voice discovery (`/v1/audio/voices`, `/v1/voices`, manual voices), enriches `/v1/models` per client profile, and non-destructively syncs `params.compact_token_threshold` + capabilities via `GET /api/v1/models/export` (fallback `/api/v1/models`) + `POST /api/v1/models/import`.
- **Network-gated three-tier telemetry (disabled by default):** Logging and scratch persistence start **off** on fresh boot so nothing writes into container storage or WSL2 virtual disks. Once both network Scratch and Log Storage paths pass Test Read/Write in **UEM Administration** (or via `/api/admin/storage/test`), hot request stats (`request_logs`) and audit events (`audit_logs`) write asynchronously to SQLite (`PRAGMA journal_mode = DELETE` on SMB/NFS) in the verified Scratch path, flush to date-bucketed JSONL in the verified Log Storage path on `flush_interval_minutes` (default `720` = 12h) and after graceful drain on `SIGTERM`, and atomically stream-compress files older than `archive_after_days` (default `30`) to `<log_location>/archive/*.jsonl.zst`. Opt-in raw body captures (`body_captures`) stay in the scratch ring buffer (`UEM_SCRATCH_MAX_BODIES`) and are never flushed to JSONL.

## Authentication & Secret Handling
- All `/api/admin/*` endpoints require an **admin Bearer key** (`uem_admin_...`) or a Web GUI `HttpOnly` session cookie.
- All `/v1/*` inference endpoints fail closed (`401`) unless a valid `uem_client_...` (or `uem_admin_...`) Bearer key is provided (or `UEM_ALLOW_UNAUTHENTICATED_DEFAULT=true` is explicitly set).
- Stored backend and OWU `api_key` values are never returned in API responses (`has_api_key: true/false` is returned instead). Omitting `api_key` (or passing `""`) on update preserves the stored secret; pass `"clear_api_key": true` to explicitly remove it.
- Updating a client profile, backend, alias, or exposure updates in place (preserving UUIDs, API keys, and exposures).
- `POST /api/auth/password` requires `current_password` when authenticated via browser session cookie, and does **not** require `current_password` when authenticated via an `uem_admin_...` Bearer token.

```bash
export UEM_URL="http://10.57.1.27:8090"
export UEM_ADMIN_TOKEN="uem_admin_..."
# Optional if UEM uses your self-signed lab TLS:
export UEM_CUSTOM_CA_BUNDLE="/path/to/lab-root-ca.pem"
```

## Container Images
- Published `linux/amd64` container images live at `ghcr.io/ynctw/uem` with tags `<version>` (matching `Cargo.toml` and the Web GUI version badge), `git-<sha>`, and `latest` (`main` only).

## Parameter Defaults & Force-Overrides (`!key`)
In `client.default_params`, `alias.default_params`, and `exposure.param_overrides` (merged in that precedence order, lowest to highest):
- `"temperature": 0.6` — **default-if-absent**: applied only if the client did not specify `temperature`.
- `"!reasoning_effort": "high"` — **force-override**: always overwrites the client's value (works on both JSON inference endpoints and multipart endpoints like `/v1/audio/transcriptions` and `/v1/images/edits`).

The server's catalogue defaults (supported parameters, modality lists) live in one module,
`src/defaults.rs`. `GET /api/admin/status` publishes them under `defaults`, and the Web GUI reads
them from there. Automation should read them from that endpoint instead of hardcoding a copy.

## Interceptor seam order

- `TrafficInterceptor::pre_forward` runs after routing and after the model, voice, and parameter
  merge. UEM passes the final payload on JSON endpoints.
- The payload an interceptor returns is what UEM forwards. UEM applies no merge after it.
- On multipart endpoints UEM has no whole-body value. Scalar keys an interceptor returns there
  apply as forced fields and beat every other source. `model` stays fixed to the routed value.
- `post_response` runs when a forwarded response ends, on every proxied path. A video status poll
  has no routing decision, so UEM builds the seam context from the job's stored backend row.

## Complete Admin REST API Endpoints

| Method & Path | Purpose & Minimal JSON Body |
|---|---|
| `GET /api/admin/status` | Server version, storage paths, TLS flags, settings, catalogue defaults, OWU sync status, counts |
| `GET /api/admin/backends` | List backends, `discovered_models`, and `discovered_voices` |
| `POST /api/admin/backends` | Upsert backend: `{"name","kind","base_url","api_key"?,"clear_api_key"?,"enabled"?,"manual_voices"?,"id"?}` |
| `DELETE /api/admin/backends/{id}` | Delete backend |
| `POST /api/admin/poll` | Concurrent discovery poll across all backends (+ OWU sync if enabled; surfaces `owu_sync_error`) |
| `GET /api/admin/aliases` | List model aliases |
| `POST /api/admin/aliases` | Upsert model alias: `{"alias_name","backend_id","upstream_model","modality"?,"default_params"?,"input_modalities"?,"output_modalities"?,"supported_parameters"?,"context_override"?,"enabled"?,"id"?}` |
| `DELETE /api/admin/aliases/{id}` | Delete model alias |
| `GET /api/admin/voice-aliases` | List TTS voice aliases |
| `POST /api/admin/voice-aliases` | Upsert voice alias: `{"alias_name","backend_id","upstream_voice","upstream_model"?,"enabled"?,"id"?}` |
| `DELETE /api/admin/voice-aliases/{id}` | Delete voice alias |
| `GET /api/admin/clients` | List client profiles and exposures |
| `POST /api/admin/clients` | Upsert client profile: `{"name","description"?,"allow_all_models"?,"capture_bodies"?,"default_params"?,"enabled"?,"id"?}` |
| `DELETE /api/admin/clients/{id}` | Delete client profile (cascades its keys & exposures) |
| `GET /api/admin/exposures[?client_id=...]` | List per-client model exposures |
| `POST /api/admin/exposures` | Upsert exposure: `{"client_id","model_name","backend_id"?,"upstream_model"?,"input_modalities"?,"output_modalities"?,"supported_parameters"?,"context_override"?,"param_overrides"?,"enabled"?,"id"?}` |
| `DELETE /api/admin/exposures/{id}` | Delete client model exposure |
| `GET /api/admin/keys` | List API keys (prefix only) |
| `POST /api/admin/keys` | Generate key: `{"name","role":"admin"\|"client","client_id"?}` (plaintext returned once) |
| `DELETE /api/admin/keys/{id}` | Revoke API key |
| `GET /api/admin/settings` | Get `settings` and `owu` config |
| `POST /api/admin/settings` | Update dynamic settings (all 4 fields required): `{"global_capture_bodies": bool, "flush_interval_minutes": 1..=43200, "archive_after_days": 1..=3650, "poll_interval_seconds": 5..=86400}` |
| `POST /api/admin/owu` | Update OWU config (required: `enabled`, `base_url`, `compact_ratio`, `sync_capabilities`; optional: `api_key`, `clear_api_key`, `client_id`) |
| `POST /api/admin/owu/sync` | Trigger Open WebUI sync immediately |
| `GET /api/admin/modules` | List loaded Per-Client Modules (`UEM_MODULES_DIR/*.json`), saved values (passwords redacted), and load errors |
| `POST /api/admin/modules/refresh` | Re-scan `UEM_MODULES_DIR` for new/updated JSON module manifests without restarting UEM |
| `POST /api/admin/modules/{id}/settings` | Save settings for module `{id}`: `{"values":{...},"clear_fields"?:\["secret_key"\]}` |
| `GET /api/admin/storage` | Get Scratch & Log Storage paths, verification status, and `logging_enabled` state |
| `POST /api/admin/storage/test` | Run live network-mount + read/write (+ SQLite for scratch) probe: `{"target":"scratch"\|"logs","path":"..."}` |
| `POST /api/admin/storage` | Update paths and toggle logging (`{"scratch_path"?,"log_path"?,"logging_enabled":bool}`; requires both verified) |
| `POST /api/admin/flush` | Flush scratch -> log storage and archive old logs immediately (`400` when logging is disabled) |
| `GET /api/admin/logs?limit=100[&client=...]` | Query recent request stats and audit logs from `/scratch` |
| `GET /api/admin/logs/{request_id}/body` | Fetch captured raw/rewritten request & raw response body from `/scratch` |
| `GET /api/admin/inspector/stream` | Live SSE stream of captured request/response bodies |
| `POST /api/auth/login` | Web GUI cookie login (`{"username","password"}`) |
| `POST /api/auth/logout` | Clear Web GUI session cookie |
| `GET /api/auth/me` | Check current admin session / bearer auth status |
| `POST /api/auth/password` | Change admin password & rotate session secret (`{"username","new_password","current_password"?}`) |
| `GET /metrics` | Prometheus metrics (pass `Authorization: Bearer $UEM_METRICS_TOKEN` if configured) |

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
uem ctl add-client --name owu --description "Open WebUI" --allow-all false --capture-bodies false
uem ctl delete-client <CLIENT_ID>

uem ctl exposures --client-id <CID>
uem ctl add-exposure --client-id <CID> --model-name flash-next --input-modalities text,image --output-modalities text --param-overrides '{"!reasoning_effort":"high"}'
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
uem ctl inspect
uem ctl change-password --username admin --new-password "new-strong-password"

uem ctl modules
uem ctl refresh-modules
uem ctl set-module --id cline-agent --values '{"mode":"act"}'

uem ctl storage
uem ctl test-storage --target scratch --path '\\nas\uem\scratch'
uem ctl test-storage --target logs --path '\\nas\uem\logs'
uem ctl set-storage --logging-enabled true
```

## Metrics and log semantics

- `request_logs` rows and the archived `requests-<day>.jsonl` lines carry `backend_id` (the backend
  UUID) and `backend_name`. Join on `backend_id`. `backend_name` is retained for human reading.
- The Prometheus `backend` label is the backend **name**. Renaming a backend starts new series.
- `uem_ttft_ms_sum` / `uem_ttft_ms_count` cover true streaming responses: chat/completion streams,
  implicit SSE responses, binary audio/image streams, and SSE multipart transcription streams.
  Plain non-streaming JSON responses (including non-streaming JSON multipart responses and video
  status polls) record no TTFT, keeping full-body latency out of those averages.
- Model labels are bounded. UEM keeps at most 512 distinct `model` label values and a hard cap of
  20 000 series. New model strings past the cap collapse into `model="<other>"`. Job ids never become
  model labels: `GET /v1/videos/generations/{id}` reports `model="<video_status>"`, and a request that
  never routed reports `model="<unrouted>"`.
- Requests UEM rejects before routing (missing `model`, malformed multipart, invalid job id) are
  recorded with `status=400` and `backend_id="unrouted"`.
- Flush is at-least-once. A crash between the JSONL append and the scratch mark can repeat a line in
  the next file. Consumers must dedupe on `request_id`.
- The Inspector live stream publishes a request capture only after UEM stores it in scratch SQLite.
  A dropped write never appears on the live feed. For a multipart call, `raw_request` holds the
  incoming form and `rewritten_request` holds the forwarded form.

## Scratch budgets and write accounting

Two limits keep the network scratch database bounded once logging is enabled:

- `UEM_SCRATCH_MAX_BODIES` (default `2000`) caps the number of stored raw body captures.
- `UEM_SCRATCH_MAX_BODY_MB` (default `256`) caps the total bytes of those captures. UEM deletes the
  oldest captures first, then returns freed pages to the operating system with
  `PRAGMA incremental_vacuum`.

On SMB/CIFS/NFS mounts, scratch SQLite opens in `PRAGMA journal_mode = DELETE` rather than WAL so
shared-memory mmap locks never break over the network.

The Prometheus surface reports the state of the scratch pipeline:

- `uem_telemetry_dropped_writes_total` — writes not queued because the queue was full.
- `uem_telemetry_failed_writes_total` — writes the database rejected, for example `SQLITE_FULL`.
- `uem_scratch_body_bytes` — bytes currently held by captured bodies.

UEM logs a failed write at most once per 60 seconds and counts every failure. Flush reads the
unflushed rows in batches of 2,000 and moves at most 200,000 rows per pass, setting
`truncated: true` when more rows remain. When truncated, the periodic loop schedules an immediate
1-second follow-up pass and `SIGTERM` shutdown loops until drained (within the 12-second flush
budget). A failed flush retries after 60 seconds instead of waiting for a whole interval.

## Voice access rule

`GET /v1/audio/voices` and `POST /v1/audio/speech` apply one rule to a voice alias:

- The alias backend must be enabled. Otherwise `/v1/audio/speech` returns `502`, and the alias does
  not appear in the voice list. UEM never forwards an alias name to another backend in that case.
- A client without `allow_all_models` must have an exposure that reaches the alias backend, and the
  alias `upstream_model` when the alias sets one. Otherwise `/v1/audio/speech` returns `403`, and the
  alias does not appear in the voice list.

## `ctl` update rules

`ctl add-backend`, `add-alias`, `add-voice`, `add-client`, `add-exposure`, and `set-owu` are
read-modify-write. The CLI first reads the stored row, then sends the stored values with only the
flags the operator typed on top. A rerun therefore never resets a flag the operator left out.

- The CLI finds a row by `--id` first, then by its unique name (`name`, `alias_name`, or
  `client_id` + `model_name`).
- When no row exists, the CLI creates one with these defaults: backend `kind=llamacpp`; alias
  `modality=text` with the standard modality and parameter lists; client
  `allow_all_models=false`, `capture_bodies=false`, `default_params={}`; Open WebUI sync
  `enabled=true`.
- A create also needs the fields the server cannot guess: `--url` for a new backend, `--backend-id`
  and `--upstream-model` for a new model alias, `--backend-id` and `--upstream-voice` for a new voice
  alias, `--base-url` for the first `set-owu`. The CLI stops with an error instead of posting an
  incomplete row.
- Boolean flags always take a value: `--enabled false`, `--allow-all true`. Omitting the flag leaves
  the stored value in place.
- `create-key` refuses when a key with the same name and role already exists. It names the existing
  key id in the error. Pass `--force` to mint a second key anyway.
- `api_key` is never read back from the server. A rerun without `--api-key` keeps the stored key.
  `--clear-api-key` removes it.

## Cancellation, timeouts, and shutdown

- A client that goes away mid-stream stops the upstream read at once. UEM records that request with
  `status=499` and `error="client_disconnected"`. An aborted transfer is never logged as a success.
- The shared upstream client sets a 10 s connect timeout and a 90 s idle-pool timeout.
  `UEM_UPSTREAM_READ_TIMEOUT_SECS` (default `0` = off) adds a socket read timeout.
- A non-streaming upstream call carries a total timeout of
  `UEM_UPSTREAM_NONSTREAM_TIMEOUT_SECS` (default `600`). A streaming call carries no total timeout, so
  a long answer is never cut off in the middle.
- UEM runs at most `UEM_MAX_INFLIGHT_STREAMS` streaming responses at once (default `256`). A request
  above that limit gets `429` with `Retry-After: 1`, and UEM records that row too.
- On `SIGTERM` or `SIGINT`, UEM answers `503` on every `/v1` call, waits up to 15 s for in-flight HTTP
  requests, then waits up to 5 s for stream pumps to write their telemetry. If the pump wait runs out,
  UEM logs `stream drain timed out` with the number of active streams. Keep `stop_grace_period` above
  the sum of both waits. The compose default `30s` is enough.

## Console access control and body limits

- `GET /metrics` answers `404` when `UEM_METRICS_TOKEN` is unset. With a token set, the request needs
  `Authorization: Bearer <token>`. A wrong token gets `401`. UEM logs one `WARN` at boot when the
  variable is unset.
- Admin routes (including `POST /api/auth/password`) accept an admin Bearer key or a session cookie
  and enforce authentication before JSON body parsing. A valid client key gets `403`, and a missing,
  wrong, or revoked credential gets `401` even if the request body is malformed.
- `POST /api/auth/password` changes the password of the account the caller authenticated as. A session
  cannot point at another username; such a request gets `403`. A caller with an admin key must send
  `username`.
- Admin database errors map by type: validation, `FOREIGN KEY`, `CHECK`, and `NOT NULL` errors return
  `400`; missing records return `404`; SQLite `UNIQUE` / `PRIMARY KEY` collisions return `409`; and
  unexpected internal database failures return `500` with a sanitized `{"error": "internal database error"}`
  body (full details are written to server logs only).
- Login attempts are limited both per `(source address, username)` (`UEM_LOGIN_RATE_PER_MIN`,
  default `10` per 60s) and per source IP (`3x` that limit). A full window gets `429` with
  `Retry-After`. UEM uses the real socket peer IP by default; set `UEM_TRUST_PROXY_HEADERS=1` behind
  a reverse proxy to honor the rightmost `X-Forwarded-For` entry, falling back to `X-Real-IP` (and `X-Forwarded-Proto: https`
  for the `Secure` session cookie attribute, or set `UEM_COOKIE_SECURE=1` directly).
- Login also caps concurrent password verifications at four. A caller that waits more than 5 seconds
  for a slot gets `503`.
- Request body limits differ per route group. `/v1/audio/transcriptions` and `/v1/images/edits` accept
  128 MiB. The other inference routes accept 16 MiB. The console accepts 4 MiB. A larger body gets
  `413`.
- On first boot UEM writes generated credentials to `UEM_BOOTSTRAP_SECRETS_FILE`
  (default `/data/bootstrap-credentials.txt`, mode `0600`). The log names only that path. Set
  `UEM_BOOTSTRAP_LOG_SECRETS=1` to print the values as well; container logs persist, so prefer the
  file. The file lives in `/data`, so a volume backup keeps it. Delete it after you copy the
  values.
- The embedded Web GUI serves `/` (showing the running `v<version>` on the login splash) along with
  `/assets/style.css` and `/assets/app.js`, all with `Cache-Control: no-cache` and
  `X-Content-Type-Options: nosniff`. The HTML response enforces `script-src 'self'` (no inline scripts).

## Discovery, snapshots, and single-flight passes

- The config snapshot holds backends, aliases, clients, exposures, discovery results, dynamic
  settings, and the Open WebUI config. Reads of these never touch the SQLite connection. Both Open
  WebUI writers reload the snapshot, so `get_owu_config` stays lock-free and current.
- One pass runs at a time. `POLL_GATE` guards a full discovery cycle, a single-backend poll, and an
  Open WebUI sync. A trigger that finds the gate busy skips its own work and logs one `DEBUG` line.
  A skipped timer cycle runs again on the next interval. Explicit `POST /api/admin/poll` and
  `POST /api/admin/owu/sync` calls that find the gate busy answer `409`. The same call answers `400` when Open WebUI sync is disabled or
  `base_url` / `api_key` are not configured. A remote failure answers `502`.
- A discovery cycle reads the stored model list from the snapshot once. It does not query SQLite per
  backend.
- Admin handlers that read or write the config database run the query on the blocking pool. The
  database keeps one connection behind a `std::sync::Mutex`, so a query on a Tokio worker can park
  that worker.

## Model identity and Open WebUI retire

- One rule maps an upstream model id to a backend: `find_discovered_for_upstream` returns the first
  enabled and healthy backend, otherwise the first enabled backend. `GET /v1/models`, the router,
  and the Open WebUI target collector all call it, so a listed row and a routed request always name
  the same backend.
- A pinned exposure (`backend_id` + `upstream_model`) lists `owned_by` from its backend even before
  discovery stores a row. Its modality comes from the alias, the discovered row, or
  `infer_modality(backend kind, upstream id)` in that order.
- Discovery drops duplicate ids in one upstream model list at parse time. Change detection compares
  `(context_length, modality, max_output_tokens)` per id plus the full id set. A duplicate id no
  longer starts a sync on every cycle.
- Each Open WebUI sync stores the ids it covered in the `owu_imported_ids` key-value row. The next
  sync deletes every stored id it no longer covers with `POST /api/v1/models/model/delete`. A failed
  delete stays in the row and retries on the next sync. A sync with no targets retires nothing.
- A disabled backend keeps its `uem_backend_up` series and reports `0`. Prune removes a series only
  when the backend no longer exists.

## Video job lifecycle

- A completed `POST /v1/videos/generations` registers the job id with its backend and client in the
  `video_jobs` table. Only the owning client or an admin bearer key may poll the job status. An
  admin key has no client profile, so it matches the virtual id `__uem_admin__`.
- `GET /v1/videos/generations/{id}` answers `503` when the job row exists but its backend is
  disabled or deleted, and `404` when no row exists. A malformed id answers `400` before any lookup.
- A job id must be non-empty, at most 128 bytes, and free of `/`, `\`, `..`, `?`, `#`, and control
  characters. Spaces are valid. UEM echoes the id into the backend URL unchanged.
- Deleting a backend or a client deletes its `video_jobs` rows. Every scratch flush also purges
  job rows older than `archive_after_days`.
- A job created with an admin key stores `client_id = "__uem_admin__"`. That virtual id matches no
  exposure, so such a job gets no exposure `param_overrides`, and no `capture_bodies`. Any admin
  key may poll any job. All three points are intended behaviour.

## Authoring Per-Client Modules (PCM) from Natural Language

UEM's **Per-client Modules** tab renders the built-in **Open WebUI Sync** card plus any custom module cards defined as `*.json` files inside `UEM_MODULES_DIR` (default `/data/modules`). After writing or editing a module file, trigger `POST /api/admin/modules/refresh` (or `uem ctl refresh-modules` / the **Refresh Modules** button in the GUI) to load it live with zero restart.

When a human admin asks you in natural language to create a Per-Client Module (for example: *"Create a module card for my Cline coding agent with a mode dropdown, max budget number, and an optional webhook secret"*), follow this schema and checklist:

### Manifest JSON Schema (`<modules_dir>/<id>.json`)

```json
{
  "id": "cline-agent",
  "name": "Cline Coding Agent",
  "description": "Per-client configuration card for the Cline VS Code extension.",
  "client_id": null,
  "enabled": true,
  "version": "1.0",
  "tags": ["coding", "ide"],
  "notes": "Optional operator guidance rendered at the bottom of the card.",
  "fields": [
    {
      "key": "mode",
      "label": "Execution Mode",
      "type": "select",
      "options": ["plan", "act"],
      "default": "plan",
      "description": "Default workflow mode for this client."
    },
    {
      "key": "max_context_tokens",
      "label": "Context Cap",
      "type": "number",
      "default": 65536,
      "placeholder": "65536"
    },
    {
      "key": "auto_approve_reads",
      "label": "Auto-Approve Read Tools",
      "type": "boolean",
      "default": true
    },
    {
      "key": "webhook_secret",
      "label": "Webhook Secret",
      "type": "password",
      "placeholder": "whsec_..."
    },
    {
      "key": "extra_headers",
      "label": "Extra Headers JSON",
      "type": "json",
      "default": {}
    }
  ]
}
```

### Agent Authoring Rules
- **File naming & limits:** Save as `<id>.json` inside `UEM_MODULES_DIR` (max `256 KiB`, ignore dotfiles).
- **Identifiers:** `id` and every `fields[].key` must be `1..=64` lowercase ASCII letters, digits, `-`, or `_`, and unique across all manifests (`id`) and within each manifest (`key`).
- **Supported `type` values:** `text`, `password`, `number`, `boolean`, `select` (requires non-empty `options` array), `textarea`, and `json`.
- **Secrets (`password` fields):** Values are persisted in `config.db` and **never** returned in `GET /api/admin/modules` (the API returns `has_secrets: ["webhook_secret"]` instead). Leaving a password field blank on save preserves the stored secret; passing its key in `clear_fields` removes it.
- **Customizing the built-in OWU card:** A manifest with `"builtin": "owu"` overrides the title and description of the built-in Open WebUI Sync card without duplicating it.
- **Validation loop:** After writing the JSON file, always run `POST /api/admin/modules/refresh` (or `uem ctl refresh-modules`) and verify `errors` is empty and the new `id` appears in `modules`.

## Network-Only Scratch & Log Storage (SMB/CIFS)

- **Disabled by default:** On fresh boot, UEM starts with **logging and scratch persistence disabled** so nothing writes into the container overlay or WSL2 virtual disk. In-memory Prometheus metrics still operate normally.
- **Network filesystem enforcement:** Both **Scratch Location** and **Log Storage Location** (in **UEM Administration**, or via `/api/admin/storage/*`) accept only network-backed mounts (`cifs`, `smb3`, `nfs`, `nfs4`, `fuse.sshfs`, `9p`) verified via `/proc/self/mountinfo`. Local container paths (`overlay`, `ext4`, `tmpfs`, etc.) are rejected.
- **`UEM_SMB_MOUNT_MAP`:** Map container-mounted SMB shares so admins and agents can enter Windows UNC (`\\host\share\subpath`) or SMB URI (`smb://host/share/subpath`) paths directly, e.g.:
  `UEM_SMB_MOUNT_MAP="\\10.57.1.10\uem=/mnt/smb/uem;smb://nas.local/logs=/mnt/smb/logs"`.
- **Probe-gated activation:** Both locations must pass `POST /api/admin/storage/test` (which runs a live write/read/delete probe, plus a live SQLite `PRAGMA journal_mode=DELETE` open/write/read/cleanup check for `scratch`) before `logging_enabled: true` is accepted. Archive files are written under `<log_location>/archive`. Editing either path clears its verification until re-tested.
