# UEM — Unified Endpoint Management

A lightweight, high-performance **Rust** AI gateway for homelabs running local LLM, audio, image, and video backends (`llama.cpp`, `Basalt`, `vLLM`, `SGLang`, OpenAI-compatible TTS/ASR, image, and video servers).

## Features
- **One OpenAI-compatible endpoint** for `/v1/models`, `/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/audio/voices` (`/v1/voices`), `/v1/images/generations`, `/v1/images/edits`, and `/v1/videos/generations` (+ `GET /v1/videos/generations/{id}`).
- **Deterministic manual routing** (with clean `RouteResolver` and `TrafficInterceptor` Rust trait seams ready for future decision-model routing and safety shims).
- **Per-client profiles (Bearer API keys):** Isolate exposed models per harness (`owu`, `dsh`, agents), enrich `/v1/models` with `context_length`, `input_modalities`, `output_modalities`, and `supported_parameters`, and bake in per-client/per-alias request defaults.
- **Open WebUI Context Sync:** Auto-discovers `n_ctx` from `llama.cpp`, `Basalt`, `vLLM`, and `SGLang` and non-destructively syncs `params.compact_token_threshold` via `POST /api/v1/models/import`. A later sync retires models it no longer covers.
- **Unified TTS voice & model aliasing:** Normalizes divergent upstream voice endpoints into one consistent `/v1/audio/voices` schema with optional custom voice and model aliases.
- **Embedded Web GUI + Admin REST API + `uem ctl` CLI:** 100% parity between the browser UI (login + HttpOnly cookie) and agent automation (`uem_admin_...` Bearer keys). See [`AGENT_GUIDE.md`](AGENT_GUIDE.md).
- **Three-tier RAM-first logging + Live Raw Body Inspector:** Writes hot telemetry and opt-in raw bodies to `/scratch` (`tmpfs`), flushes to `/logs` on a custom interval (default 12h + `SIGTERM`), and zstd-archives logs older than 30 days to `/archive`.
- **Optional custom TLS & lab Root CA** (`rustls`) and a **Prometheus `/metrics`** endpoint behind `UEM_METRICS_TOKEN`.

## Quick Start (Docker)

```bash
docker compose up -d --build
# First boot writes the generated admin password and admin Bearer key to one file:
docker compose exec uem cat /data/bootstrap-credentials.txt
```

The file has mode `0600`. Delete it after you save the values. Set `UEM_BOOTSTRAP_LOG_SECRETS=1`
to also print both values to the container log; container logs persist, so prefer the file.
Set `UEM_ADMIN_PASSWORD` to skip password generation.

Open `http://<host>:8090` for the Web GUI, or use `uem ctl --url http://<host>:8090 --token <uem_admin_...> status`.
`GET /metrics` answers `404` until you set `UEM_METRICS_TOKEN`. Every environment setting is listed
in [`AGENT_GUIDE.md`](AGENT_GUIDE.md).

## Container Images

Pre-built `linux/amd64` images are published to GitHub Container Registry at `ghcr.io/ynctw/uem` on every push to `main` (and via manual `workflow_dispatch` for a chosen branch or commit SHA):

- `ghcr.io/ynctw/uem:<version>` — matches `version` in `Cargo.toml`
- `ghcr.io/ynctw/uem:git-<sha>` — 7-character commit SHA
- `ghcr.io/ynctw/uem:latest` — `main` builds only

```bash
docker pull ghcr.io/ynctw/uem:<version>
```
