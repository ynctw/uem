# UEM — Unified Endpoint Management

A lightweight, high-performance **Rust** AI gateway for homelabs running local LLM, audio, image, and video backends (`llama.cpp`, `Basalt`, `vLLM`, `SGLang`, OpenAI-compatible TTS/ASR, image, and video servers).

## Features
- **One OpenAI-compatible endpoint** for `/v1/models`, `/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/audio/voices` (`/v1/voices`), `/v1/images/generations`, `/v1/images/edits`, and `/v1/videos/generations` (+ `GET /v1/videos/generations/{id}`).
- **Deterministic manual routing** (with clean `RouteResolver` and `TrafficInterceptor` Rust trait seams ready for future decision-model routing and safety shims).
- **Per-client profiles (Bearer API keys):** Isolate exposed models per harness (`owu`, `dsh`, agents), enrich `/v1/models` with `context_length`, `input_modalities`, `output_modalities`, and `supported_parameters`, and bake in per-client/per-alias request defaults.
- **Open WebUI Context Sync:** Auto-discovers `n_ctx` from `llama.cpp`, `Basalt`, `vLLM`, and `SGLang` and non-destructively syncs `params.compact_token_threshold` via `POST /api/v1/models/import`.
- **Unified TTS voice & model aliasing:** Normalizes divergent upstream voice endpoints into one consistent `/v1/audio/voices` schema with optional custom voice and model aliases.
- **Embedded Web GUI + Admin REST API + `uem ctl` CLI:** 100% parity between the browser UI (login + HttpOnly cookie) and agent automation (`uem_admin_...` Bearer keys). See [`AGENT_GUIDE.md`](AGENT_GUIDE.md).
- **Three-tier RAM-first logging + Live Raw Body Inspector:** Writes hot telemetry and opt-in raw bodies to `/scratch` (`tmpfs`), flushes to `/logs` on a custom interval (default 12h + `SIGTERM`), and zstd-archives logs older than 30 days to `/archive`.
- **Optional custom TLS & lab Root CA** (`rustls`) and native **Prometheus `/metrics`** endpoint.

## Quick Start (Docker)

```bash
docker compose up -d --build
docker logs uem   # shows initial bootstrap admin password + admin Bearer token
```

Open `http://<host>:8090` for the Web GUI, or use `uem ctl --url http://<host>:8090 --token <uem_admin_...> status`.
