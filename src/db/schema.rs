//! The config database schema. `open` runs this batch; tables appear once, foreign keys
//! cascade discovery rows, and JSON columns carry the same defaults as the serde models.

use super::error::DbError;
use rusqlite::Connection;

pub(super) fn init(conn: &Connection) -> Result<(), DbError> {
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA foreign_keys = ON;
        PRAGMA busy_timeout = 5000;

        CREATE TABLE IF NOT EXISTS kv_settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS admin_users (
            username TEXT PRIMARY KEY,
            password_hash TEXT NOT NULL,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS backends (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            kind TEXT NOT NULL,
            base_url TEXT NOT NULL,
            api_key TEXT,
            enabled INTEGER NOT NULL DEFAULT 1,
            healthy INTEGER NOT NULL DEFAULT 0,
            last_seen_at TEXT,
            last_error TEXT,
            manual_voices_json TEXT NOT NULL DEFAULT '[]',
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS discovered_models (
            backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
            upstream_id TEXT NOT NULL,
            modality TEXT NOT NULL,
            context_length INTEGER,
            max_output_tokens INTEGER,
            raw_meta_json TEXT NOT NULL DEFAULT '{}',
            updated_at TEXT NOT NULL,
            PRIMARY KEY (backend_id, upstream_id)
        );

        CREATE TABLE IF NOT EXISTS discovered_voices (
            backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
            upstream_voice TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (backend_id, upstream_voice)
        );

        CREATE TABLE IF NOT EXISTS model_aliases (
            id TEXT PRIMARY KEY,
            alias_name TEXT NOT NULL UNIQUE,
            backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
            upstream_model TEXT NOT NULL,
            modality TEXT NOT NULL DEFAULT 'text',
            default_params_json TEXT NOT NULL DEFAULT '{}',
            input_modalities_json TEXT NOT NULL DEFAULT '[\"text\",\"image\"]',
            output_modalities_json TEXT NOT NULL DEFAULT '[\"text\"]',
            supported_parameters_json TEXT NOT NULL DEFAULT '[\"temperature\",\"top_p\",\"max_tokens\",\"stop\",\"seed\",\"tools\",\"tool_choice\"]',
            context_override INTEGER,
            enabled INTEGER NOT NULL DEFAULT 1
        );

        CREATE TABLE IF NOT EXISTS voice_aliases (
            id TEXT PRIMARY KEY,
            alias_name TEXT NOT NULL UNIQUE,
            backend_id TEXT NOT NULL REFERENCES backends(id) ON DELETE CASCADE,
            upstream_model TEXT,
            upstream_voice TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1
        );

        CREATE TABLE IF NOT EXISTS client_profiles (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            description TEXT,
            allow_all_models INTEGER NOT NULL DEFAULT 1,
            capture_bodies INTEGER NOT NULL DEFAULT 0,
            default_params_json TEXT NOT NULL DEFAULT '{}',
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS client_model_exposures (
            id TEXT PRIMARY KEY,
            client_id TEXT NOT NULL REFERENCES client_profiles(id) ON DELETE CASCADE,
            model_name TEXT NOT NULL,
            backend_id TEXT REFERENCES backends(id) ON DELETE CASCADE,
            upstream_model TEXT,
            input_modalities_json TEXT NOT NULL DEFAULT '[\"text\",\"image\"]',
            output_modalities_json TEXT NOT NULL DEFAULT '[\"text\"]',
            supported_parameters_json TEXT NOT NULL DEFAULT '[\"temperature\",\"top_p\",\"max_tokens\",\"stop\",\"seed\",\"tools\",\"tool_choice\"]',
            context_override INTEGER,
            param_overrides_json TEXT NOT NULL DEFAULT '{}',
            enabled INTEGER NOT NULL DEFAULT 1,
            UNIQUE(client_id, model_name)
        );

        CREATE TABLE IF NOT EXISTS api_keys (
            id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            role TEXT NOT NULL,
            client_id TEXT REFERENCES client_profiles(id) ON DELETE CASCADE,
            key_hash TEXT NOT NULL UNIQUE,
            key_prefix TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            last_used_at TEXT
        );

        CREATE TABLE IF NOT EXISTS video_jobs (
            job_id TEXT PRIMARY KEY,
            backend_id TEXT NOT NULL,
            client_id TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        ",
    )
    .map_err(|e| DbError::internal(format!("init config schema: {e}")))
}
