//! Row and snapshot types. The serde defaults here keep hand-written admin JSON small.

use crate::defaults::{
    default_input_modalities, default_output_modalities, default_supported_parameters,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;

fn default_true() -> bool {
    true
}

fn default_text_modality() -> String {
    "text".to_string()
}

fn default_json_object() -> Value {
    json!({})
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Backend {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub base_url: String,
    #[serde(skip_serializing, default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub has_api_key: bool,
    pub enabled: bool,
    pub healthy: bool,
    pub last_seen_at: Option<String>,
    pub last_error: Option<String>,
    pub manual_voices: Vec<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredModel {
    pub backend_id: String,
    pub upstream_id: String,
    pub modality: String,
    pub context_length: Option<i64>,
    pub max_output_tokens: Option<i64>,
    pub raw_meta: Value,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredVoice {
    pub backend_id: String,
    pub upstream_voice: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelAlias {
    #[serde(default)]
    pub id: String,
    pub alias_name: String,
    pub backend_id: String,
    pub upstream_model: String,
    #[serde(default = "default_text_modality")]
    pub modality: String,
    #[serde(default = "default_json_object")]
    pub default_params: Value,
    #[serde(default = "default_input_modalities")]
    pub input_modalities: Vec<String>,
    #[serde(default = "default_output_modalities")]
    pub output_modalities: Vec<String>,
    #[serde(default = "default_supported_parameters")]
    pub supported_parameters: Vec<String>,
    #[serde(default)]
    pub context_override: Option<i64>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoiceAlias {
    #[serde(default)]
    pub id: String,
    pub alias_name: String,
    pub backend_id: String,
    #[serde(default)]
    pub upstream_model: Option<String>,
    pub upstream_voice: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientProfile {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default = "default_true")]
    pub allow_all_models: bool,
    #[serde(default)]
    pub capture_bodies: bool,
    #[serde(default = "default_json_object")]
    pub default_params: Value,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientModelExposure {
    #[serde(default)]
    pub id: String,
    pub client_id: String,
    pub model_name: String,
    #[serde(default)]
    pub backend_id: Option<String>,
    #[serde(default)]
    pub upstream_model: Option<String>,
    #[serde(default = "default_input_modalities")]
    pub input_modalities: Vec<String>,
    #[serde(default = "default_output_modalities")]
    pub output_modalities: Vec<String>,
    #[serde(default = "default_supported_parameters")]
    pub supported_parameters: Vec<String>,
    #[serde(default)]
    pub context_override: Option<i64>,
    #[serde(default = "default_json_object")]
    pub param_overrides: Value,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyRecord {
    pub id: String,
    pub name: String,
    pub role: String,
    pub client_id: Option<String>,
    #[serde(skip_serializing)]
    pub key_hash: String,
    pub key_prefix: String,
    pub enabled: bool,
    pub created_at: String,
    pub last_used_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OwuConfig {
    pub enabled: bool,
    pub base_url: String,
    #[serde(skip_serializing, default)]
    pub api_key: String,
    #[serde(default)]
    pub has_api_key: bool,
    #[serde(skip_serializing, default)]
    pub clear_api_key: bool,
    pub client_id: Option<String>,
    pub compact_ratio: f64,
    pub sync_capabilities: bool,
    pub last_sync_at: Option<String>,
    pub last_sync_status: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DynamicSettings {
    pub global_capture_bodies: bool,
    pub flush_interval_minutes: u64,
    pub archive_after_days: u64,
    pub poll_interval_seconds: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LoggingStorageConfig {
    #[serde(default)]
    pub logging_enabled: bool,
    #[serde(default)]
    pub scratch_path: String,
    #[serde(default)]
    pub log_path: String,
    #[serde(default)]
    pub scratch_verified_path: Option<String>,
    #[serde(default)]
    pub scratch_verified_resolved: Option<String>,
    #[serde(default)]
    pub scratch_verified_fs: Option<String>,
    #[serde(default)]
    pub scratch_verified_at: Option<String>,
    #[serde(default)]
    pub log_verified_path: Option<String>,
    #[serde(default)]
    pub log_verified_resolved: Option<String>,
    #[serde(default)]
    pub log_verified_fs: Option<String>,
    #[serde(default)]
    pub log_verified_at: Option<String>,
}

impl LoggingStorageConfig {
    pub fn scratch_is_verified(&self) -> bool {
        let cur = self.scratch_path.trim();
        !cur.is_empty() && self.scratch_verified_path.as_deref() == Some(cur)
    }

    pub fn log_is_verified(&self) -> bool {
        let cur = self.log_path.trim();
        !cur.is_empty() && self.log_verified_path.as_deref() == Some(cur)
    }

    pub fn both_verified(&self) -> bool {
        self.scratch_is_verified() && self.log_is_verified()
    }
}

/// Lock-free, pre-indexed in-memory snapshot for the inference hot path
/// (zero SQLite queries and zero per-request HashMap allocations per /v1/* request).
#[derive(Debug, Clone)]
pub struct ConfigSnapshot {
    pub session_secret: String,
    pub settings: DynamicSettings,
    /// Open WebUI integration config. Part of the snapshot so no read of it needs the connection
    /// lock.
    pub owu: OwuConfig,
    pub backends: Vec<Backend>,
    pub discovered_models: Vec<DiscoveredModel>,
    pub discovered_voices: Vec<DiscoveredVoice>,
    pub model_aliases: Vec<ModelAlias>,
    pub voice_aliases: Vec<VoiceAlias>,
    pub clients: Vec<ClientProfile>,
    pub exposures: Vec<ClientModelExposure>,
    pub api_keys_by_hash: HashMap<String, ApiKeyRecord>,
    // Pre-indexed O(1) lookup tables
    pub backends_by_id: HashMap<String, usize>,
    pub clients_by_id: HashMap<String, usize>,
    pub model_aliases_by_name: HashMap<String, usize>,
    pub voice_aliases_by_name: HashMap<String, usize>,
    pub exposures_by_client_model: HashMap<(String, String), usize>,
    pub discovered_by_upstream: HashMap<String, Vec<usize>>,
}
