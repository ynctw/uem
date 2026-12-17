//! Per-Client Modules (PCM) JSON manifest loader and settings redaction helpers.
//! Reads `*.json` module definitions from `UEM_MODULES_DIR` (default `/data/modules`) on startup
//! and on-demand via `POST /api/admin/modules/refresh`.

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

const MAX_MANIFEST_BYTES: u64 = 256 * 1024;

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PcmFieldType {
    Text,
    Password,
    Number,
    Boolean,
    Select,
    Textarea,
    Json,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PcmFieldDef {
    pub key: String,
    pub label: String,
    #[serde(rename = "type")]
    pub field_type: PcmFieldType,
    #[serde(default)]
    pub default: Option<Value>,
    #[serde(default)]
    pub placeholder: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub options: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PcmManifest {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Optional built-in adapter identifier (e.g. `"owu"` to customize the Open WebUI card metadata).
    #[serde(default)]
    pub builtin: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub fields: Vec<PcmFieldDef>,
    #[serde(default)]
    pub notes: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoadedModule {
    pub file_name: String,
    pub manifest: PcmManifest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModuleLoadError {
    pub file_name: String,
    pub error: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ModuleScanResult {
    pub modules_dir: String,
    pub modules: Vec<LoadedModule>,
    pub errors: Vec<ModuleLoadError>,
}

#[derive(Clone)]
pub struct ModuleStore {
    modules_dir: PathBuf,
    cache: Arc<RwLock<ModuleScanResult>>,
}

impl ModuleStore {
    pub fn new(modules_dir: PathBuf) -> Self {
        let initial = scan_modules_dir(&modules_dir);
        Self {
            modules_dir,
            cache: Arc::new(RwLock::new(initial)),
        }
    }

    pub fn snapshot(&self) -> ModuleScanResult {
        self.cache
            .read()
            .map(|g| g.clone())
            .unwrap_or_else(|_| ModuleScanResult {
                modules_dir: self.modules_dir.display().to_string(),
                modules: Vec::new(),
                errors: vec![ModuleLoadError {
                    file_name: "<internal>".to_string(),
                    error: "module cache lock poisoned".to_string(),
                }],
            })
    }

    pub fn refresh(&self) -> ModuleScanResult {
        let fresh = scan_modules_dir(&self.modules_dir);
        if let Ok(mut g) = self.cache.write() {
            *g = fresh.clone();
        }
        fresh
    }

    pub fn find_manifest(&self, id: &str) -> Option<PcmManifest> {
        self.snapshot()
            .modules
            .into_iter()
            .find(|m| m.manifest.id == id)
            .map(|m| m.manifest)
    }
}

fn valid_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

fn validate_manifest(m: &PcmManifest) -> Result<(), String> {
    if !valid_identifier(&m.id) {
        return Err(
            "manifest 'id' must be 1..=64 lowercase ASCII letters, digits, '-' or '_'".to_string(),
        );
    }
    if m.name.trim().is_empty() {
        return Err("manifest 'name' cannot be empty".to_string());
    }
    let mut seen_keys = HashSet::new();
    for f in &m.fields {
        if !valid_identifier(&f.key) {
            return Err(format!(
                "field key '{}' must be 1..=64 lowercase ASCII letters, digits, '-' or '_'",
                f.key
            ));
        }
        if !seen_keys.insert(f.key.as_str()) {
            return Err(format!("duplicate field key '{}'", f.key));
        }
        if f.field_type == PcmFieldType::Select && f.options.is_empty() {
            return Err(format!(
                "select field '{}' must define at least one option",
                f.key
            ));
        }
        if let Some(def) = &f.default {
            validate_field_value(f, def)
                .map_err(|e| format!("invalid default for {e}"))?;
        }
    }
    Ok(())
}

fn validate_field_value(field: &PcmFieldDef, val: &Value) -> Result<(), String> {
    let key = &field.key;
    match field.field_type {
        PcmFieldType::Text | PcmFieldType::Textarea | PcmFieldType::Password => {
            if !val.is_string() {
                return Err(format!("field '{}' must be a string", key));
            }
        }
        PcmFieldType::Number => {
            if !val.is_number() {
                return Err(format!("field '{}' must be a number", key));
            }
        }
        PcmFieldType::Boolean => {
            if !val.is_boolean() {
                return Err(format!("field '{}' must be a boolean", key));
            }
        }
        PcmFieldType::Select => {
            let Some(s) = val.as_str() else {
                return Err(format!("field '{}' must be a string option", key));
            };
            if !field.options.iter().any(|o| o == s) {
                return Err(format!("field '{}' must be one of {:?}", key, field.options));
            }
        }
        PcmFieldType::Json => {}
    }
    Ok(())
}

pub fn scan_modules_dir(dir: &Path) -> ModuleScanResult {
    let mut res = ModuleScanResult {
        modules_dir: dir.display().to_string(),
        modules: Vec::new(),
        errors: Vec::new(),
    };

    let entries = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return res,
        Err(e) => {
            res.errors.push(ModuleLoadError {
                file_name: "<directory>".to_string(),
                error: format!("failed to read modules directory: {e}"),
            });
            return res;
        }
    };

    let mut files: Vec<(String, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if name.starts_with('.') || !name.to_ascii_lowercase().ends_with(".json") {
            continue;
        }
        if path.is_file() {
            files.push((name.to_string(), path));
        }
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut seen_ids = HashSet::new();
    let mut seen_owu_builtin = false;
    for (file_name, path) in files {
        let file = match fs::File::open(&path) {
            Ok(f) => f,
            Err(e) => {
                res.errors.push(ModuleLoadError {
                    file_name,
                    error: format!("open failed: {e}"),
                });
                continue;
            }
        };
        let mut buf = Vec::new();
        if let Err(e) = file.take(MAX_MANIFEST_BYTES + 1).read_to_end(&mut buf) {
            res.errors.push(ModuleLoadError {
                file_name,
                error: format!("read failed: {e}"),
            });
            continue;
        }
        if (buf.len() as u64) > MAX_MANIFEST_BYTES {
            res.errors.push(ModuleLoadError {
                file_name,
                error: format!("manifest exceeds {} byte limit", MAX_MANIFEST_BYTES),
            });
            continue;
        }
        let raw = match String::from_utf8(buf) {
            Ok(s) => s,
            Err(e) => {
                res.errors.push(ModuleLoadError {
                    file_name,
                    error: format!("manifest is not valid UTF-8: {e}"),
                });
                continue;
            }
        };
        let manifest: PcmManifest = match serde_json::from_str(&raw) {
            Ok(m) => m,
            Err(e) => {
                res.errors.push(ModuleLoadError {
                    file_name,
                    error: format!("invalid JSON manifest: {e}"),
                });
                continue;
            }
        };
        if let Err(e) = validate_manifest(&manifest) {
            res.errors.push(ModuleLoadError {
                file_name,
                error: e,
            });
            continue;
        }
        if manifest.builtin.as_deref() == Some("owu") {
            if seen_owu_builtin {
                res.errors.push(ModuleLoadError {
                    file_name,
                    error: "duplicate builtin 'owu' manifest".to_string(),
                });
                continue;
            }
            seen_owu_builtin = true;
        }
        if !seen_ids.insert(manifest.id.clone()) {
            res.errors.push(ModuleLoadError {
                file_name,
                error: format!("duplicate module id '{}'", manifest.id),
            });
            continue;
        }
        res.modules.push(LoadedModule {
            file_name,
            manifest,
        });
    }

    res.modules
        .sort_by(|a, b| a.manifest.id.cmp(&b.manifest.id));
    res
}

/// Returns `(redacted_values, has_secrets)` for API responses so `password` fields are never
/// leaked back over HTTP.
pub fn redact_module_values(
    manifest: &PcmManifest,
    stored: &Map<String, Value>,
) -> (Map<String, Value>, Vec<String>) {
    let mut out = Map::new();
    let mut has_secrets = Vec::new();
    for field in &manifest.fields {
        if field.field_type == PcmFieldType::Password {
            let present = stored
                .get(&field.key)
                .and_then(|v| v.as_str())
                .map(|s| !s.is_empty())
                .unwrap_or(false);
            if present {
                has_secrets.push(field.key.clone());
            }
        } else if let Some(v) = stored.get(&field.key) {
            out.insert(field.key.clone(), v.clone());
        } else if let Some(def) = &field.default {
            out.insert(field.key.clone(), def.clone());
        }
    }
    (out, has_secrets)
}

/// Validates and merges incoming module settings with previously stored values, preserving
/// `password` fields when omitted or blank unless explicitly listed in `clear_fields`.
pub fn merge_module_values(
    manifest: &PcmManifest,
    existing: &Map<String, Value>,
    incoming: &Map<String, Value>,
    clear_fields: &[String],
) -> Result<Map<String, Value>, String> {
    let clear_set: HashSet<&str> = clear_fields.iter().map(String::as_str).collect();
    let mut merged = Map::new();

    for field in &manifest.fields {
        let key = &field.key;
        if field.field_type == PcmFieldType::Password {
            if clear_set.contains(key.as_str()) {
                if field.required {
                    return Err(format!("field '{}' is required", key));
                }
                continue;
            }
            if let Some(v) = incoming.get(key) {
                let Some(s) = v.as_str() else {
                    return Err(format!("field '{}' must be a string", key));
                };
                if !s.is_empty() {
                    merged.insert(key.clone(), json!(s));
                    continue;
                }
            }
            if let Some(prev) = existing.get(key) {
                if prev.as_str().map(|s| !s.is_empty()).unwrap_or(false) {
                    merged.insert(key.clone(), prev.clone());
                    continue;
                }
            }
            if field.required {
                return Err(format!("field '{}' is required", key));
            }
            continue;
        }

        if clear_set.contains(key.as_str())
            || matches!(incoming.get(key), Some(Value::Null))
        {
            if field.required {
                return Err(format!("field '{}' is required", key));
            }
            continue;
        }

        let val = match incoming.get(key) {
            Some(v) => v.clone(),
            None => match existing.get(key).or(field.default.as_ref()) {
                Some(v) => v.clone(),
                None => {
                    if field.required {
                        return Err(format!("field '{}' is required", key));
                    }
                    continue;
                }
            },
        };

        validate_field_value(field, &val)?;
        if field.required
            && matches!(field.field_type, PcmFieldType::Text | PcmFieldType::Textarea)
            && val.as_str().map(|s| s.trim().is_empty()).unwrap_or(true)
        {
            return Err(format!("field '{}' is required", key));
        }
        merged.insert(key.clone(), val);
    }

    Ok(merged)
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn scans_valid_and_invalid_manifests_and_redacts_secrets() {
        let dir = std::env::temp_dir().join(format!("uem-pcm-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();

        fs::write(
            dir.join("cline.json"),
            r#"{
              "id": "cline-agent",
              "name": "Cline Coding Agent",
              "description": "Custom defaults for Cline",
              "fields": [
                {"key": "mode", "label": "Mode", "type": "select", "options": ["plan", "act"], "default": "plan"},
                {"key": "webhook_secret", "label": "Webhook Secret", "type": "password"}
              ]
            }"#,
        )
        .unwrap();
        fs::write(dir.join("broken.json"), "{ not valid json").unwrap();
        fs::write(dir.join("readme.txt"), "ignored").unwrap();

        let store = ModuleStore::new(dir.clone());
        let snap = store.snapshot();
        assert_eq!(snap.modules.len(), 1);
        assert_eq!(snap.modules[0].manifest.id, "cline-agent");
        assert_eq!(snap.errors.len(), 1);
        assert_eq!(snap.errors[0].file_name, "broken.json");

        let manifest = &snap.modules[0].manifest;
        let existing = Map::new();
        let mut inc = Map::new();
        inc.insert("mode".into(), json!("act"));
        inc.insert("webhook_secret".into(), json!("s3cr3t"));
        let saved = merge_module_values(manifest, &existing, &inc, &[]).unwrap();
        assert_eq!(saved.get("webhook_secret"), Some(&json!("s3cr3t")));

        let (redacted, has_secrets) = redact_module_values(manifest, &saved);
        assert!(!redacted.contains_key("webhook_secret"));
        assert_eq!(has_secrets, vec!["webhook_secret".to_string()]);

        // Re-saving without password preserves secret; clear_fields removes it.
        let mut inc2 = Map::new();
        inc2.insert("mode".into(), json!("plan"));
        let saved2 = merge_module_values(manifest, &saved, &inc2, &[]).unwrap();
        assert_eq!(saved2.get("webhook_secret"), Some(&json!("s3cr3t")));

        let saved3 =
            merge_module_values(manifest, &saved2, &inc2, &["webhook_secret".into()]).unwrap();
        assert!(!saved3.contains_key("webhook_secret"));

        let _ = fs::remove_dir_all(&dir);
    }
}
