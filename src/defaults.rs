//! Single source for the shared catalogue defaults. The database serde defaults, the CLI
//! templates, the model list, the Open WebUI sync, and the admin GUI all read these values.
//! `GET /api/admin/status` publishes them under `defaults` so the GUI cannot drift.

pub const DEFAULT_SUPPORTED_PARAMETERS: [&str; 7] = [
    "temperature",
    "top_p",
    "max_tokens",
    "stop",
    "seed",
    "tools",
    "tool_choice",
];

pub fn default_supported_parameters() -> Vec<String> {
    DEFAULT_SUPPORTED_PARAMETERS
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}

pub fn default_input_modalities() -> Vec<String> {
    vec!["text".to_string(), "image".to_string()]
}

pub fn default_output_modalities() -> Vec<String> {
    vec!["text".to_string()]
}

/// Architecture modalities implied by a discovered modality label.
pub fn modalities_for_modality(modality: &str) -> (Vec<String>, Vec<String>) {
    match modality {
        "embedding" => (vec!["text".into()], vec!["text".into()]),
        "tts" => (vec!["text".into()], vec!["audio".into()]),
        "asr" => (vec!["audio".into()], vec!["text".into()]),
        "image" => (vec!["text".into(), "image".into()], vec!["image".into()]),
        "video" => (vec!["text".into(), "image".into()], vec!["video".into()]),
        _ => (vec!["text".into(), "image".into()], vec!["text".into()]),
    }
}

/// The same table as a JSON object, for `/api/admin/status`.
pub fn defaults_json() -> serde_json::Value {
    let mut modality_map = serde_json::Map::new();
    for m in ["embedding", "tts", "asr", "image", "video", "text"] {
        let (i, o) = modalities_for_modality(m);
        modality_map.insert(
            m.to_string(),
            serde_json::json!({ "input": i, "output": o }),
        );
    }
    serde_json::json!({
        "supported_parameters": DEFAULT_SUPPORTED_PARAMETERS,
        "input_modalities": default_input_modalities(),
        "output_modalities": default_output_modalities(),
        "modalities_by_modality": modality_map,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_modality_is_the_fallback() {
        assert_eq!(
            modalities_for_modality("unknown-kind"),
            modalities_for_modality("text")
        );
        assert_eq!(default_output_modalities(), vec!["text".to_string()]);
        assert_eq!(default_supported_parameters().len(), 7);
    }
}
