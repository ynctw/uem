use super::router::{find_discovered_for_upstream, find_enabled_backend, voice_access};
use super::{resolve_client, AppState};
use crate::discovery::build_enriched_model_json;
use axum::{
    extract::State,
    http::HeaderMap,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub async fn handle_list_models(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };

    let snap = state.db.snapshot();
    let enabled_backends: HashMap<&str, &str> = snap
        .backends
        .iter()
        .filter(|b| b.enabled)
        .map(|b| (b.id.as_str(), b.name.as_str()))
        .collect();

    let mut data: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for ex in snap
        .exposures
        .iter()
        .filter(|e| e.enabled && e.client_id == client.id)
    {
        let pinned_explicit = ex.backend_id.is_some() && ex.upstream_model.is_some();
        if let Some(ref bid) = ex.backend_id {
            if !enabled_backends.contains_key(bid.as_str()) {
                continue;
            }
        }
        let alias = if pinned_explicit {
            None
        } else {
            snap.model_aliases_by_name
                .get(&ex.model_name)
                .and_then(|&i| snap.model_aliases.get(i))
        };
        if let Some(a) = alias {
            if !enabled_backends.contains_key(a.backend_id.as_str()) {
                continue;
            }
        }
        // Same pick as the router. A pinned or aliased pair matches exactly. The name-only
        // fallback uses the healthy-first helper so listing and routing never diverge.
        let disc = if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
            snap
                .discovered_models
                .iter()
                .find(|d| &d.backend_id == bid && &d.upstream_id == um)
        } else if let Some(a) = alias {
            snap
                .discovered_models
                .iter()
                .find(|d| d.backend_id == a.backend_id && d.upstream_id == a.upstream_model)
        } else {
            find_discovered_for_upstream(&snap, &ex.model_name).map(|(_, d)| d)
        };

        if !pinned_explicit && alias.is_none() && disc.is_none() {
            continue;
        }

        let ctx = ex
            .context_override
            .or_else(|| alias.and_then(|a| a.context_override))
            .or_else(|| disc.and_then(|d| d.context_length));
        let max_out = disc.and_then(|d| d.max_output_tokens);
        let modality = if let Some(a) = alias {
            a.modality.clone()
        } else if let Some(d) = disc {
            d.modality.clone()
        } else {
            // Pinned pair with no discovery row yet: infer from the backend kind.
            let kind = ex
                .backend_id
                .as_deref()
                .and_then(|bid| find_enabled_backend(&snap, bid))
                .map(|b| b.kind.as_str())
                .unwrap_or_default();
            let upstream = ex
                .upstream_model
                .as_deref()
                .unwrap_or(ex.model_name.as_str());
            crate::discovery::infer_modality(kind, upstream)
        };
        // A pinned exposure names its backend even before discovery fills in a row.
        let owner = disc
            .map(|d| d.backend_id.as_str())
            .or_else(|| alias.map(|a| a.backend_id.as_str()))
            .or(ex.backend_id.as_deref())
            .and_then(|bid| enabled_backends.get(bid).copied())
            .unwrap_or("uem");

        data.push(build_enriched_model_json(
            &ex.model_name,
            owner,
            &modality,
            ctx,
            max_out,
            &ex.input_modalities,
            &ex.output_modalities,
            &ex.supported_parameters,
        ));
        seen.insert(ex.model_name.clone());
    }

    if client.allow_all_models {
        for a in snap
            .model_aliases
            .iter()
            .filter(|a| a.enabled && enabled_backends.contains_key(a.backend_id.as_str()))
        {
            if seen.contains(&a.alias_name) {
                continue;
            }
            let disc = snap
                .discovered_models
                .iter()
                .find(|d| d.backend_id == a.backend_id && d.upstream_id == a.upstream_model);
            let ctx = a
                .context_override
                .or_else(|| disc.and_then(|d| d.context_length));
            let owner = enabled_backends
                .get(a.backend_id.as_str())
                .copied()
                .unwrap_or("uem");
            data.push(build_enriched_model_json(
                &a.alias_name,
                owner,
                &a.modality,
                ctx,
                disc.and_then(|d| d.max_output_tokens),
                &a.input_modalities,
                &a.output_modalities,
                &a.supported_parameters,
            ));
            seen.insert(a.alias_name.clone());
        }

        let default_params_list = crate::defaults::default_supported_parameters();

        let mut listed_upstreams: HashSet<&str> = HashSet::new();
        for d in &snap.discovered_models {
            if seen.contains(&d.upstream_id) || !listed_upstreams.insert(d.upstream_id.as_str()) {
                continue;
            }
            // List the row the router would pick: first healthy enabled backend, else first
            // enabled backend.
            let Some((backend, dm)) = find_discovered_for_upstream(&snap, &d.upstream_id) else {
                continue;
            };
            let (in_m, out_m) = crate::defaults::modalities_for_modality(dm.modality.as_str());
            data.push(build_enriched_model_json(
                &dm.upstream_id,
                &backend.name,
                &dm.modality,
                dm.context_length,
                dm.max_output_tokens,
                &in_m,
                &out_m,
                &default_params_list,
            ));
        }
    }

    Json(json!({ "object": "list", "data": data })).into_response()
}

/// `GET /v1/audio/voices` and `GET /v1/voices` — unified downstream voice schema scoped to enabled backends & client access.
pub async fn handle_list_voices(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response {
    let client = match resolve_client(&state, &headers) {
        Ok(c) => c,
        Err(r) => return r,
    };

    let snap = state.db.snapshot();
    // Match DeterministicRouteResolver::resolve: any enabled backend may serve voices via
    // voice aliases, manual_voices, or discovered_voices regardless of backend kind.
    let enabled_tts_ids: HashSet<&str> = snap
        .backends
        .iter()
        .filter(|b| b.enabled)
        .map(|b| b.id.as_str())
        .collect();

    // The same `(backend_id, upstream_model)` pairs the router uses for voice access. An empty
    // `upstream_model` means every model on that backend.
    let reachable: Option<Vec<(String, String)>> = if client.allow_all_models {
        None
    } else {
        let mut pairs: Vec<(String, String)> = Vec::new();
        for ex in snap
            .exposures
            .iter()
            .filter(|e| e.enabled && e.client_id == client.id)
        {
            if let Some(ref bid) = ex.backend_id {
                if enabled_tts_ids.contains(bid.as_str()) {
                    pairs.push((bid.clone(), ex.upstream_model.clone().unwrap_or_default()));
                }
            } else if let Some(a) = snap
                .model_aliases_by_name
                .get(&ex.model_name)
                .and_then(|&i| snap.model_aliases.get(i))
            {
                if enabled_tts_ids.contains(a.backend_id.as_str()) {
                    pairs.push((a.backend_id.clone(), a.upstream_model.clone()));
                }
            } else if let Some((b, d)) = find_discovered_for_upstream(&snap, &ex.model_name) {
                if enabled_tts_ids.contains(b.id.as_str()) {
                    pairs.push((b.id.clone(), d.upstream_id.clone()));
                }
            }
        }
        Some(pairs)
    };

    let backend_allowed = |bid: &str| {
        enabled_tts_ids.contains(bid)
            && reachable
                .as_ref()
                .map(|pairs| pairs.iter().any(|(b, _)| b == bid))
                .unwrap_or(true)
    };

    let mut voices: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    for va in snap.voice_aliases.iter().filter(|v| v.enabled) {
        if !backend_allowed(&va.backend_id) {
            continue;
        }
        // A voice the caller cannot use must not appear in this list.
        if voice_access(&snap, reachable.as_deref(), va).is_err() {
            continue;
        }
        voices.push(json!({
            "id": va.alias_name,
            "name": va.alias_name,
            "upstream_voice": va.upstream_voice,
            "upstream_model": va.upstream_model,
            "backend_id": va.backend_id,
            "aliased": true
        }));
        seen.insert(va.alias_name.clone());
    }

    for b in snap.backends.iter().filter(|b| backend_allowed(&b.id)) {
        for v in &b.manual_voices {
            if seen.insert(v.clone()) {
                voices.push(json!({
                    "id": v,
                    "name": v,
                    "backend_id": b.id,
                    "aliased": false
                }));
            }
        }
    }

    for dv in snap
        .discovered_voices
        .iter()
        .filter(|dv| backend_allowed(&dv.backend_id))
    {
        if seen.insert(dv.upstream_voice.clone()) {
            voices.push(json!({
                "id": dv.upstream_voice,
                "name": dv.upstream_voice,
                "backend_id": dv.backend_id,
                "aliased": false
            }));
        }
    }

    Json(json!({ "object": "list", "voices": voices, "data": voices })).into_response()
}
