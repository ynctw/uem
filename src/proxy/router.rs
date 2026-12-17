use super::{merge_json_obj, VIRTUAL_ADMIN_CLIENT_ID};
use crate::db::{Backend, ConfigDb, ConfigSnapshot};
use serde_json::json;
use crate::traits::{RouteDecision, RouteError, RouteRequestContext, RouteResolver};
use async_trait::async_trait;


/// v1 strict deterministic router operating entirely on the lock-free pre-indexed `ArcSwap` snapshot.
pub struct DeterministicRouteResolver {
    pub db: ConfigDb,
}

pub(super) fn find_enabled_backend<'a>(snap: &'a ConfigSnapshot, id: &str) -> Option<&'a Backend> {
    let &idx = snap.backends_by_id.get(id)?;
    let b = snap.backends.get(idx)?;
    if b.enabled {
        Some(b)
    } else {
        None
    }
}

/// Deterministic tie-breaker for duplicate `upstream_id`s across backends:
/// prefers the first enabled & healthy backend, falling back to the first enabled backend.
/// Every code path that maps an upstream id to a backend calls this, so listing and routing
/// always agree.
pub(crate) fn find_discovered_for_upstream<'a>(
    snap: &'a ConfigSnapshot,
    upstream_id: &str,
) -> Option<(&'a Backend, &'a crate::db::DiscoveredModel)> {
    let indices = snap.discovered_by_upstream.get(upstream_id)?;
    let mut fallback = None;
    for &idx in indices {
        let dm = &snap.discovered_models[idx];
        if let Some(b) = find_enabled_backend(snap, &dm.backend_id) {
            if b.healthy {
                return Some((b, dm));
            }
            if fallback.is_none() {
                fallback = Some((b, dm));
            }
        }
    }
    fallback
}

/// Why a voice alias is not usable for this caller.
pub(super) enum VoiceDeny {
    /// The alias pins a backend that is disabled or missing.
    BackendOffline,
    /// No exposure of this client reaches the alias backend and upstream model.
    NotExposed,
}

/// The single rule for voice alias access. `reachable` is `None` for a client with
/// `allow_all_models`, otherwise the `(backend_id, upstream_model)` pairs that client can reach. An
/// empty `upstream_model` in a pair means every model on that backend. Both the router and
/// `GET /v1/audio/voices` call this, so the voice list never shows a voice the caller cannot use.
pub(super) fn voice_access(
    snap: &ConfigSnapshot,
    reachable: Option<&[(String, String)]>,
    va: &crate::db::VoiceAlias,
) -> Result<(), VoiceDeny> {
    if find_enabled_backend(snap, &va.backend_id).is_none() {
        return Err(VoiceDeny::BackendOffline);
    }
    let Some(pairs) = reachable else {
        return Ok(());
    };
    let va_model = va.upstream_model.as_deref().filter(|s| !s.trim().is_empty());
    let allowed = pairs.iter().any(|(bid, um)| {
        *bid == va.backend_id && (um.is_empty() || va_model.map(|vm| vm == um).unwrap_or(true))
    });
    if allowed {
        Ok(())
    } else {
        Err(VoiceDeny::NotExposed)
    }
}

#[async_trait]
impl RouteResolver for DeterministicRouteResolver {
    async fn resolve(&self, ctx: &RouteRequestContext) -> Result<RouteDecision, RouteError> {
        let snap = self.db.snapshot();

        let (client_allow_all, client_default_params, client_name) =
            if ctx.client_id == VIRTUAL_ADMIN_CLIENT_ID {
                (true, json!({}), ctx.client_name.as_str())
            } else {
                let c = snap
                    .clients_by_id
                    .get(&ctx.client_id)
                    .and_then(|&i| snap.clients.get(i))
                    .filter(|c| c.enabled)
                    .ok_or_else(|| {
                        RouteError::Forbidden("unknown or disabled client profile".into())
                    })?;
                (c.allow_all_models, c.default_params.clone(), c.name.as_str())
            };

        let exposure = snap
            .exposures_by_client_model
            .get(&(ctx.client_id.clone(), ctx.requested_model.clone()))
            .and_then(|&i| snap.exposures.get(i));

        if !client_allow_all && exposure.is_none() {
            return Err(RouteError::Forbidden(format!(
                "model '{}' is not exposed to client '{}'",
                ctx.requested_model, client_name
            )));
        }

        let matched_alias = snap
            .model_aliases_by_name
            .get(&ctx.requested_model)
            .and_then(|&i| snap.model_aliases.get(i));

        // Match the alias without the enabled filter: a disabled backend must report
        // `BackendOffline`, not fall through to the model target and forward the alias name.
        let matched_voice_alias = if ctx.endpoint == "/v1/audio/speech" {
            ctx.requested_voice.as_ref().and_then(|v| {
                snap.voice_aliases_by_name
                    .get(v)
                    .and_then(|&i| snap.voice_aliases.get(i))
            })
        } else {
            None
        };

        // Strict precedence merge (lowest -> highest): client defaults -> model alias -> client exposure
        let mut merged_params = client_default_params;
        let uses_alias_params = match exposure {
            Some(ex) => !(ex.backend_id.is_some() && ex.upstream_model.is_some()),
            None => true,
        };
        if uses_alias_params {
            if let Some(a) = matched_alias {
                merge_json_obj(&mut merged_params, &a.default_params);
            }
        }
        if let Some(ex) = exposure {
            merge_json_obj(&mut merged_params, &ex.param_overrides);
        }

        // First resolve the model's natural target (exposure -> alias -> discovered)
        let model_target: Option<(String, String)> = if let Some(ex) = exposure {
            if let (Some(bid), Some(um)) = (&ex.backend_id, &ex.upstream_model) {
                Some((bid.clone(), um.clone()))
            } else if let Some(a) = matched_alias {
                Some((a.backend_id.clone(), a.upstream_model.clone()))
            } else {
                find_discovered_for_upstream(&snap, &ctx.requested_model)
                    .map(|(b, d)| (b.id.clone(), d.upstream_id.clone()))
            }
        } else if let Some(a) = matched_alias {
            Some((a.backend_id.clone(), a.upstream_model.clone()))
        } else {
            find_discovered_for_upstream(&snap, &ctx.requested_model)
                .map(|(b, d)| (b.id.clone(), d.upstream_id.clone()))
        };

        // Voice alias access uses the shared predicate, so the router and `GET /v1/audio/voices`
        // apply one rule.
        let reachable: Option<Vec<(String, String)>> = if client_allow_all {
            None
        } else {
            Some(model_target.iter().cloned().collect())
        };
        if let Some(va) = matched_voice_alias {
            if let Err(deny) = voice_access(&snap, reachable.as_deref(), va) {
                return Err(match deny {
                    VoiceDeny::BackendOffline => RouteError::BackendOffline(format!(
                        "voice alias '{}' targets a disabled or missing backend",
                        va.alias_name
                    )),
                    VoiceDeny::NotExposed => RouteError::Forbidden(format!(
                        "voice alias '{}' targets a backend or model not exposed to client '{}'",
                        va.alias_name, client_name
                    )),
                });
            }
        }

        // For /v1/audio/speech, honor voice alias backend pinning while respecting client isolation & model aliasing
        let (backend_id, upstream_model) = if ctx.endpoint == "/v1/audio/speech" {
            if let Some(va) = matched_voice_alias {
                let va_model = va.upstream_model.as_deref().filter(|s| !s.trim().is_empty());
                let um = va_model
                    .map(str::to_string)
                    .or_else(|| model_target.as_ref().map(|(_, m)| m.clone()))
                    .unwrap_or_else(|| ctx.requested_model.clone());
                (va.backend_id.clone(), um)
            } else if let Some((bid, um)) = model_target {
                (bid, um)
            } else {
                return Err(RouteError::NotFound(format!(
                    "model '{}' not found on any enabled backend",
                    ctx.requested_model
                )));
            }
        } else if let Some((bid, um)) = model_target {
            (bid, um)
        } else {
            return Err(RouteError::NotFound(format!(
                "model '{}' not found on any enabled backend",
                ctx.requested_model
            )));
        };

        let backend = find_enabled_backend(&snap, &backend_id).ok_or_else(|| {
            RouteError::BackendOffline(format!("backend '{}' is disabled or missing", backend_id))
        })?;

        let upstream_voice = matched_voice_alias
            .map(|va| va.upstream_voice.clone())
            .or_else(|| ctx.requested_voice.clone());

        Ok(RouteDecision {
            backend_id: backend.id.clone(),
            backend_name: backend.name.clone(),
            backend_base_url: backend.base_url.clone(),
            backend_api_key: backend.api_key.clone(),
            upstream_model,
            upstream_voice,
            param_overrides: merged_params,
            resolver_note: Some("deterministic".to_string()),
        })
    }
}
