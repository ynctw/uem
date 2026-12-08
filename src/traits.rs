#![allow(dead_code)] // Extension-seam fields/variants reserved for future decision-model router & safety shim

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

/// Context passed into `RouteResolver` for every incoming inference request.
/// Kept self-contained so a future decision-model router can inspect client,
/// endpoint, requested model, headers, or request payload without changing proxy.rs.
#[derive(Debug, Clone)]
pub struct RouteRequestContext {
    pub request_id: String,
    pub client_id: String,
    pub client_name: String,
    pub endpoint: String,
    pub requested_model: String,
    pub requested_voice: Option<String>,
    pub headers: HashMap<String, String>,
    pub payload_preview: Option<Value>,
}

/// Resolved deterministic upstream target returned by a `RouteResolver`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteDecision {
    pub backend_id: String,
    pub backend_name: String,
    pub backend_base_url: String,
    pub backend_api_key: Option<String>,
    pub upstream_model: String,
    pub upstream_voice: Option<String>,
    pub param_overrides: Value,
    pub resolver_note: Option<String>,
}

#[derive(Debug, Clone)]
pub enum RouteError {
    NotFound(String),
    Forbidden(String),
    BackendOffline(String),
    Internal(String),
}

/// Extension seam for request routing.
/// v1 uses `DeterministicRouteResolver` (strict manual alias/passthrough resolution).
/// Future versions can plug in a `DecisionModelRouteResolver` implementing this trait
/// without modifying the HTTP/SSE proxy layer.
#[async_trait]
pub trait RouteResolver: Send + Sync {
    /// Return true only if this resolver inspects `ctx.payload_preview` or `ctx.headers`,
    /// avoiding unnecessary per-request JSON cloning on the deterministic hot path.
    fn needs_payload_preview(&self) -> bool {
        false
    }

    async fn resolve(&self, ctx: &RouteRequestContext) -> Result<RouteDecision, RouteError>;
}

/// Outcome of `TrafficInterceptor::pre_forward`.
#[derive(Debug, Clone)]
pub enum InterceptAction {
    /// Forward request body as-is (or modified).
    Allow(Option<Value>),
    /// Reject request before it reaches any upstream backend (future safety shim seam).
    Block { status: u16, reason: String },
}

/// Extension seam for inspecting/modifying traffic before forwarding and after response.
/// v1 ships `NoopInterceptor` (body capture is handled orthogonally by Telemetry);
/// a future decision-model safety shim implements this trait directly.
#[async_trait]
pub trait TrafficInterceptor: Send + Sync {
    /// Return true only if `pre_forward` or `post_response` inspects request/response bodies.
    fn needs_body(&self) -> bool {
        false
    }

    /// Called after routing and after the model, voice, and parameter merge. The `body` UEM
    /// passes is the final payload for JSON requests. An `Allow(Some(payload))` return value is
    /// forwarded unchanged: it is the last word on the request body. For multipart requests UEM
    /// has no whole-body value; a returned object's scalar keys are applied as forced fields and
    /// override every other source.
    async fn pre_forward(
        &self,
        _ctx: &RouteRequestContext,
        _decision: &RouteDecision,
        _body: Option<&Value>,
    ) -> InterceptAction {
        InterceptAction::Allow(None)
    }

    async fn post_response(
        &self,
        _ctx: &RouteRequestContext,
        _decision: &RouteDecision,
        _status: u16,
        _response_preview: Option<&str>,
    ) {
    }
}

pub struct NoopInterceptor;

#[async_trait]
impl TrafficInterceptor for NoopInterceptor {}
