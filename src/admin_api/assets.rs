use axum::{
    http::{header, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Response},
};
use rust_embed::RustEmbed;

#[derive(RustEmbed)]
#[folder = "static/"]
struct WebAssets;

pub async fn serve_index() -> Response {
    match WebAssets::get("index.html") {
        Some(content) => {
            let html = String::from_utf8_lossy(&content.data)
                .replace("{{UEM_VERSION}}", env!("CARGO_PKG_VERSION"));
            let mut resp = Html(html).into_response();
            let h = resp.headers_mut();
            h.insert("x-frame-options", HeaderValue::from_static("DENY"));
            h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
            h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            h.insert("referrer-policy", HeaderValue::from_static("no-referrer"));
            h.insert(
                "content-security-policy",
                HeaderValue::from_static(
                    "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'",
                ),
            );
            resp
        }
        None => (StatusCode::NOT_FOUND, "UI missing").into_response(),
    }
}

pub async fn serve_style_css() -> Response {
    serve_static_asset("style.css", "text/css; charset=utf-8")
}

pub async fn serve_app_js() -> Response {
    serve_static_asset("app.js", "application/javascript; charset=utf-8")
}

fn serve_static_asset(path: &str, content_type: &'static str) -> Response {
    match WebAssets::get(path) {
        Some(content) => {
            let mut resp = content.data.into_owned().into_response();
            let h = resp.headers_mut();
            h.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
            h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
            h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
            resp
        }
        None => (StatusCode::NOT_FOUND, "asset missing").into_response(),
    }
}

