//! Custom tracing utilities for HTTP requests
//!
//! This module provides custom tracing functions for detailed HTTP request/response logging
//! with a single span that gets enriched throughout the request lifecycle.
//!
//! The span keeps every field (headers, bodies, ...) for the OpenTelemetry
//! trace export. On stdout each request produces one compact completion line:
//! [`CompactFields`] leaves the bulky span fields out of the text output, and
//! header dumps go to DEBUG under the [`HEADERS_TARGET`] target, which stays
//! quiet unless RUST_LOG names it (e.g. `RUST_LOG=info,http_headers=debug`).

use axum::http::{HeaderMap, Request, Response};
use std::collections::HashMap;
use std::fmt::{self, Write as _};
use std::time::Duration;
use tower_http::classify::ServerErrorsFailureClass;
use tracing::field::{Field, Visit};
use tracing::{info_span, Level, Span};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FormatFields, FormattedFields};

/// Target for per-request header dumps (DEBUG). Kept at WARN by the env
/// filter unless RUST_LOG names it explicitly.
pub const HEADERS_TARGET: &str = "http_headers";

/// Span/event fields left out of the stdout text output. They are still
/// recorded on the span and exported with OpenTelemetry traces.
const STDOUT_SKIPPED_FIELDS: &[&str] = &[
    "request_headers",
    "response_headers",
    "request_body",
    "response_body",
    "route_params",
    "user_agent",
    "content_type",
    "content_length",
    "version",
];

/// Field formatter for the stdout fmt layer: like the default
/// `key=value key=value` format, minus [`STDOUT_SKIPPED_FIELDS`].
#[derive(Debug, Default, Clone, Copy)]
pub struct CompactFields;

struct CompactVisitor<'a, 'w> {
    writer: &'a mut Writer<'w>,
    first: bool,
    result: fmt::Result,
}

impl Visit for CompactVisitor<'_, '_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let name = field.name();
        if self.result.is_err() || STDOUT_SKIPPED_FIELDS.contains(&name) {
            return;
        }
        let sep = if self.first { "" } else { " " };
        self.first = false;
        self.result = if name == "message" {
            write!(self.writer, "{sep}{value:?}")
        } else {
            write!(self.writer, "{sep}{name}={value:?}")
        };
    }
}

impl<'w> FormatFields<'w> for CompactFields {
    fn format_fields<R: RecordFields>(&self, mut writer: Writer<'w>, fields: R) -> fmt::Result {
        let mut visitor = CompactVisitor {
            writer: &mut writer,
            first: true,
            result: Ok(()),
        };
        fields.record(&mut visitor);
        visitor.result
    }

    fn add_fields(
        &self,
        current: &'w mut FormattedFields<Self>,
        fields: &tracing::span::Record<'_>,
    ) -> fmt::Result {
        let mut added = String::new();
        self.format_fields(Writer::new(&mut added), fields)?;
        if added.is_empty() {
            return Ok(());
        }
        if !current.fields.is_empty() {
            current.fields.push(' ');
        }
        current.fields.write_str(&added)
    }
}

/// Extract user ID from auth-token cookie
fn extract_user_id<B>(request: &Request<B>) -> Option<String> {
    let cookie_header = request
        .headers()
        .get(axum::http::header::COOKIE)?
        .to_str()
        .ok()?;

    let auth_token = cookie_header
        .split(';')
        .map(|c| c.trim())
        .find_map(|cookie| {
            let parts: Vec<&str> = cookie.splitn(2, '=').collect();
            if parts.len() == 2 && parts[0] == "auth-token" {
                Some(parts[1].trim().to_string())
            } else {
                None
            }
        })?;

    if auth_token.is_empty() {
        return None;
    }

    let secret = match std::env::var("PAS_TKN") {
        Ok(s) => s,
        Err(_) => {
            tracing::debug!("PAS_TKN env var not set");
            return None;
        }
    };

    #[derive(serde::Deserialize)]
    struct Claims {
        user_id: String,
    }

    match jsonwebtoken::decode::<Claims>(
        &auth_token,
        &jsonwebtoken::DecodingKey::from_secret(secret.as_ref()),
        &jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256),
    ) {
        Ok(token_data) => Some(token_data.claims.user_id),
        Err(e) => {
            tracing::debug!("Failed to decode JWT token: {}", e);
            None
        }
    }
}

/// Creates a custom tracing span for HTTP requests with detailed context
pub fn make_custom_span<B>(request: &Request<B>) -> Span {
    let request_id = request
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown");
    let correlation_id = request
        .headers()
        .get("x-correlation-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown");

    let user_id = extract_user_id(request).unwrap_or_else(|| "anonymous".to_string());
    let method = request.method().as_str();
    let uri = request.uri();

    let span = info_span!(
        "http_request",
        method = method,
        uri = %uri.path(),
        query = ?uri.query(),
        version = ?request.version(),
        request_id = request_id,
        correlation_id = correlation_id,
        user_id = %user_id,
        user_agent = ?request.headers().get("user-agent"),
        content_type = ?request.headers().get("content-type"),
        content_length = ?request.headers().get("content-length"),
        request_headers = tracing::field::Empty,
        response_status = tracing::field::Empty,
        response_headers = tracing::field::Empty,
        latency_ms = tracing::field::Empty,
        error = tracing::field::Empty,
        error_type = tracing::field::Empty,
    );

    span
}

/// Headers as loggable strings, with credentials (cookies, set-cookie,
/// authorization, tokens, api keys) replaced by `[REDACTED]`.
fn redacted_headers(headers: &HeaderMap) -> HashMap<String, String> {
    headers
        .iter()
        .filter_map(|(name, value)| {
            let lower = name.as_str();
            let secret = ["authorization", "cookie", "token", "api-key", "secret"]
                .iter()
                .any(|s| lower.contains(s));
            if secret {
                Some((name.to_string(), "[REDACTED]".to_string()))
            } else {
                value
                    .to_str()
                    .ok()
                    .map(|v| (name.to_string(), v.to_string()))
            }
        })
        .collect()
}

/// Enriches the span with incoming HTTP request details
pub fn on_custom_request<B>(request: &Request<B>, span: &Span) {
    let headers = redacted_headers(request.headers());

    span.record("request_headers", tracing::field::debug(&headers));

    let _guard = span.enter();

    // Method, path, request_id and user_id are span fields, so they appear
    // on the completion line; only the header dump lives here, at DEBUG.
    tracing::debug!(
        target: HEADERS_TARGET,
        method = %request.method(),
        uri = %request.uri(),
        headers = ?headers,
        "Incoming HTTP request"
    );
}

/// Enriches the span with HTTP response details and latency
pub fn on_custom_response<B>(response: &Response<B>, latency: Duration, span: &Span) {
    let status = response.status();
    let latency_ms = latency.as_millis() as u64;

    let headers = redacted_headers(response.headers());

    span.record("response_status", status.as_u16());
    span.record("response_headers", tracing::field::debug(&headers));
    span.record("latency_ms", latency_ms);

    let log_level = match status.as_u16() {
        200..=299 => Level::INFO,
        300..=399 => Level::INFO,
        400..=499 => Level::WARN,
        500..=599 => Level::ERROR,
        _ => Level::INFO,
    };

    let _guard = span.enter();

    tracing::debug!(target: HEADERS_TARGET, headers = ?headers, "HTTP response headers");

    // One line per request. The enclosing span adds method, uri, query,
    // request_id, correlation_id and user_id on stdout.
    match log_level {
        Level::INFO => tracing::info!(
            status = status.as_u16(),
            latency_ms = latency_ms,
            "HTTP request completed successfully"
        ),
        Level::WARN => tracing::warn!(
            status = status.as_u16(),
            latency_ms = latency_ms,
            "HTTP request completed with client error"
        ),
        Level::ERROR => tracing::error!(
            status = status.as_u16(),
            latency_ms = latency_ms,
            "HTTP request completed with server error"
        ),
        _ => {}
    }
}

/// Enriches the span with failure details
pub fn on_custom_failure(error: ServerErrorsFailureClass, latency: Duration, span: &Span) {
    let latency_ms = latency.as_millis() as u64;

    let error_type = match &error {
        ServerErrorsFailureClass::StatusCode(code) => {
            format!("HTTP {}", code.as_u16())
        }
        ServerErrorsFailureClass::Error(_) => "Internal Error".to_string(),
    };

    span.record("error", tracing::field::debug(&error));
    span.record("error_type", &error_type);
    span.record("latency_ms", latency_ms);

    let _guard = span.enter();

    tracing::error!(
        error = ?error,
        latency_ms = latency_ms,
        error_type = error_type,
        "HTTP request failed"
    );
}

#[cfg(test)]
mod tests {
    use super::redacted_headers;
    use axum::http::{HeaderMap, HeaderValue};

    #[test]
    fn credentials_are_redacted() {
        let mut h = HeaderMap::new();
        h.insert(
            "set-cookie",
            HeaderValue::from_static("auth-token=secret.jwt"),
        );
        h.insert("authorization", HeaderValue::from_static("Bearer secret"));
        h.insert("api-key", HeaderValue::from_static("xkeysib-123"));
        h.insert("content-type", HeaderValue::from_static("application/json"));
        let out = redacted_headers(&h);
        for name in ["set-cookie", "authorization", "api-key"] {
            assert_eq!(out[name], "[REDACTED]");
        }
        assert_eq!(out["content-type"], "application/json");
    }
}
