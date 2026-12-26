//! Custom tracing utilities for HTTP requests
//!
//! This module provides custom tracing functions for detailed HTTP request/response logging
//! with a single span that gets enriched throughout the request lifecycle.

use axum::http::{HeaderMap, Request, Response};
use std::collections::HashMap;
use std::time::Duration;
use tower_http::classify::ServerErrorsFailureClass;
use tracing::{info_span, Level, Span};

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

    tracing::debug!("Creating custom span for request: {}", request_id);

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

    tracing::info!(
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

    match log_level {
        Level::INFO => tracing::info!(
            status = %status,
            latency_ms = latency_ms,
            headers = ?headers,
            "HTTP request completed successfully"
        ),
        Level::WARN => tracing::warn!(
            status = %status,
            latency_ms = latency_ms,
            headers = ?headers,
            "HTTP request completed with client error"
        ),
        Level::ERROR => tracing::error!(
            status = %status,
            latency_ms = latency_ms,
            headers = ?headers,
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
