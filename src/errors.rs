use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;
use std::collections::HashMap;

#[derive(thiserror::Error, Debug)]
pub enum AppError {
    #[error("Authentication failed: {0}")]
    Authentication(#[source] anyhow::Error),

    #[error("Database error: {0}")]
    Database(#[source] anyhow::Error),

    #[error("SeaORM error: {0}")]
    SeaORM(#[from] sea_orm::DbErr),

    #[error("Validation error: {0}")]
    Validation(String),

    #[error("Conflict error: {0}")]
    Conflict(String),

    #[error("External service error: {0}")]
    ExternalService(#[source] anyhow::Error),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Bad request: {0}")]
    BadRequest(String),

    #[error("Permission denied: {0}")]
    Permission(#[source] anyhow::Error),

    #[error("URL parsing error: {0}")]
    UrlParse(#[from] url::ParseError),

    #[error("Timeout error: {0}")]
    Timeout(#[from] tokio::time::error::Elapsed),

    #[error("An unexpected error occurred: {0}")]
    Unexpected(#[from] anyhow::Error), // Catch-all for other anyhow errors

    #[error("Validation errors")]
    ValidationErrors(HashMap<String, Vec<String>>),
}

/// True when no pooled Postgres connection became free within the acquire
/// timeout (Postgres down or the pool saturated): a temporary condition.
fn is_pool_timeout(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        matches!(
            c.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::PoolTimedOut)
        ) || matches!(
            c.downcast_ref::<sea_orm::DbErr>(),
            Some(sea_orm::DbErr::ConnectionAcquire(_))
        )
    })
}

const DB_UNAVAILABLE: &str = "Database temporarily unavailable, please retry";

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, client_message) = match &self {
            AppError::Database(e) | AppError::Unexpected(e) if is_pool_timeout(e) => {
                (StatusCode::SERVICE_UNAVAILABLE, DB_UNAVAILABLE.to_string())
            }
            AppError::SeaORM(sea_orm::DbErr::ConnectionAcquire(_)) => {
                (StatusCode::SERVICE_UNAVAILABLE, DB_UNAVAILABLE.to_string())
            }
            AppError::Authentication(e) => (StatusCode::UNAUTHORIZED, e.to_string()),
            AppError::Validation(msg) | AppError::BadRequest(msg) => {
                (StatusCode::BAD_REQUEST, msg.clone())
            }
            AppError::ValidationErrors(_) => {
                (StatusCode::BAD_REQUEST, "Validation failed".to_string())
            }
            AppError::UrlParse(e) => (StatusCode::BAD_REQUEST, format!("Invalid URL: {}", e)),
            AppError::NotFound(msg) => (StatusCode::NOT_FOUND, msg.clone()),
            AppError::Permission(e) => (StatusCode::FORBIDDEN, e.to_string()),
            AppError::Conflict(msg) => (StatusCode::CONFLICT, msg.clone()),
            // Server-side failures: the details (SQL, upstream bodies, internal
            // messages) go to the log only, never to the client.
            AppError::ExternalService(_) => (
                StatusCode::BAD_GATEWAY,
                "Upstream service error".to_string(),
            ),
            AppError::Timeout(_) => (
                StatusCode::GATEWAY_TIMEOUT,
                "Operation timed out".to_string(),
            ),
            AppError::Database(_) | AppError::SeaORM(_) | AppError::Unexpected(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal server error".to_string(),
            ),
        };

        if status.is_server_error() {
            tracing::error!(status = status.as_u16(), error = ?self, "request failed");
        } else {
            tracing::warn!(status = status.as_u16(), error = %self, "request rejected");
        }

        let mut body = json!({ "message": client_message, "status": status.as_u16() });
        if let AppError::ValidationErrors(errors) = &self {
            body["errors"] = json!(errors);
        }
        (status, Json(body)).into_response()
    }
}

impl From<sqlx::Error> for AppError {
    fn from(err: sqlx::Error) -> Self {
        match err {
            sqlx::Error::RowNotFound => AppError::NotFound("Database record not found".to_string()),
            _ => AppError::Database(anyhow::Error::new(err).context("SQLx operation failed")),
        }
    }
}

impl From<reqwest::Error> for AppError {
    fn from(err: reqwest::Error) -> Self {
        // reqwest's Display already names the URL and status.
        AppError::ExternalService(anyhow::Error::new(err).context("External HTTP request failed"))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    async fn status_and_body(err: AppError) -> (StatusCode, serde_json::Value) {
        let resp = err.into_response();
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn variants_map_to_http_status() {
        let cases = [
            (
                AppError::Authentication(anyhow::anyhow!("x")),
                StatusCode::UNAUTHORIZED,
            ),
            (AppError::Validation("x".into()), StatusCode::BAD_REQUEST),
            (AppError::BadRequest("x".into()), StatusCode::BAD_REQUEST),
            (AppError::NotFound("x".into()), StatusCode::NOT_FOUND),
            (
                AppError::Permission(anyhow::anyhow!("x")),
                StatusCode::FORBIDDEN,
            ),
            (AppError::Conflict("x".into()), StatusCode::CONFLICT),
            (
                AppError::ExternalService(anyhow::anyhow!("x")),
                StatusCode::BAD_GATEWAY,
            ),
            (
                AppError::Database(anyhow::anyhow!("x")),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                AppError::Unexpected(anyhow::anyhow!("x")),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (err, expected) in cases {
            let label = err.to_string();
            let (status, body) = status_and_body(err).await;
            assert_eq!(status, expected, "{label}");
            assert_eq!(body["status"], expected.as_u16());
        }
    }

    #[tokio::test]
    async fn validation_errors_carry_field_map() {
        let mut errors = HashMap::new();
        errors.insert("email".to_string(), vec!["required".to_string()]);
        let (status, body) = status_and_body(AppError::ValidationErrors(errors)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["errors"]["email"][0], "required");
    }

    #[test]
    fn row_not_found_becomes_not_found() {
        assert!(matches!(
            AppError::from(sqlx::Error::RowNotFound),
            AppError::NotFound(_)
        ));
        assert!(matches!(
            AppError::from(sqlx::Error::PoolTimedOut),
            AppError::Database(_)
        ));
    }
}
