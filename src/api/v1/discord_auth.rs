use crate::api::common::middleware::AuthUser;
use crate::api::v1::oauth::oauth_http_client;
use crate::api::v1::oauth::{finish_oauth_login, verify_state, ProviderGrant};
use axum::http::HeaderMap;
use axum::{
    extract::{Query, State},
    response::IntoResponse,
    Json,
};
use oauth2::{AuthorizationCode, TokenResponse};
use serde::{Deserialize, Serialize};
use tower_cookies::Cookies;

use crate::{
    api::{
        common::ApiResponse,
        v1::oauth::{fetch_user_profile, AuthRequest, OAuthProvider, Session},
    },
    errors::AppError,
    InnerState,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SocialLoginSessionStatus {
    pub connected: bool,
    pub provider: String,
    pub expired: bool,
    pub expires_at: String,
}

#[derive(Debug, Deserialize)]
pub struct AuthQueryParams {
    pub origin: Option<String>,
}

#[tracing::instrument(name = "Discord OAuth callback", skip(cookies, inner, query), fields(code_length = query.code.len()))]
pub async fn discord_callback(
    cookies: Cookies,
    headers: HeaderMap,
    State(inner): State<InnerState>,
    Query(query): Query<AuthRequest>,
) -> Result<impl IntoResponse, AppError> {
    verify_state(&cookies, query.state.as_deref())?;

    let token = inner
        .oauth_clients
        .discord
        .exchange_code(AuthorizationCode::new(query.code))
        .request_async(oauth_http_client())
        .await
        .map_err(|e| {
            // Display, not Debug: a parse failure's Debug includes the raw
            // token response body.
            tracing::error!("Discord token exchange failed: {e}");
            AppError::ExternalService(anyhow::anyhow!("Failed to exchange authorization code"))
        })?;
    let access_token = token.access_token().secret();
    let profile =
        fetch_user_profile(access_token, &OAuthProvider::Discord, &inner.http_client).await?;

    let grant = ProviderGrant {
        provider: OAuthProvider::Discord,
        profile_email: profile.email,
        access_token,
        refresh_token: token.refresh_token().map_or("", |t| t.secret()),
        expires_at: crate::api::v1::auth::calculate_token_expiry(token.expires_in()).await,
    };
    finish_oauth_login(
        &inner,
        &cookies,
        &headers,
        query.state.as_deref(),
        grant,
        "/dashboard",
    )
    .await
}

#[tracing::instrument(name = "Discord login initiation", skip_all)]
pub async fn discord_login(
    cookies: Cookies,
    State(inner): State<InnerState>,
    Query(params): Query<AuthQueryParams>,
) -> Result<impl IntoResponse, AppError> {
    Ok(crate::api::v1::oauth::start_login(
        &inner.oauth_clients.discord,
        &OAuthProvider::Discord,
        params.origin,
        &cookies,
    ))
}

#[tracing::instrument(name = "Check Discord session", skip(inner))]
pub async fn check_discord_session(
    State(inner): State<InnerState>,
    AuthUser { user_id, .. }: AuthUser,
) -> Result<Json<ApiResponse<SocialLoginSessionStatus>>, AppError> {
    social_session_status(&inner.db, &user_id, "discord").await
}

/// Whether the user has linked `provider`, and whether its token expired.
pub async fn social_session_status(
    db: &sqlx::PgPool,
    user_id: &str,
    provider: &str,
) -> Result<Json<ApiResponse<SocialLoginSessionStatus>>, AppError> {
    let session: Option<Session> = sqlx::query_as::<_, Session>(
        "SELECT expires_at FROM sessions WHERE user_id = $1 AND provider = $2",
    )
    .bind(user_id)
    .bind(provider)
    .fetch_optional(db)
    .await?;
    Ok(Json(match session {
        Some(session) => ApiResponse::success(SocialLoginSessionStatus {
            connected: true,
            provider: provider.to_string(),
            expired: session.expires_at < chrono::Utc::now(),
            expires_at: session.expires_at.to_rfc3339(),
        }),
        None => ApiResponse::error(format!("No {} session found", provider)),
    }))
}

#[tracing::instrument(name = "Disconnect Discord session", skip(inner))]
pub async fn disconnect_discord(
    State(inner): State<InnerState>,
    AuthUser { email, .. }: AuthUser,
) -> Result<Json<ApiResponse<String>>, AppError> {
    let InnerState { db, .. } = inner;

    sqlx::query(
        "DELETE FROM sessions WHERE user_id = (SELECT id FROM users WHERE email = $1 LIMIT 1) AND provider = 'discord'",
    )
    .bind(&email)
    .execute(&db)
    .await?;

    tracing::info!("Discord session disconnected for user: {}", email);
    Ok(Json(ApiResponse::success(
        "Discord session disconnected successfully".to_string(),
    )))
}
