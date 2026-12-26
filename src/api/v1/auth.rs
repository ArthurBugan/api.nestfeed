use crate::api::common::middleware::AuthUser;
use crate::api::v1::oauth::{finish_oauth_login, verify_state, ProviderGrant};
use axum::http::HeaderMap;
use axum::{
    extract::{Query, State},
    response::IntoResponse,
    Json,
};
use chrono::{Duration, Utc};

use crate::api::v1::oauth::{oauth_http_client, BasicClient};
use oauth2::{AuthorizationCode, RefreshToken, TokenResponse};
use serde_json::{json, Value};
use sqlx::{PgPool, Row};

use tower_cookies::Cookies;

use crate::{
    api::{
        common::ApiResponse,
        v1::{
            discord_auth::{social_session_status, SocialLoginSessionStatus},
            oauth::{fetch_user_profile, update_user_session, AuthRequest, OAuthProvider},
        },
    },
    errors::AppError,
    InnerState,
};

use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct AuthQueryParams {
    pub origin: Option<String>,
}

#[tracing::instrument(name = "Google OAuth callback", skip(inner, query, cookies), fields(code_length = query.code.len()))]
pub async fn google_callback(
    cookies: Cookies,
    headers: HeaderMap,
    State(inner): State<InnerState>,
    Query(query): Query<AuthRequest>,
) -> Result<impl IntoResponse, AppError> {
    verify_state(&cookies, query.state.as_deref())?;

    let token = inner
        .oauth_clients
        .google
        .exchange_code(AuthorizationCode::new(query.code))
        .request_async(oauth_http_client())
        .await
        .map_err(|e| {
            // Display, not Debug: a parse failure's Debug includes the raw
            // token response body.
            tracing::error!("Google token exchange failed: {e}");
            AppError::ExternalService(anyhow::anyhow!("Failed to exchange authorization code"))
        })?;
    let access_token = token.access_token().secret();
    let refresh_token = token
        .refresh_token()
        .ok_or_else(|| AppError::Validation(String::from("Google returned no refresh token")))?;
    let profile =
        fetch_user_profile(access_token, &OAuthProvider::Google, &inner.http_client).await?;

    let grant = ProviderGrant {
        provider: OAuthProvider::Google,
        profile_email: profile.email,
        access_token,
        refresh_token: refresh_token.secret(),
        expires_at: calculate_token_expiry(token.expires_in()).await,
    };
    finish_oauth_login(
        &inner,
        &cookies,
        &headers,
        query.state.as_deref(),
        grant,
        "/dashboard/groups",
    )
    .await
}

#[tracing::instrument(name = "Calculate token expiry", fields(expires_in_seconds = expires_in.as_ref().map(|d| d.as_secs())))]
pub async fn calculate_token_expiry(
    expires_in: Option<std::time::Duration>,
) -> chrono::NaiveDateTime {
    match expires_in {
        Some(secs) => {
            let duration = Duration::seconds(secs.as_secs().try_into().unwrap_or(0));
            // Naive UTC: update_user_session stores it with `.and_utc()`.

            Utc::now().naive_utc() + duration
        }
        None => {
            let expiry = Utc::now().naive_utc();
            tracing::warn!("No expiry time provided, using current time: {:?}", expiry);
            expiry
        }
    }
}

#[tracing::instrument(name = "Renew OAuth token", skip(db, oauth_client), fields(email = %email))]
pub async fn renew_token(
    db: PgPool,
    oauth_client: BasicClient,
    email: String,
) -> Result<(), AppError> {
    let refresh_token = fetch_refresh_token(&db, &email).await?;

    let token = oauth_client
        .exchange_refresh_token(&refresh_token)
        .request_async(oauth_http_client())
        .await
        .map_err(|err| {
            tracing::error!("Failed to exchange refresh token: {:?}", err);
            tracing::error!("Request error: {:?}", err);
            AppError::ExternalService(anyhow::anyhow!("Failed to exchange refresh token"))
        })?;

    let max_age = calculate_token_expiry(token.expires_in()).await;

    // Google may rotate the refresh token; keep the new one when it does.
    let refresh_secret = token
        .refresh_token()
        .map(|t| t.secret().clone())
        .unwrap_or_else(|| refresh_token.secret().clone());

    update_user_session(
        &db,
        &email,
        token.access_token().secret(),
        max_age,
        &refresh_secret,
        &OAuthProvider::Google,
        &email,
    )
    .await?;

    Ok(())
}

#[tracing::instrument(name = "Fetch refresh token", skip(db), fields(email = %email))]
async fn fetch_refresh_token(db: &sqlx::PgPool, email: &str) -> Result<RefreshToken, AppError> {
    // Scoped to Google: users who also signed in with Discord or Apple have
    // more than one session row, and an unscoped fetch_one could return the
    // wrong provider's (or an empty) refresh token.
    let refresh_token: String = sqlx::query("SELECT refresh_token FROM sessions WHERE user_id = (SELECT id FROM users WHERE email = $1 LIMIT 1) AND provider = 'google'")
      .bind(email)
      .fetch_one(db)
      .await?
      .get("refresh_token");

    if refresh_token.trim().is_empty() {
        tracing::error!("Stored Google refresh token is empty for user: {}", email);
        return Err(AppError::Authentication(anyhow::anyhow!(
            "No Google refresh token stored. Please reconnect your Google account."
        )));
    }

    Ok(RefreshToken::new(refresh_token))
}

#[tracing::instrument(name = "Check Google session", skip(inner))]
pub async fn check_google_session(
    State(inner): State<InnerState>,
    AuthUser { user_id, .. }: AuthUser,
) -> Result<Json<ApiResponse<SocialLoginSessionStatus>>, AppError> {
    // It always answered expired: false.
    social_session_status(&inner.db, &user_id, "google").await
}

#[tracing::instrument(name = "Disconnect Google session", skip(inner))]
pub async fn disconnect_google(
    State(inner): State<InnerState>,
    AuthUser { email, .. }: AuthUser,
) -> Result<Json<ApiResponse<String>>, AppError> {
    let InnerState { db, .. } = inner;

    sqlx::query(
        "DELETE FROM sessions WHERE user_id = (SELECT id FROM users WHERE email = $1 LIMIT 1) AND provider = 'google'",
    )
    .bind(&email)
    .execute(&db)
    .await?;

    tracing::info!("Google session disconnected for user: {}", email);
    Ok(Json(ApiResponse::success(
        "Google session disconnected successfully".to_string(),
    )))
}

#[tracing::instrument(name = "Google login initiation", skip_all)]
pub async fn google_login(
    cookies: Cookies,
    State(inner): State<InnerState>,
    Query(params): Query<AuthQueryParams>,
) -> Result<impl IntoResponse, AppError> {
    Ok(crate::api::v1::oauth::start_login(
        &inner.oauth_clients.google,
        &OAuthProvider::Google,
        params.origin,
        &cookies,
    ))
}

#[tracing::instrument(name = "Get user email from token")]
pub async fn me(AuthUser { email, .. }: AuthUser) -> Result<Json<Value>, AppError> {
    Ok(Json(json!({ "email": email })))
}

#[cfg(test)]
mod token_expiry_tests {
    use super::calculate_token_expiry;
    use chrono::Utc;

    // Regression: sessions were stored with expires_at = now, so every Google
    // request tried a refresh. The expiry must be `expires_in` ahead, in UTC.
    #[tokio::test]
    async fn expiry_is_expires_in_ahead_in_utc() {
        let expiry = calculate_token_expiry(Some(std::time::Duration::from_secs(3600)))
            .await
            .and_utc();
        let ahead = (expiry - Utc::now()).num_seconds();
        assert!(
            (3590..=3600).contains(&ahead),
            "expiry {ahead}s ahead, expected ~3600"
        );
        assert!(expiry > Utc::now(), "a fresh token must not look expired");
    }

    #[tokio::test]
    async fn missing_expires_in_means_now() {
        let expiry = calculate_token_expiry(None).await.and_utc();
        assert!((expiry - Utc::now()).num_seconds().abs() <= 5);
    }
}

#[cfg(test)]
mod session_status_tests {
    use super::*;
    use crate::test_support::{auth_user, fixtures};

    #[tokio::test]
    async fn reports_an_expired_google_session_as_expired() {
        let db = crate::test_db!();
        let p = &db.pool;
        let me = fixtures::user(p, None).await;
        let email = fixtures::email_of(p, &me).await;
        sqlx::query(
            "INSERT INTO sessions (user_id, session_id, refresh_token, expires_at, provider)
             VALUES ($1, 'tok', 'ref', NOW() - interval '1 hour', 'google')",
        )
        .bind(&me)
        .execute(p)
        .await
        .unwrap();

        let Json(res) = check_google_session(State(db.inner_state()), auth_user(&email, &me))
            .await
            .unwrap();
        let status = res.data.unwrap();
        assert!(status.connected);
        assert!(status.expired);
    }
}
