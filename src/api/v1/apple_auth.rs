use crate::api::v1::oauth::{finish_oauth_login, verify_state, ProviderGrant};
use axum::http::HeaderMap;
use axum::{
    extract::{Form, Query, State},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use tower_cookies::Cookies;

use crate::{
    api::{
        common::utils::setup_auth_cookie,
        common::ApiResponse,
        v1::{
            login::generate_token,
            oauth::{exchange_apple_code, AuthRequest, OAuthProvider},
        },
    },
    authentication::apple::{mobile_audiences, verify_apple_id_token, web_audiences},
    errors::AppError,
    InnerState,
};

#[derive(Debug, Deserialize)]
pub struct AuthQueryParams {
    pub origin: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppleMobileAuthRequest {
    pub identity_token: String,
}

#[tracing::instrument(name = "Apple OAuth callback", skip(cookies, inner, query), fields(code_length = query.code.len()))]
pub async fn apple_callback(
    cookies: Cookies,
    headers: HeaderMap,
    State(inner): State<InnerState>,
    Form(query): Form<AuthRequest>,
) -> Result<impl IntoResponse, AppError> {
    verify_state(&cookies, query.state.as_deref())?;

    let token = exchange_apple_code(
        &inner.oauth_clients.apple,
        &inner.http_client,
        query.code.clone(),
    )
    .await
    .map_err(|e| {
        tracing::error!("Apple token exchange failed: {e}");
        AppError::ExternalService(anyhow::anyhow!("Failed to exchange authorization code"))
    })?;

    // Apple puts the email in the id_token, verified against Apple's keys.
    let id_token = token.id_token.ok_or_else(|| {
        AppError::Authentication(anyhow::anyhow!("No id_token received from Apple"))
    })?;
    let claims = verify_apple_id_token(&inner.http_client, &id_token, &web_audiences()).await?;
    let profile_email = claims
        .email
        .ok_or_else(|| AppError::Authentication(anyhow::anyhow!("No email in Apple id_token")))?;

    let refresh_token = token.refresh_token.unwrap_or_default();
    let grant = ProviderGrant {
        provider: OAuthProvider::Apple,
        profile_email,
        access_token: &token.access_token,
        refresh_token: &refresh_token,
        expires_at: crate::api::v1::auth::calculate_token_expiry(Some(
            std::time::Duration::from_secs(token.expires_in as u64),
        ))
        .await,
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

#[tracing::instrument(name = "Apple login initiation", skip_all)]
pub async fn apple_login(
    cookies: Cookies,
    State(inner): State<InnerState>,
    Query(params): Query<AuthQueryParams>,
) -> Result<impl IntoResponse, AppError> {
    Ok(crate::api::v1::oauth::start_login(
        &inner.oauth_clients.apple,
        &OAuthProvider::Apple,
        params.origin,
        &cookies,
    ))
}

#[tracing::instrument(name = "Apple Mobile OAuth callback", skip(cookies, inner, payload))]
pub async fn apple_mobile_auth(
    cookies: Cookies,
    State(inner): State<InnerState>,
    Json(payload): Json<AppleMobileAuthRequest>,
) -> Result<Json<ApiResponse<String>>, AppError> {
    let InnerState {
        db,
        redis_cache,
        http_client,
        ..
    } = inner;

    // Only the verified token is trusted; the email in the request body is not.
    let apple_claims =
        verify_apple_id_token(&http_client, &payload.identity_token, &mobile_audiences()).await?;
    let apple_email = apple_claims.email.ok_or_else(|| {
        AppError::Authentication(anyhow::anyhow!("No email in Apple identity token"))
    })?;

    let user_id = crate::api::v1::user::find_or_create_user(&db, &apple_email).await?;

    let jwt_token = generate_token(&apple_email, &user_id)?;
    let domain = std::env::var("GROUPIFY_HOST")
        .map_err(|_| AppError::Unexpected(anyhow::anyhow!("GROUPIFY_HOST is not set")))?;

    setup_auth_cookie(&jwt_token, &domain, &cookies);

    redis_cache.invalidate_user(&user_id).await;

    Ok(Json(ApiResponse::success(jwt_token)))
}
