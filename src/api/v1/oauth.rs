use chrono::{DateTime, Utc};
use oauth2::{
    basic::BasicClient as BasicClientBuilder, AuthUrl, ClientId, ClientSecret, EndpointNotSet,
    EndpointSet, RedirectUrl, Scope, TokenUrl,
};
use std::sync::OnceLock;
use std::time::Duration;

/// An OAuth client with its authorization and token endpoints configured.
pub type BasicClient = oauth2::basic::BasicClient<
    EndpointSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointNotSet,
    EndpointSet,
>;

/// Connect timeout for OAuth token requests.
pub(crate) const OAUTH_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Whole-request timeout for OAuth token requests. Token endpoints answer in
/// well under a second; token exchange and refresh run inside user requests
/// (login callbacks, video sync, YouTube import), so a stalled provider must
/// fail them instead of holding them open indefinitely.
pub(crate) const OAUTH_TIMEOUT: Duration = Duration::from_secs(10);

/// HTTP client for OAuth token requests. Redirects are disabled, as the
/// oauth2 crate requires, so a token endpoint can't bounce the request
/// (and the client secret) somewhere else.
pub fn oauth_http_client() -> &'static oauth2::reqwest::Client {
    static CLIENT: OnceLock<oauth2::reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| build_oauth_http_client(OAUTH_CONNECT_TIMEOUT, OAUTH_TIMEOUT))
}

fn build_oauth_http_client(connect: Duration, total: Duration) -> oauth2::reqwest::Client {
    oauth2::reqwest::ClientBuilder::new()
        .redirect(oauth2::reqwest::redirect::Policy::none())
        .connect_timeout(connect)
        .timeout(total)
        .build()
        .expect("build OAuth HTTP client")
}

fn build_client(
    client_id: String,
    client_secret: String,
    auth_url: &str,
    token_url: &str,
    redirect_url: String,
) -> BasicClient {
    BasicClientBuilder::new(ClientId::new(client_id))
        .set_client_secret(ClientSecret::new(client_secret))
        .set_auth_uri(
            AuthUrl::new(auth_url.to_string()).expect("Invalid authorization endpoint URL"),
        )
        .set_token_uri(TokenUrl::new(token_url.to_string()).expect("Invalid token endpoint URL"))
        .set_redirect_uri(RedirectUrl::new(redirect_url).expect("Invalid redirect URL"))
}
use base64::{engine::general_purpose, Engine as _};
use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::FromRow;

use crate::errors::AppError;

#[derive(Debug, Clone)]
pub enum OAuthProvider {
    Google,
    Discord,
    Apple,
}

impl OAuthProvider {
    pub fn as_str(&self) -> &'static str {
        match self {
            OAuthProvider::Google => "google",
            OAuthProvider::Discord => "discord",
            OAuthProvider::Apple => "apple",
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct AuthRequest {
    pub code: String,
    pub state: Option<String>,
}

#[derive(Debug, Deserialize, FromRow)]
pub struct Session {
    pub expires_at: DateTime<Utc>,
}

#[derive(Deserialize, sqlx::FromRow, Clone)]
pub struct UserProfile {
    pub email: String,
}

#[derive(Clone, Debug)]
pub struct OAuthClients {
    pub google: BasicClient,
    pub discord: BasicClient,
    pub apple: BasicClient,
}

#[derive(Debug, Deserialize)]
pub struct AppleTokenResponse {
    pub access_token: String,
    pub expires_in: i64,
    pub refresh_token: Option<String>,
    pub id_token: Option<String>,
}

#[tracing::instrument(name = "Exchange Apple authorization code", skip(_client, code))]
pub async fn exchange_apple_code(
    _client: &BasicClient,
    http_client: &Client,
    code: String,
) -> Result<AppleTokenResponse, AppError> {
    let token_url = "https://appleid.apple.com/auth/token";

    let client_id = std::env::var("APPLE_OAUTH_CLIENT_ID")
        .map_err(|_| AppError::ExternalService(anyhow::anyhow!("APPLE_OAUTH_CLIENT_ID not set")))?;

    let team_id = std::env::var("APPLE_TEAM_ID")
        .map_err(|_| AppError::ExternalService(anyhow::anyhow!("APPLE_TEAM_ID not set")))?;

    let key_id = std::env::var("APPLE_KEY_ID")
        .map_err(|_| AppError::ExternalService(anyhow::anyhow!("APPLE_KEY_ID not set")))?;

    let private_key = std::env::var("APPLE_PRIVATE_KEY")
        .map_err(|_| AppError::ExternalService(anyhow::anyhow!("APPLE_PRIVATE_KEY not set")))?;

    let client_secret = generate_apple_client_secret(&team_id, &client_id, &key_id, &private_key)?;

    let redirect_url = std::env::var("APPLE_REDIRECT_URL")
        .unwrap_or_else(|_| "https://coolify.nestfeed.app/api/auth/apple_callback".to_string());

    let params = serde_json::json!({
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": redirect_url,
        "client_id": client_id,
        "client_secret": client_secret,
    });

    let response = http_client
        .post(token_url)
        .header("Content-Type", "application/json")
        .json(&params)
        .send()
        .await
        .map_err(|e| {
            tracing::error!("Failed to send Apple token request: {:?}", e);
            AppError::ExternalService(anyhow::anyhow!("Failed to exchange authorization code"))
        })?;

    let token_response: AppleTokenResponse = response.json().await.map_err(|e| {
        tracing::error!("Failed to parse Apple token response: {:?}", e);
        AppError::ExternalService(anyhow::anyhow!("Invalid token response"))
    })?;

    Ok(token_response)
}

#[tracing::instrument(name = "Build Google OAuth client", skip(client_id, client_secret))]
pub fn build_google_oauth_client(client_id: String, client_secret: String) -> BasicClient {
    let redirect_url = std::env::var("GOOGLE_REDIRECT_URL")
        .unwrap_or_else(|_| "https://coolify.nestfeed.app/api/auth/google_callback".to_string());

    build_client(
        client_id,
        client_secret,
        "https://accounts.google.com/o/oauth2/v2/auth",
        "https://www.googleapis.com/oauth2/v3/token",
        redirect_url,
    )
}

#[tracing::instrument(name = "Build Discord OAuth client", skip(client_id, client_secret))]
pub fn build_discord_oauth_client(client_id: String, client_secret: String) -> BasicClient {
    let redirect_url = std::env::var("DISCORD_REDIRECT_URL")
        .unwrap_or_else(|_| "https://coolify.nestfeed.app/api/auth/discord_callback".to_string());

    build_client(
        client_id,
        client_secret,
        "https://discord.com/api/oauth2/authorize",
        "https://discord.com/api/oauth2/token",
        redirect_url,
    )
}

#[derive(Debug, Serialize)]
struct AppleClientSecretClaims {
    iss: String,
    iat: i64,
    exp: i64,
    aud: String,
    sub: String,
}

#[tracing::instrument(name = "Generate Apple client secret", skip(private_key_base64))]
pub fn generate_apple_client_secret(
    team_id: &str,
    client_id: &str,
    key_id: &str,
    private_key_base64: &str,
) -> Result<String, AppError> {
    let iat = Utc::now().timestamp();
    let exp = iat + (180 * 24 * 60 * 60); // 180 days (max allowed by Apple)

    let claims = AppleClientSecretClaims {
        iss: team_id.to_string(),
        iat,
        exp,
        aud: "https://appleid.apple.com".to_string(),
        sub: client_id.to_string(),
    };

    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some(key_id.to_string());

    let private_key_bytes = general_purpose::STANDARD
        .decode(private_key_base64)
        .map_err(|e| {
            tracing::error!("Failed to decode Apple private key from base64: {:?}", e);
            AppError::ExternalService(anyhow::anyhow!("Invalid base64 Apple private key: {}", e))
        })?;

    let key = EncodingKey::from_ec_pem(&private_key_bytes).map_err(|e| {
        tracing::error!(
            "Failed to create encoding key from Apple private key: {:?}",
            e
        );
        AppError::ExternalService(anyhow::anyhow!("Invalid Apple private key PEM: {}", e))
    })?;

    encode(&header, &claims, &key).map_err(|e| {
        tracing::error!("Failed to encode Apple client secret JWT: {:?}", e);
        AppError::ExternalService(anyhow::anyhow!(
            "Failed to generate Apple client secret: {}",
            e
        ))
    })
}

#[tracing::instrument(
    name = "Build Apple OAuth client",
    skip(client_id, team_id, key_id, private_key)
)]
pub fn build_apple_oauth_client(
    client_id: String,
    team_id: String,
    key_id: String,
    private_key: String,
) -> BasicClient {
    let client_secret = generate_apple_client_secret(&team_id, &client_id, &key_id, &private_key)
        .expect("Failed to generate Apple client secret");

    let redirect_url = std::env::var("APPLE_REDIRECT_URL")
        .unwrap_or_else(|_| "https://coolify.nestfeed.app/api/auth/apple_callback".to_string());

    build_client(
        client_id,
        client_secret,
        "https://appleid.apple.com/auth/authorize",
        "https://appleid.apple.com/auth/token",
        redirect_url,
    )
}

#[tracing::instrument(name = "Generate OAuth authorization URL", skip(client))]
pub fn generate_auth_url(
    client: &BasicClient,
    provider: &OAuthProvider,
    origin: Option<String>,
) -> String {
    let csrf_token = oauth2::CsrfToken::new_random();
    // '.' never occurs in the base64url CSRF token, so the callback can split
    // on the first one. ('-' does occur, which garbled the origin before.)
    let state_with_origin = if let Some(origin_value) = origin {
        format!(
            "{}{STATE_ORIGIN_SEPARATOR}{}",
            csrf_token.secret(),
            origin_value
        )
    } else {
        csrf_token.secret().to_string()
    };

    let mut auth_request = client.authorize_url(|| oauth2::CsrfToken::new(state_with_origin));

    match provider {
        OAuthProvider::Google => {
            auth_request = auth_request
                .add_scope(Scope::new("email".to_string()))
                .add_scope(Scope::new("openid".to_string()))
                .add_scope(Scope::new(
                    "https://www.googleapis.com/auth/youtube.readonly".to_string(),
                ))
                .add_scope(Scope::new("profile".to_string()))
                .set_response_type(&oauth2::ResponseType::new("code".to_string()))
                .add_extra_param("prompt", "consent")
                .add_extra_param("access_type", "offline");
        }
        OAuthProvider::Discord => {
            auth_request = auth_request
                .add_scope(Scope::new("identify".to_string()))
                .add_scope(Scope::new("email".to_string()));
        }
        OAuthProvider::Apple => {
            auth_request = auth_request
                .add_scope(Scope::new("name".to_string()))
                .add_scope(Scope::new("email".to_string()))
                .add_extra_param("response_mode", "form_post");
        }
    }

    let (auth_url, _csrf_token) = auth_request.url();
    auth_url.to_string()
}

const STATE_COOKIE: &str = "oauth_state";
const STATE_ORIGIN_SEPARATOR: char = '.';

/// The client origin ("app", "extension", ...) carried in the OAuth state.
fn origin_from_state(state: &str) -> Option<&str> {
    state
        .split_once(STATE_ORIGIN_SEPARATOR)
        .map(|(_, origin)| origin)
        .filter(|o| !o.is_empty())
}

fn is_mobile_browser(headers: &axum::http::HeaderMap) -> bool {
    let ua = headers
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_lowercase();
    ["mobile", "android", "iphone", "ipad", "ipod"]
        .iter()
        .any(|m| ua.contains(m))
}

/// What a provider callback obtained, for [`finish_oauth_login`].
pub struct ProviderGrant<'a> {
    pub provider: OAuthProvider,
    pub profile_email: String,
    pub access_token: &'a str,
    pub refresh_token: &'a str,
    pub expires_at: chrono::NaiveDateTime,
}

/// The shared end of every OAuth callback. Picks the account: the signed-in
/// user's when the browser already has a session (linking a provider), else
/// the one for the provider's email, created on first login. Then stores the
/// provider session, signs the user in and redirects back to the app.
pub async fn finish_oauth_login(
    inner: &crate::InnerState,
    cookies: &tower_cookies::Cookies,
    headers: &axum::http::HeaderMap,
    state: Option<&str>,
    grant: ProviderGrant<'_>,
    dashboard_path: &str,
) -> Result<axum::response::Redirect, AppError> {
    use crate::api::v1::user::get_email_from_token;

    let domain = std::env::var("GROUPIFY_HOST")
        .map_err(|_| AppError::Unexpected(anyhow::anyhow!("GROUPIFY_HOST is not set")))?;

    let email = match cookies.get("auth-token").map(|c| c.value().to_string()) {
        Some(token) if !token.is_empty() => get_email_from_token(token).await?,
        _ => grant.profile_email.clone(),
    };

    let user_id = crate::api::v1::user::find_or_create_user(&inner.db, &email).await?;

    update_user_session(
        &inner.db,
        &email,
        grant.access_token,
        grant.expires_at,
        grant.refresh_token,
        &grant.provider,
        &grant.profile_email,
    )
    .await?;

    let jwt = crate::api::v1::login::generate_token(&email, &user_id)?;
    crate::api::common::utils::setup_auth_cookie(&jwt, &domain, cookies);
    inner.redis_cache.invalidate_user(&user_id).await;

    let development =
        std::env::var("ENVIRONMENT").is_ok_and(|e| e.eq_ignore_ascii_case("development"));
    let protocol = if development { "http" } else { "https" };
    let url = if is_mobile_browser(headers) {
        format!("{protocol}://{domain}/oauth?token={jwt}")
    } else {
        let mut url = format!(
            "{protocol}://{domain}{dashboard_path}?auth=success&provider={}",
            grant.provider.as_str()
        );
        if let Some(origin) = state.and_then(origin_from_state) {
            url.push_str("&origin=");
            url.extend(url::form_urlencoded::byte_serialize(origin.as_bytes()));
        }
        url
    };
    Ok(axum::response::Redirect::to(&url))
}

/// Starts an OAuth login: redirects to the provider and keeps the CSRF `state`
/// in a short-lived cookie so the callback can prove the same browser started
/// it. SameSite=None because Apple returns with a cross-site form POST.
pub fn start_login(
    client: &BasicClient,
    provider: &OAuthProvider,
    origin: Option<String>,
    cookies: &tower_cookies::Cookies,
) -> axum::response::Redirect {
    let auth_url = generate_auth_url(client, provider, origin);
    let state = url::Url::parse(&auth_url)
        .ok()
        .and_then(|u| {
            u.query_pairs()
                .find(|(k, _)| k == "state")
                .map(|(_, v)| v.into_owned())
        })
        .unwrap_or_default();
    cookies.add(
        tower_cookies::Cookie::build((STATE_COOKIE, state))
            .path("/")
            .http_only(true)
            .secure(true)
            .same_site(tower_cookies::cookie::SameSite::None)
            .max_age(time::Duration::minutes(10))
            .build(),
    );
    axum::response::Redirect::to(&auth_url)
}

/// Rejects a callback whose `state` doesn't match the cookie set by
/// [`start_login`] (login CSRF / account-linking attacks). The cookie is
/// single-use.
pub fn verify_state(cookies: &tower_cookies::Cookies, state: Option<&str>) -> Result<(), AppError> {
    let expected = cookies.get(STATE_COOKIE).map(|c| c.value().to_string());
    cookies.remove(tower_cookies::Cookie::build(STATE_COOKIE).path("/").build());
    match (expected, state) {
        (Some(expected), Some(state)) if !expected.is_empty() && expected == state => Ok(()),
        _ => Err(AppError::Authentication(anyhow::anyhow!(
            "Invalid OAuth state"
        ))),
    }
}

#[tracing::instrument(name = "Fetch user profile", skip(access_token), fields(provider = %provider.as_str()))]
pub async fn fetch_user_profile(
    access_token: &str,
    provider: &OAuthProvider,
    http_client: &Client,
) -> Result<UserProfile, AppError> {
    if let OAuthProvider::Apple = provider {
        // Apple profile is typically in the id_token, not a separate endpoint.
        // For now, we'll return a placeholder or handle it in the callback.
        return Err(AppError::ExternalService(anyhow::anyhow!(
            "Apple profile must be extracted from id_token"
        )));
    }
    let (url, auth_header) = match provider {
        OAuthProvider::Google => (
            "https://www.googleapis.com/oauth2/v2/userinfo",
            format!("Bearer {}", access_token),
        ),
        OAuthProvider::Discord => (
            "https://discord.com/api/users/@me",
            format!("Bearer {}", access_token),
        ),
        OAuthProvider::Apple => (
            "https://appleid.apple.com/auth/userinfo",
            format!("Bearer {}", access_token),
        ),
    };

    let response = http_client
        .get(url)
        .header("Authorization", auth_header)
        .send()
        .await
        .map_err(|e| {
            AppError::ExternalService(anyhow::anyhow!("Failed to fetch user profile: {}", e))
        })?;

    if !response.status().is_success() {
        tracing::error!("Failed to fetch user profile: HTTP {}", response.status());
        return Err(AppError::ExternalService(anyhow::anyhow!(
            "Failed to fetch user profile: HTTP {}",
            response.status()
        )));
    }

    let user_data: Value = response.json().await.map_err(|e| {
        AppError::ExternalService(anyhow::anyhow!("Failed to fetch user profile: {}", e))
    })?;

    let email = user_data["email"].as_str().ok_or_else(|| {
        AppError::ExternalService(anyhow::anyhow!("No email in {} profile", provider.as_str()))
    })?;
    let profile = UserProfile {
        email: email.to_string(),
    };

    Ok(profile)
}

#[tracing::instrument(name = "Update user session", skip(db, access_token, refresh_token), fields(email = %email, provider = %provider.as_str()))]
pub async fn update_user_session(
    db: &sqlx::PgPool,
    email: &str,
    access_token: &str,
    expires_at: chrono::NaiveDateTime,
    refresh_token: &str,
    provider: &OAuthProvider,
    original_email: &str,
) -> Result<(), AppError> {
    let user_id = get_or_create_user(db, email, provider).await?;

    // Store the provider's real expiry (calculate_token_expiry returns a
    // naive UTC time). Storing "now" here made every session look expired,
    // so each Google request went through a refresh it did not need.
    let offset_dt = expires_at.and_utc();

    let _ = sqlx::query!(
        r#"
        INSERT INTO sessions (user_id, session_id, refresh_token, expires_at, provider, original_email)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (user_id, provider) DO UPDATE
        SET 
            session_id = EXCLUDED.session_id,
            refresh_token = EXCLUDED.refresh_token,
            expires_at = EXCLUDED.expires_at
        "#,
        user_id,
        access_token,
        refresh_token,
        offset_dt,
        provider.as_str(),
        original_email,
    )
    .execute(db)
    .await
    .map_err(|e| AppError::Database(anyhow::anyhow!("Failed to upsert user session: {}", e)))?;

    Ok(())
}

#[tracing::instrument(name = "Get or create user", skip(db), fields(email = %email, provider = %provider.as_str()))]
async fn get_or_create_user(
    db: &sqlx::PgPool,
    email: &str,
    provider: &OAuthProvider,
) -> Result<String, AppError> {
    let user = sqlx::query_scalar::<_, String>("SELECT id FROM users WHERE email = $1")
        .bind(email)
        .fetch_optional(db)
        .await?;

    if let Some(user_id) = user {
        return Ok(user_id);
    }

    let user_id = uuid::Uuid::new_v4().to_string();

    sqlx::query!(
        r#"
        INSERT INTO users (id, email, is_sso_user, created_at, updated_at)
        VALUES ($1, $2, true, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        "#,
        user_id,
        email
    )
    .execute(db)
    .await?;

    Ok(user_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(url: &str) -> std::collections::HashMap<String, String> {
        url::Url::parse(url)
            .unwrap()
            .query_pairs()
            .into_owned()
            .collect()
    }

    #[test]
    fn google_auth_url_requests_offline_access() {
        let client = build_google_oauth_client("gid".into(), "gsecret".into());
        let url = generate_auth_url(&client, &OAuthProvider::Google, Some("web".into()));
        assert!(
            url.starts_with("https://accounts.google.com/o/oauth2/v2/auth?"),
            "{url}"
        );
        let q = query(&url);
        assert_eq!(q["client_id"], "gid");
        assert_eq!(q["response_type"], "code");
        assert_eq!(q["access_type"], "offline");
        assert_eq!(q["prompt"], "consent");
        assert!(q["scope"].contains("youtube.readonly"));
        assert_eq!(origin_from_state(&q["state"]), Some("web"));
        assert!(q.contains_key("redirect_uri"));
        assert!(
            !url.contains("gsecret"),
            "client secret must never be in the auth URL"
        );
    }

    #[test]
    fn discord_auth_url_uses_discord_endpoint() {
        let client = build_discord_oauth_client("did".into(), "dsecret".into());
        let url = generate_auth_url(&client, &OAuthProvider::Discord, None);
        assert!(
            url.starts_with("https://discord.com/api/oauth2/authorize?"),
            "{url}"
        );
        let q = query(&url);
        assert_eq!(q["client_id"], "did");
        assert_eq!(q["scope"], "identify email");
    }

    #[test]
    fn csrf_state_is_random() {
        let client = build_discord_oauth_client("did".into(), "s".into());
        let a = query(&generate_auth_url(&client, &OAuthProvider::Discord, None))["state"].clone();
        let b = query(&generate_auth_url(&client, &OAuthProvider::Discord, None))["state"].clone();
        assert_ne!(a, b);
    }
}

#[cfg(test)]
mod state_tests {
    use super::*;
    use tower_cookies::{Cookie, Cookies};

    #[test]
    fn start_login_sets_state_cookie_matching_the_url() {
        let cookies = Cookies::default();
        let client = build_discord_oauth_client("did".into(), "s".into());
        let redirect = start_login(&client, &OAuthProvider::Discord, None, &cookies);
        let location = axum::response::IntoResponse::into_response(redirect)
            .headers()
            .get("location")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let state = url::Url::parse(&location)
            .unwrap()
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        assert_eq!(cookies.get(STATE_COOKIE).unwrap().value(), state);
        assert!(verify_state(&cookies, Some(&state)).is_ok());
    }

    #[test]
    fn mismatched_missing_or_reused_state_is_rejected() {
        let cookies = Cookies::default();
        assert!(verify_state(&cookies, Some("x")).is_err(), "no cookie");

        cookies.add(Cookie::new(STATE_COOKIE, "abc"));
        assert!(
            verify_state(&cookies, Some("evil")).is_err(),
            "attacker state"
        );

        cookies.add(Cookie::new(STATE_COOKIE, "abc"));
        assert!(verify_state(&cookies, None).is_err(), "missing state");

        cookies.add(Cookie::new(STATE_COOKIE, "abc"));
        assert!(verify_state(&cookies, Some("abc")).is_ok());
        assert!(verify_state(&cookies, Some("abc")).is_err(), "single use");
    }
}

#[cfg(test)]
mod callback_tests {
    use super::*;

    #[test]
    fn origin_survives_csrf_tokens_with_dashes() {
        assert_eq!(origin_from_state("ab-cd_ef.extension"), Some("extension"));
        assert_eq!(origin_from_state("ab-cd_ef"), None, "no origin requested");
        assert_eq!(origin_from_state("ab-cd."), None);

        let client = build_discord_oauth_client("id".into(), "s".into());
        for _ in 0..200 {
            let url = generate_auth_url(&client, &OAuthProvider::Discord, Some("app".into()));
            let state = url::Url::parse(&url)
                .unwrap()
                .query_pairs()
                .find(|(k, _)| k == "state")
                .unwrap()
                .1
                .into_owned();
            assert_eq!(origin_from_state(&state), Some("app"), "{state}");
        }
    }

    #[test]
    fn mobile_user_agents() {
        let ua = |s: &str| {
            let mut h = axum::http::HeaderMap::new();
            h.insert(axum::http::header::USER_AGENT, s.parse().unwrap());
            h
        };
        assert!(is_mobile_browser(&ua(
            "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0)"
        )));
        assert!(is_mobile_browser(&ua("Mozilla/5.0 (Linux; Android 14)")));
        assert!(!is_mobile_browser(&ua(
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0)"
        )));
        assert!(!is_mobile_browser(&axum::http::HeaderMap::new()));
    }

    /// A token endpoint that accepts the connection and never answers.
    async fn hanging_endpoint() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        (format!("http://{addr}/token"), task)
    }

    #[tokio::test]
    async fn token_refresh_against_a_hanging_endpoint_times_out() {
        use oauth2::RefreshToken;
        let (token_url, server) = hanging_endpoint().await;
        let client = build_client(
            "id".into(),
            "secret".into(),
            "http://127.0.0.1:1/auth",
            &token_url,
            "http://127.0.0.1:1/cb".into(),
        );
        let http = build_oauth_http_client(Duration::from_millis(200), Duration::from_millis(300));
        let started = std::time::Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            client
                .exchange_refresh_token(&RefreshToken::new("r".into()))
                .request_async(&http),
        )
        .await
        .expect("the client's own timeout must end the request");
        assert!(result.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        server.abort();
    }
}
