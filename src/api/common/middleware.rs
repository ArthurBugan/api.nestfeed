use axum::{
    extract::FromRequestParts,
    http::{header, request::Parts, HeaderMap, Request, StatusCode},
    middleware::Next,
    response::Response,
};
use cookie::Cookie;
use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};

use crate::api::v1::login::Claims;
use crate::errors::AppError;

pub async fn auth_middleware(
    mut request: Request<axum::body::Body>,
    next: Next,
) -> Result<Response, StatusCode> {
    let claims = verify_request(request.headers()).map_err(|e| match e {
        AppError::Authentication(_) => StatusCode::UNAUTHORIZED,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    })?;
    request.extensions_mut().insert(claims);
    Ok(next.run(request).await)
}

/// The signed-in user. Behind `auth_middleware` it reuses the claims the
/// middleware already verified; elsewhere it verifies the token itself.
/// The token may come from `Authorization: Bearer` or the `auth-token` cookie.
#[derive(Debug, Clone)]
pub struct AuthUser {
    pub user_id: String,
    pub email: String,
}

impl<S: Send + Sync> FromRequestParts<S> for AuthUser {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let claims = match parts.extensions.get::<Claims>() {
            Some(claims) => claims.clone(),
            None => verify_request(&parts.headers)?,
        };
        Ok(AuthUser {
            user_id: claims.user_id,
            email: claims.sub,
        })
    }
}

fn verify_request(headers: &HeaderMap) -> Result<Claims, AppError> {
    let token = extract_token(headers)
        .ok_or_else(|| AppError::Authentication(anyhow::anyhow!("Missing token")))?;
    verify_token(&token)
}

/// Checks the signature and expiry of one of our session JWTs.
pub fn verify_token(token: &str) -> Result<Claims, AppError> {
    let secret = std::env::var("PAS_TKN")
        .map_err(|_| AppError::Unexpected(anyhow::anyhow!("PAS_TKN is not set")))?;
    decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_ref()),
        &Validation::new(Algorithm::HS256),
    )
    .map(|data| data.claims)
    .map_err(|e| AppError::Authentication(anyhow::anyhow!(e).context("Invalid token")))
}

/// Extracts the JWT from `Authorization: Bearer` or the `auth-token` cookie.
fn extract_token(headers: &HeaderMap) -> Option<String> {
    if let Some(token) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
    {
        return Some(token.to_string());
    }
    headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(';'))
        .filter_map(|c| Cookie::parse(c.trim()).ok())
        .find(|c| c.name() == "auth-token")
        .map(|c| c.value().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn token(user_id: &str, email: &str) -> String {
        crate::test_support::auth_token(email, user_id)
    }

    #[test]
    fn reads_bearer_and_cookie() {
        let t = token("u1", "a@test.local");
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {t}")).unwrap(),
        );
        assert_eq!(verify_request(&h).unwrap().user_id, "u1");

        let mut h = HeaderMap::new();
        h.insert(
            header::COOKIE,
            HeaderValue::from_str(&format!("theme=dark; auth-token={t}")).unwrap(),
        );
        assert_eq!(verify_request(&h).unwrap().sub, "a@test.local");
    }

    #[test]
    fn rejects_missing_or_bad_token() {
        assert!(matches!(
            verify_request(&HeaderMap::new()),
            Err(AppError::Authentication(_))
        ));
        let mut h = HeaderMap::new();
        h.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer not-a-jwt"),
        );
        assert!(matches!(
            verify_request(&h),
            Err(AppError::Authentication(_))
        ));
    }
}
