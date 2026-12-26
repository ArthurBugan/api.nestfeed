//! Verification of Sign in with Apple identity tokens.
//!
//! The token's signature is checked against Apple's published keys, and its
//! issuer, audience and expiry must match. Nothing from an unverified token is
//! trusted.

use std::sync::LazyLock;
use std::time::{Duration, Instant};

use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use tokio::sync::RwLock;

use crate::errors::AppError;

const APPLE_ISSUER: &str = "https://appleid.apple.com";
const APPLE_KEYS_URL: &str = "https://appleid.apple.com/auth/keys";
const KEYS_TTL: Duration = Duration::from_secs(60 * 60);

#[derive(Debug, Deserialize)]
pub struct AppleIdClaims {
    pub sub: String,
    pub email: Option<String>,
}

static KEYS: LazyLock<RwLock<Option<(Instant, JwkSet)>>> = LazyLock::new(|| RwLock::new(None));

async fn apple_keys(http: &reqwest::Client, refresh: bool) -> Result<JwkSet, AppError> {
    if !refresh {
        if let Some((fetched, keys)) = KEYS.read().await.as_ref() {
            if fetched.elapsed() < KEYS_TTL {
                return Ok(keys.clone());
            }
        }
    }
    let keys: JwkSet = http
        .get(APPLE_KEYS_URL)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    *KEYS.write().await = Some((Instant::now(), keys.clone()));
    Ok(keys)
}

/// Verifies `token` against Apple's current keys. `audiences` are the client
/// ids the token may be issued to (the Services ID for web, the bundle id for
/// the iOS app).
pub async fn verify_apple_id_token(
    http: &reqwest::Client,
    token: &str,
    audiences: &[String],
) -> Result<AppleIdClaims, AppError> {
    let kid = key_id(token)?;
    let mut keys = apple_keys(http, false).await?;
    if keys.find(&kid).is_none() {
        // Apple rotates keys; a new kid means our cache is stale.
        keys = apple_keys(http, true).await?;
    }
    verify_with_keys(token, &keys, audiences)
}

fn key_id(token: &str) -> Result<String, AppError> {
    decode_header(token)
        .ok()
        .and_then(|h| h.kid)
        .ok_or_else(|| AppError::Authentication(anyhow::anyhow!("Invalid Apple identity token")))
}

fn verify_with_keys(
    token: &str,
    keys: &JwkSet,
    audiences: &[String],
) -> Result<AppleIdClaims, AppError> {
    let invalid = || AppError::Authentication(anyhow::anyhow!("Invalid Apple identity token"));
    if audiences.iter().all(|a| a.is_empty()) {
        return Err(AppError::Unexpected(anyhow::anyhow!(
            "Apple client id is not configured"
        )));
    }
    let kid = key_id(token)?;
    let jwk = keys.find(&kid).ok_or_else(invalid)?;
    let key = DecodingKey::from_jwk(jwk).map_err(|_| invalid())?;

    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_issuer(&[APPLE_ISSUER]);
    validation.set_audience(audiences);
    validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);

    decode::<AppleIdClaims>(token, &key, &validation)
        .map(|data| data.claims)
        .map_err(|e| {
            tracing::warn!(error = %e, "rejected Apple identity token");
            invalid()
        })
}

/// Audience for tokens from the web flow (the Services ID).
pub fn web_audiences() -> Vec<String> {
    vec![std::env::var("APPLE_OAUTH_CLIENT_ID").unwrap_or_default()]
}

/// Audience for tokens from the iOS app (its bundle id).
pub fn mobile_audiences() -> Vec<String> {
    vec![std::env::var("APPLE_BUNDLE_ID").unwrap_or_else(|_| "com.groupifyapp".to_string())]
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use serde_json::json;

    // Throwaway 2048-bit RSA key used only by these tests.
    const TEST_KEY_PEM: &str = include_str!("testdata/apple_test_key.pem");
    const TEST_KEY_N: &str = include_str!("testdata/apple_test_key.n");

    fn keys() -> JwkSet {
        serde_json::from_value(json!({"keys": [{
            "kty": "RSA", "kid": "test-kid", "use": "sig", "alg": "RS256",
            "n": TEST_KEY_N.trim(), "e": "AQAB"
        }]}))
        .unwrap()
    }

    fn sign(claims: serde_json::Value, kid: &str) -> String {
        let mut header = Header::new(Algorithm::RS256);
        header.kid = Some(kid.to_string());
        encode(
            &header,
            &claims,
            &EncodingKey::from_rsa_pem(TEST_KEY_PEM.as_bytes()).unwrap(),
        )
        .unwrap()
    }

    fn claims(aud: &str) -> serde_json::Value {
        json!({
            "iss": APPLE_ISSUER, "aud": aud, "sub": "apple-user-1",
            "email": "user@privaterelay.appleid.com",
            "exp": chrono::Utc::now().timestamp() + 600,
        })
    }

    fn aud(a: &str) -> Vec<String> {
        vec![a.to_string()]
    }

    #[test]
    fn accepts_a_valid_token() {
        let token = sign(claims("com.groupifyapp"), "test-kid");
        let c = verify_with_keys(&token, &keys(), &aud("com.groupifyapp")).unwrap();
        assert_eq!(c.sub, "apple-user-1");
        assert_eq!(c.email.as_deref(), Some("user@privaterelay.appleid.com"));
    }

    #[test]
    fn rejects_unsigned_token() {
        // header {"alg":"none","kid":"test-kid"} — the forged-token attack.
        let header = base64_url(r#"{"alg":"none","typ":"JWT","kid":"test-kid"}"#);
        let body = base64_url(&claims("com.groupifyapp").to_string());
        let forged = format!("{header}.{body}.");
        assert!(verify_with_keys(&forged, &keys(), &aud("com.groupifyapp")).is_err());
    }

    #[test]
    fn rejects_token_signed_with_another_key() {
        let token = sign(claims("com.groupifyapp"), "test-kid");
        let mut parts: Vec<&str> = token.split('.').collect();
        let tampered_sig = "A".repeat(parts[2].len());
        parts[2] = &tampered_sig;
        assert!(verify_with_keys(&parts.join("."), &keys(), &aud("com.groupifyapp")).is_err());
    }

    #[test]
    fn rejects_wrong_audience_issuer_or_expiry() {
        let keys = keys();
        let wrong_aud = sign(claims("com.someone.else"), "test-kid");
        assert!(verify_with_keys(&wrong_aud, &keys, &aud("com.groupifyapp")).is_err());

        let mut c = claims("com.groupifyapp");
        c["iss"] = json!("https://evil.example");
        assert!(verify_with_keys(&sign(c, "test-kid"), &keys, &aud("com.groupifyapp")).is_err());

        let mut c = claims("com.groupifyapp");
        c["exp"] = json!(chrono::Utc::now().timestamp() - 3600);
        assert!(verify_with_keys(&sign(c, "test-kid"), &keys, &aud("com.groupifyapp")).is_err());
    }

    #[test]
    fn rejects_unknown_key_id() {
        let token = sign(claims("com.groupifyapp"), "other-kid");
        assert!(verify_with_keys(&token, &keys(), &aud("com.groupifyapp")).is_err());
    }

    #[test]
    fn unconfigured_audience_is_an_error() {
        let token = sign(claims(""), "test-kid");
        assert!(verify_with_keys(&token, &keys(), &aud("")).is_err());
    }

    fn base64_url(s: &str) -> String {
        use base64::Engine;
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(s)
    }
}
