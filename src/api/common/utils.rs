use cookie::{Cookie, SameSite};
use time::OffsetDateTime;
use tower_cookies::Cookies;

use crate::errors::AppError;

pub fn setup_auth_cookie(token: &str, domain: &str, cookies: &Cookies) {
    let mut cookie = Cookie::new("auth-token", token.to_string());

    // Check if we're in development mode
    let is_development = std::env::var("ENVIRONMENT")
        .unwrap_or_else(|_| "production".to_string())
        .to_lowercase()
        == "development";

    if is_development {
        // Development settings - works with HTTP
        cookie.set_domain("localhost".to_string());
        cookie.set_same_site(SameSite::None); // More permissive for development
        cookie.set_secure(true); // Allow HTTP in development
    } else {
        // Production settings - requires HTTPS
        let cookie_domain = if domain.starts_with('.') {
            domain.to_string()
        } else {
            format!(".{}", domain)
        };
        cookie.set_domain(cookie_domain);
        cookie.set_same_site(SameSite::None);
        cookie.set_secure(true);
    }

    let mut now = OffsetDateTime::now_utc();
    now += time::Duration::days(60);

    cookie.set_path("/");
    cookie.set_expires(now);
    cookie.set_http_only(true);
    cookies.add(cookie);
}

/// Runs a query with a deadline: a timeout answers 504, a database error
/// maps through `AppError::from` (so a missing row is a 404).
pub async fn timeout_query<T, F>(duration: std::time::Duration, fut: F) -> Result<T, AppError>
where
    F: std::future::Future<Output = Result<T, sqlx::Error>>,
{
    match tokio::time::timeout(duration, fut).await {
        Ok(result) => result.map_err(AppError::from),
        Err(elapsed) => Err(AppError::Timeout(elapsed)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::time::Duration;

    #[tokio::test]
    async fn timeout_query_maps_outcomes() {
        let ok: Result<i32, sqlx::Error> = Ok(7);
        assert_eq!(
            timeout_query(Duration::from_secs(1), async { ok })
                .await
                .unwrap(),
            7
        );

        let missing = timeout_query::<i32, _>(Duration::from_secs(1), async {
            Err(sqlx::Error::RowNotFound)
        })
        .await;
        assert!(matches!(missing, Err(AppError::NotFound(_))));

        let slow = timeout_query::<i32, _>(Duration::from_millis(10), async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(1)
        })
        .await;
        assert!(
            matches!(slow, Err(AppError::Timeout(_))),
            "timeouts answer 504"
        );
    }
}
