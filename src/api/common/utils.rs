use cookie::{Cookie, SameSite};
use time::OffsetDateTime;
use tower_cookies::Cookies;

use crate::errors::AppError;
use sqlx::PgPool;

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

pub async fn is_owner_or_admin(
    db: &PgPool,
    group_id: &str,
    user_id: &str,
) -> Result<bool, AppError> {
    let timeout_duration = std::time::Duration::from_millis(5000); // 5 seconds timeout

    let is_owner = timeout_query(
        timeout_duration,
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM groups WHERE id = $1 AND user_id = $2)",
        )
        .bind(group_id)
        .bind(user_id)
        .fetch_one(db),
    )
    .await?;

    if is_owner {
        return Ok(true);
    }

    let is_admin = timeout_query(
        timeout_duration,
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM group_members WHERE group_id = $1 AND user_id = $2 AND role = 'admin')",
        )
        .bind(group_id)
        .bind(user_id)
        .fetch_one(db),
    )
    .await?;

    Ok(is_admin)
}

pub async fn is_editor_or_admin(
    db: &PgPool,
    group_id: &str,
    user_id: &str,
) -> Result<bool, AppError> {
    let timeout_duration = std::time::Duration::from_millis(5000); // 5 seconds timeout

    let is_editor_or_admin = timeout_query(
        timeout_duration,
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM group_members WHERE group_id = $1 AND user_id = $2 AND (role = 'editor' OR role = 'admin'))",
        )
        .bind(group_id)
        .bind(user_id)
        .fetch_one(db),
    )
    .await?;

    Ok(is_editor_or_admin)
}

pub async fn is_editor_or_owner(
    db: &PgPool,
    group_id: &str,
    user_id: &str,
) -> Result<bool, AppError> {
    let timeout_duration = std::time::Duration::from_millis(5000); // 5 seconds timeout

    let is_owner = timeout_query(
        timeout_duration,
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM groups WHERE id = $1 AND user_id = $2)",
        )
        .bind(group_id)
        .bind(user_id)
        .fetch_one(db),
    )
    .await?;

    if is_owner {
        return Ok(true);
    }

    let is_editor_or_admin = timeout_query(
        timeout_duration,
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM group_members WHERE group_id = $1 AND user_id = $2 AND (role = 'editor' OR role = 'admin'))",
        )
        .bind(group_id)
        .bind(user_id)
        .fetch_one(db),
    )
    .await?;

    Ok(is_editor_or_admin)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fixtures;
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

    #[tokio::test]
    async fn role_checks_follow_membership() {
        let db = crate::test_db!();
        let p = &db.pool;
        let owner = fixtures::user(p, None).await;
        let admin = fixtures::user(p, None).await;
        let editor = fixtures::user(p, None).await;
        let viewer = fixtures::user(p, None).await;
        let stranger = fixtures::user(p, None).await;
        let group = fixtures::group(p, &owner).await;
        fixtures::member(p, &group, &admin, "admin").await;
        fixtures::member(p, &group, &editor, "editor").await;
        fixtures::member(p, &group, &viewer, "viewer").await;

        // (user, owner_or_admin, editor_or_admin, editor_or_owner)
        let cases = [
            (&owner, true, false, true),
            (&admin, true, true, true),
            (&editor, false, true, true),
            (&viewer, false, false, false),
            (&stranger, false, false, false),
        ];
        for (user, oa, ea, eo) in cases {
            assert_eq!(
                is_owner_or_admin(p, &group, user).await.unwrap(),
                oa,
                "owner_or_admin {user}"
            );
            assert_eq!(
                is_editor_or_admin(p, &group, user).await.unwrap(),
                ea,
                "editor_or_admin {user}"
            );
            assert_eq!(
                is_editor_or_owner(p, &group, user).await.unwrap(),
                eo,
                "editor_or_owner {user}"
            );
        }
    }

    #[tokio::test]
    async fn membership_in_one_group_grants_nothing_in_another() {
        let db = crate::test_db!();
        let p = &db.pool;
        let owner = fixtures::user(p, None).await;
        let admin = fixtures::user(p, None).await;
        let g1 = fixtures::group(p, &owner).await;
        let g2 = fixtures::group(p, &owner).await;
        fixtures::member(p, &g1, &admin, "admin").await;
        assert!(!is_owner_or_admin(p, &g2, &admin).await.unwrap());
    }
}
