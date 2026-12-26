use crate::api::common::middleware::AuthUser;
use crate::authentication::compute_password_hash;
use crate::errors::AppError; // Added
use crate::InnerState;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::{HeaderMap, HeaderName};
use axum::Json;
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{Executor, FromRow, PgPool, Postgres, Transaction};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, FromRow, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct User {
    pub id: Option<String>,
    pub aud: Option<String>,
    pub role: Option<String>,
    pub email: String,
    pub encrypted_password: Option<String>,
    pub email_confirmed_at: Option<NaiveDateTime>,
    pub invited_at: Option<NaiveDateTime>,
    pub confirmation_token: Option<String>,
    pub confirmation_sent_at: Option<NaiveDateTime>,
    pub recovery_token: Option<String>,
    pub recovery_sent_at: Option<NaiveDateTime>,
    pub email_change_token_new: Option<String>,
    pub email_change: Option<String>,
    pub email_change_sent_at: Option<NaiveDateTime>,
    pub last_sign_in_at: Option<NaiveDateTime>,
    pub raw_app_meta_data: Option<String>,
    pub raw_user_meta_data: Option<String>,
    pub is_super_admin: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    pub phone: Option<String>,
    pub phone_confirmed_at: Option<NaiveDateTime>,
    pub phone_change: Option<String>,
    pub phone_change_token: Option<String>,
    pub confirmed_at: Option<NaiveDateTime>,
    pub email_change_token_current: Option<String>,
    pub email_change_confirm_status: Option<String>,
    pub banned_until: Option<String>,
    pub reauthentication_token: Option<String>,
    pub reauthentication_sent_at: Option<NaiveDateTime>,
    pub is_sso_user: Option<bool>,
    pub deleted_at: Option<NaiveDateTime>,
    pub display_name: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePasswordRequest {
    pub password: String,
    pub password_confirmation: String,
}

#[tracing::instrument(name = "Saving new user in the database", skip(user, transaction), err)]
pub async fn create_user(
    transaction: &mut Transaction<'_, Postgres>,
    user: User,
) -> Result<String, AppError> {
    let uuid = Uuid::new_v4().to_string();

    let existing_user_check = sqlx::query_as::<_, User>(r#"SELECT * FROM users WHERE email = $1"#)
        .bind(&user.email)
        .fetch_optional(&mut **transaction)
        .await?;

    if existing_user_check.is_some() {
        tracing::warn!(
            "Attempted to create user with existing email: {}",
            user.email
        );
        return Err(AppError::Conflict(format!(
            "User with email '{}' already exists",
            user.email
        )));
    }

    let password_hash = match user.encrypted_password {
        Some(password) => Some(compute_password_hash(password).await?),
        None => None,
    };

    let query = sqlx::query!(
        r#"INSERT INTO users (id, email, encrypted_password) VALUES ($1, $2, $3)"#,
        uuid,
        user.email,
        password_hash
    );

    transaction.execute(query).await.map_err(|e| {
        tracing::error!("Failed to insert user into database: {}", e);

        if let sqlx::Error::Database(db_err) = &e {
            if let Some(constraint) = db_err.constraint() {
                match constraint {
                    "users_email_key" | "users_email_unique" => {
                        return AppError::Conflict(format!(
                            "User with email '{}' already exists",
                            user.email
                        ));
                    }
                    _ => {
                        tracing::error!("Database constraint violation: {}", constraint);
                    }
                }
            }

            if let Some(code) = db_err.code() {
                if code == "23505" {
                    // unique_violation
                    return AppError::Conflict(format!(
                        "User with email '{}' already exists",
                        user.email
                    ));
                }
            }
        }

        AppError::Database(anyhow::Error::from(e).context("Failed to create user"))
    })?;

    // Assign the new user to subscription_plan_id 1
    let default_plan_id = 1;
    let now = chrono::Utc::now();
    sqlx::query!(
        r#"INSERT INTO subscription_plans_users (user_id, subscription_plan_id, started_at, created_at, updated_at) VALUES ($1, $2, $3, $4, $5)"#,
        uuid,
        default_plan_id,
        now,
        now,
        now
    )
    .execute(&mut **transaction)
    .await?;

    Ok(uuid)
}

#[tracing::instrument(name = "Get stored credentials", skip(email, pool))]
pub async fn get_stored_credentials(email: &str, pool: &PgPool) -> Result<User, AppError> {
    // Changed return type
    let row = sqlx::query_as::<_, User>(r#"SELECT * FROM users WHERE email = $1"#)
        .bind(email)
        .fetch_one(pool)
        .await?;

    Ok(row)
}

#[tracing::instrument(name = "Get user id from token", skip(confirmation_token, pool))]
pub async fn get_confirmation_token_from_user(
    pool: &PgPool,
    confirmation_token: String,
) -> Result<String, AppError> {
    // Changed return type
    let id = sqlx::query_as::<_, User>(r#" SELECT * FROM users WHERE confirmation_token = $1"#)
        .bind(confirmation_token)
        .fetch_one(pool)
        .await?
        .id
        .ok_or_else(|| {
            AppError::NotFound("User ID not found for confirmation token".to_string())
        })?;

    Ok(id)
}

#[tracing::instrument(name = "Get user id from token", skip(confirmation_token, pool))]
pub async fn get_password_confirmation_token_from_user(
    pool: &PgPool,
    confirmation_token: String,
) -> Result<String, AppError> {
    // Changed return type
    // Reset links are valid for one hour after they were sent.
    let id = sqlx::query_as::<_, User>(
        r#"SELECT * FROM users
           WHERE recovery_token = $1
             AND recovery_sent_at > CURRENT_TIMESTAMP - INTERVAL '1 hour'"#,
    )
    .bind(confirmation_token)
    .fetch_one(pool)
    .await?
    .id
    .ok_or_else(|| {
        AppError::NotFound("User ID not found for password recovery token".to_string())
    })?;

    Ok(id)
}

#[tracing::instrument(name = "Get user id from email", skip(email, pool))]
/// The id of the user with `email`, creating a passwordless account (for
/// sign-in through a provider) when there is none.
pub async fn find_or_create_user(pool: &PgPool, email: &str) -> Result<String, AppError> {
    match get_user_id_from_email(pool, email).await {
        Err(AppError::NotFound(_)) => {
            let mut tx = pool.begin().await?;
            let id = create_user(
                &mut tx,
                User {
                    id: None,
                    email: email.to_string(),
                    encrypted_password: None,
                    ..Default::default()
                },
            )
            .await?;
            tx.commit().await?;
            Ok(id)
        }
        other => other,
    }
}

pub async fn get_user_id_from_email(pool: &PgPool, email: &str) -> Result<String, AppError> {
    // Changed return type
    let id = sqlx::query_as::<_, User>(r#" SELECT * FROM users WHERE email = $1"#)
        .bind(email)
        .fetch_one(pool)
        .await?
        .id
        .ok_or_else(|| AppError::NotFound("User ID not found for email".to_string()))?;

    Ok(id)
}

/// Email of the caller holding `token`. Only the OAuth callbacks need this;
/// handlers take the `AuthUser` extractor.
pub async fn get_email_from_token(token: String) -> Result<String, AppError> {
    Ok(crate::api::common::middleware::verify_token(&token)?.sub)
}

/// The caller's preferred language: the first tag of `Accept-Language`,
/// "en" when there is none.
pub async fn get_language(headers: HeaderMap) -> Result<Json<Value>, (StatusCode, String)> {
    let language = headers
        .get(HeaderName::from_static("accept-language"))
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split([',', ';']).next())
        .map(str::trim)
        .filter(|tag| !tag.is_empty() && *tag != "*")
        .unwrap_or("en");
    Ok(Json(json!({ "language": language })))
}

pub async fn delete_account(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
) -> Result<Json<Value>, AppError> {
    // One transaction: a failure part-way used to leave the account half
    // deleted.
    let mut tx = inner.db.begin().await?;
    for sql in [
        // Channels other people (editors) added to the user's groups too, or
        // deleting the groups violates the foreign key.
        "DELETE FROM channels WHERE user_id = $1 OR group_id IN (SELECT id FROM groups WHERE user_id = $1)",
        "DELETE FROM share_links WHERE group_id IN (SELECT id FROM groups WHERE user_id = $1)",
        "DELETE FROM groups WHERE user_id = $1",
        "DELETE FROM youtube_channels WHERE user_id = $1",
        "DELETE FROM subscription_plans_users WHERE user_id = $1",
        "DELETE FROM sessions WHERE user_id = $1",
        "DELETE FROM users WHERE id = $1",
    ] {
        sqlx::query(sql).bind(&user_id).execute(&mut *tx).await?;
    }
    tx.commit().await?;

    inner.redis_cache.invalidate_user(&user_id).await;
    Ok(Json(json!({ "success": "true" })))
}

#[tracing::instrument(name = "Update user password", skip(inner, payload))]
pub async fn update_password(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Json(payload): Json<UpdatePasswordRequest>,
) -> Result<Json<Value>, AppError> {
    if payload.password.is_empty() {
        return Err(AppError::Validation(
            "Password must not be empty".to_string(),
        ));
    }
    if payload.password != payload.password_confirmation {
        return Err(AppError::Validation(
            "Password and confirmation do not match".to_string(),
        ));
    }

    let password_hash = compute_password_hash(payload.password).await?;
    sqlx::query!(
        r#"UPDATE users
           SET encrypted_password = $1,
               updated_at = CURRENT_TIMESTAMP
           WHERE id = $2"#,
        password_hash,
        user_id
    )
    .execute(&inner.db)
    .await?;

    Ok(Json(json!({ "success": "true" })))
}

#[cfg(test)]
mod account_tests {
    use super::*;
    use crate::test_support::{auth_user, fixtures};

    async fn stored_hash(pool: &PgPool, user_id: &str) -> Option<String> {
        sqlx::query_scalar("SELECT encrypted_password FROM users WHERE id = $1")
            .bind(user_id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn update_password_requires_matching_confirmation() {
        let db = crate::test_db!();
        let p = &db.pool;
        let user = fixtures::user(p, None).await;
        let email = fixtures::email_of(p, &user).await;
        let before = stored_hash(p, &user).await;

        let mismatch = update_password(
            auth_user(&email, &user),
            State(db.inner_state()),
            Json(UpdatePasswordRequest {
                password: "new-secret-1".into(),
                password_confirmation: "typo".into(),
            }),
        )
        .await;
        assert!(matches!(mismatch, Err(AppError::Validation(_))));
        assert_eq!(
            stored_hash(p, &user).await,
            before,
            "nothing stored on mismatch"
        );

        let _ = update_password(
            auth_user(&email, &user),
            State(db.inner_state()),
            Json(UpdatePasswordRequest {
                password: "new-secret-1".into(),
                password_confirmation: "new-secret-1".into(),
            }),
        )
        .await
        .unwrap();
        let hash = stored_hash(p, &user).await.unwrap();
        let parsed = argon2::PasswordHash::new(&hash).unwrap();
        use argon2::PasswordVerifier;
        assert!(argon2::Argon2::default()
            .verify_password(b"new-secret-1", &parsed)
            .is_ok());
    }

    #[tokio::test]
    async fn delete_account_removes_everything_the_user_owns() {
        let db = crate::test_db!();
        let p = &db.pool;
        let user = fixtures::user(p, None).await;
        fixtures::subscribe(p, &user, "free", None).await;
        let group = fixtures::group(p, &user).await;
        fixtures::channel(p, &user, &group).await;
        let other = fixtures::user(p, None).await;
        fixtures::member(p, &group, &other, "editor").await;
        // An editor's channel in the user's group (v3 adds it under the editor).
        fixtures::channel(p, &other, &group).await;
        // The user is also a member of someone else's group.
        let others_group = fixtures::group(p, &other).await;
        fixtures::member(p, &others_group, &user, "editor").await;
        let email = fixtures::email_of(p, &user).await;

        let _ = delete_account(auth_user(&email, &user), State(db.inner_state()))
            .await
            .expect("delete succeeds");

        let left: i64 = sqlx::query_scalar(
            "SELECT (SELECT COUNT(*) FROM users WHERE id = $1) + (SELECT COUNT(*) FROM groups WHERE user_id = $1)
                  + (SELECT COUNT(*) FROM channels WHERE user_id = $1) + (SELECT COUNT(*) FROM group_members WHERE user_id = $1)",
        )
        .bind(&user)
        .fetch_one(p)
        .await
        .unwrap();
        assert_eq!(left, 0);
        let others: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM groups WHERE user_id = $1")
            .bind(&other)
            .fetch_one(p)
            .await
            .unwrap();
        assert_eq!(others, 1, "other users' groups stay");
    }

    #[tokio::test]
    async fn language_never_panics() {
        let lang = |v: Option<&str>| {
            let mut h = HeaderMap::new();
            if let Some(v) = v {
                h.insert("accept-language", v.parse().unwrap());
            }
            h
        };
        for (header, want) in [
            (None, "en"),
            (Some("en"), "en"),
            (Some("pt-BR,pt;q=0.9,en;q=0.8"), "pt-BR"),
            (Some("  fr-CA ; q=1"), "fr-CA"),
            (Some(""), "en"),
        ] {
            let Json(v) = get_language(lang(header)).await.unwrap();
            assert_eq!(v["language"], want, "{header:?}");
        }
    }
}
