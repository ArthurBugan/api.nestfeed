use crate::api::v1::user::{get_confirmation_token_from_user, User};
use crate::errors::AppError; // Added
use crate::InnerState;
use axum::extract::{Path, State};
use axum::Json;
use serde_json::{json, Value};
use sqlx::PgPool;

#[tracing::instrument(name = "Confirm a pending subscriber", skip(subscription_token, inner), fields(subscription_token_length = subscription_token.len()))]
pub async fn confirm(
    State(inner): State<InnerState>,
    Path(subscription_token): Path<String>,
) -> Result<Json<Value>, AppError> {
    let InnerState { db, .. } = inner;

    let subscriber_id = get_confirmation_token_from_user(&db, subscription_token).await?;

    let user_id_string = confirm_subscriber(&db, subscriber_id).await?;

    Ok(Json(
        json!({ "message": "Subscription confirmed successfully", "user_id": user_id_string }),
    ))
}

#[tracing::instrument(name = "Mark subscriber as confirmed", skip(subscriber_id, pool), fields(subscriber_id = %subscriber_id))]
pub async fn confirm_subscriber(pool: &PgPool, subscriber_id: String) -> Result<String, AppError> {
    tracing::info!("Marking subscriber as confirmed: {}", subscriber_id);

    let user = sqlx::query_as::<_, User>(r#"UPDATE users SET email_confirmed_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP WHERE id = $1 returning *"#)
        .bind(&subscriber_id)
        .fetch_one(pool)
        .await
        .map_err(|e| {
            tracing::error!("Database error while confirming subscriber {}: {:?}", subscriber_id, e);
            AppError::Database(anyhow::Error::from(e).context("Failed to confirm subscriber"))
        })?;

    let user_id = user.id.ok_or_else(|| {
        tracing::error!(
            "User ID not found after confirmation for subscriber: {}",
            subscriber_id
        );
        AppError::NotFound("User ID not found after confirmation".to_string())
    })?;

    Ok(user_id)
}
