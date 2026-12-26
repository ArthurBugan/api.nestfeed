use crate::errors::AppError;
use anyhow::Result;
use axum::extract::{Path, State};
use axum::Json;
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, to_string_pretty, Value};
use sqlx::{FromRow, PgPool};
use tower_cookies::Cookies;
use uuid::Uuid;

use crate::InnerState;
use crate::api::common::middleware::AuthUser;

use crate::api::v1::user::{get_email_from_token, get_user_id_from_token};

#[derive(Serialize, Deserialize, FromRow, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Channel {
    pub id: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    pub group_id: String,
    pub channel_id: String,
    pub name: String,
    pub thumbnail: String,
    pub new_content: Option<bool>,

     #[serde(rename = "content_type")]
    pub content_type: String,

    pub url: Option<String>,
    pub user_id: String,
}

#[derive(Serialize, Deserialize, FromRow, Debug)]
#[serde(rename_all = "camelCase")]
pub struct YoutubeChannel {
    pub id: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    pub url: String,
    pub channel_id: String,
    pub name: String,
    pub thumbnail: String,
    pub new_content: bool,
}

#[tracing::instrument(name = "Save YouTube channels", skip_all, fields(channel_count = channels.len()))]
pub async fn save_youtube_channels(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Json(channels): Json<Vec<YoutubeChannel>>,
) -> Result<Json<Value>, AppError> {
    replace_youtube_channels(&inner, &user_id, &channels).await
}

/// Replaces the user's saved YouTube subscriptions with `channels`, in one
/// transaction: a failed insert leaves the previous list in place.
pub async fn replace_youtube_channels(
    inner: &InnerState,
    user_id: &str,
    channels: &[YoutubeChannel],
) -> Result<Json<Value>, AppError> {
    let existing = count_all_channels(user_id.to_string(), &inner.db).await?;
    if existing as usize == channels.len() {
        return Ok(Json(json!({ "data": "Same size" })));
    }

    let mut tx = inner.db.begin().await?;
    sqlx::query("DELETE FROM youtube_channels WHERE user_id = $1")
        .bind(user_id)
        .execute(&mut *tx)
        .await?;
    bulk_insert_channels(&mut tx, user_id, channels).await?;
    tx.commit().await?;

    if let Err(e) = inner.redis_cache.del_pattern(&format!("user:{}:channels:*", user_id)).await {
        tracing::warn!("save_youtube_channels: redis DEL channels error: {:?}", e);
    }
    Ok(Json(json!({ "success": "true" })))
}

#[tracing::instrument(name = "Count all channels", skip(db), fields(user_id = %user_id))]
pub async fn count_all_channels(user_id: String, db: &PgPool) -> Result<i64, AppError> {
    let start_time = std::time::Instant::now();
    tracing::debug!("Starting count_all_channels for user_id: {}", user_id);

    let count: i64 =
        match sqlx::query_scalar("SELECT COUNT(*) FROM youtube_channels where user_id = $1")
            .bind(&user_id)
            .fetch_one(db)
            .await
        {
            Ok(count) => {
                tracing::debug!("count_all_channels: Found {} channels", count);
                count
            }
            Err(e) => {
                tracing::error!(
                    "count_all_channels: Database error while counting channels: {:?}",
                    e
                );
                return Err(AppError::from(e));
            }
        };

    let duration = start_time.elapsed();
    tracing::debug!("count_all_channels: Completed in {:?}", duration);
    Ok(count)
}

/// Inserts all `channels` with one parameterized statement (values are bound,
/// never spliced into SQL or CSV).
async fn bulk_insert_channels(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    user_id: &str,
    channels: &[YoutubeChannel],
) -> Result<(), AppError> {
    let mut ids = Vec::with_capacity(channels.len());
    for channel in channels {
        ids.push(
            channel
                .id
                .clone()
                .ok_or_else(|| AppError::Validation(format!("Channel {} has no ID", channel.name)))?,
        );
    }
    let names: Vec<&str> = channels.iter().map(|c| c.name.as_str()).collect();
    let thumbnails: Vec<&str> = channels.iter().map(|c| c.thumbnail.as_str()).collect();
    let new_content: Vec<bool> = channels.iter().map(|c| c.new_content).collect();
    let channel_ids: Vec<String> = channels.iter().map(|c| format!("{}/{}", user_id, c.channel_id)).collect();
    let urls: Vec<&str> = channels.iter().map(|c| c.url.as_str()).collect();

    sqlx::query(
        "INSERT INTO youtube_channels (id, name, thumbnail, new_content, channel_id, user_id, url)
         SELECT id, name, thumbnail, new_content, channel_id, $6, url
         FROM UNNEST($1::text[], $2::text[], $3::text[], $4::bool[], $5::text[], $7::text[])
              AS t(id, name, thumbnail, new_content, channel_id, url)",
    )
    .bind(&ids)
    .bind(&names)
    .bind(&thumbnails)
    .bind(&new_content)
    .bind(&channel_ids)
    .bind(user_id)
    .bind(&urls)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
