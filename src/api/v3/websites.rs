use crate::api::common::middleware::AuthUser;
use crate::api::common::page_window;
use anyhow::Result;
use axum::{
    extract::{Path, Query, State},
    Json,
};
use sea_orm::{
    sea_query::Expr, ColumnTrait, EntityTrait, FromQueryResult, JoinType, QueryFilter, QuerySelect,
    RelationTrait,
};
use serde::{Deserialize, Serialize};

use crate::{
    api::{
        common::{PaginatedResponse, PaginationInfo},
        v3::entities::{channels, groups},
    },
    errors::AppError,
    InnerState,
};

#[derive(Debug, Serialize, Deserialize, FromQueryResult, Clone)]
#[serde(rename_all = "camelCase")]
pub struct WebsiteChannel {
    pub id: String,
    pub user_id: Option<String>,
    pub group_id: Option<String>,
    pub name: String,
    pub channel_id: String,
    pub thumbnail: Option<String>,
    pub created_at: Option<sea_orm::prelude::DateTime>,
    pub updated_at: Option<sea_orm::prelude::DateTime>,
    pub group_name: Option<String>,
    pub group_icon: Option<String>,
    pub url: Option<String>,
    pub content_type: String,
}

#[derive(Debug, Deserialize)]
pub struct WebsitePaginationParams {
    pub page: Option<u32>,
    pub limit: Option<u32>,
    pub search: Option<String>,
}

#[tracing::instrument(name = "Get all website channels", skip(inner))]
pub async fn all_websites_v3(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Query(params): Query<WebsitePaginationParams>,
) -> Result<Json<PaginatedResponse<WebsiteChannel>>, AppError> {
    let InnerState {
        sea_db,
        redis_cache,
        ..
    } = inner;

    let (page, limit, offset) = page_window(params.page, params.limit, 25, 100);

    let cache_key = redis_cache
        .user_key(
            &user_id,
            &format!(
                "websites:{}:{}:{}",
                page,
                limit,
                params.search.clone().unwrap_or_default()
            ),
        )
        .await;

    if let Ok(Some(cached)) = redis_cache
        .get_json::<PaginatedResponse<WebsiteChannel>>(&cache_key)
        .await
    {
        return Ok(Json(cached));
    }

    let channels_q = channels::Entity::find()
        .filter(channels::Column::UserId.eq(user_id.clone()))
        .filter(channels::Column::ContentType.eq("website"))
        .join(JoinType::LeftJoin, channels::Relation::Groups.def())
        .select_only()
        .column(channels::Column::Id)
        .column(channels::Column::UserId)
        .column(channels::Column::GroupId)
        .column(channels::Column::Name)
        .expr_as(
            Expr::cust("COALESCE(channels.channel_id, '')"),
            "channel_id",
        )
        .column(channels::Column::Thumbnail)
        .column(channels::Column::CreatedAt)
        .column(channels::Column::UpdatedAt)
        .column_as(groups::Column::Name, "group_name")
        .column_as(groups::Column::Icon, "group_icon")
        .column(channels::Column::Url)
        .column(channels::Column::ContentType);

    let channels_q = if let Some(search) = &params.search {
        if !search.trim().is_empty() {
            channels_q.filter(channels::Column::Name.ilike(format!("%{}%", search)))
        } else {
            channels_q
        }
    } else {
        channels_q
    };

    let websites: Vec<WebsiteChannel> = channels_q
        .into_model::<WebsiteChannel>()
        .all(&sea_db)
        .await?;

    let total_count = websites.len() as i64;
    let start = offset as usize;
    let end = (start + limit as usize).min(websites.len());
    let page_data = if start < websites.len() {
        websites[start..end].to_vec()
    } else {
        Vec::new()
    };

    let response = PaginatedResponse {
        data: page_data,
        pagination: PaginationInfo::new(page, limit, total_count),
    };

    let _ = redis_cache.set_json(&cache_key, &response, 300).await;

    Ok(Json(response))
}

/// Deletes one of the user's websites (a channel of type "website").
#[tracing::instrument(name = "Delete website", skip(inner))]
pub async fn delete_website_v3(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Path(website_id): Path<String>,
) -> Result<Json<crate::api::common::ApiResponse<String>>, AppError> {
    let deleted = sqlx::query(
        "DELETE FROM channels WHERE id = $1 AND user_id = $2 AND content_type = 'website'",
    )
    .bind(&website_id)
    .bind(&user_id)
    .execute(&inner.db)
    .await?
    .rows_affected();
    if deleted == 0 {
        return Err(AppError::NotFound("Website not found".to_string()));
    }
    inner.redis_cache.invalidate_user(&user_id).await;
    Ok(Json(crate::api::common::ApiResponse::success(
        "Website deleted".to_string(),
    )))
}
