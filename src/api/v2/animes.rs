use crate::api::common::middleware::AuthUser;
use crate::api::common::utils::timeout_query;
use crate::errors::AppError;
use crate::InnerState;
use anyhow::Result;
use axum::extract::{Query, State};
use axum::Json;
use chrono::NaiveDateTime;
use sea_orm::FromQueryResult;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, Postgres, QueryBuilder};

/// Pagination parameters for anime queries
#[derive(Debug, Deserialize)]
pub struct AnimePaginationParams {
    pub page: Option<i32>,
    pub limit: Option<i32>,
    pub search: Option<String>,
}

/// Paginated response structure for animes
#[derive(Debug, Serialize, Deserialize)]
pub struct PaginatedAnimesResponse {
    pub data: Vec<UnifiedAnime>,
    pub pagination: PaginationInfo,
}

/// Pagination metadata
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaginationInfo {
    pub total: i64,
    pub page: i32,
    pub limit: i32,
    pub total_pages: i32,
}

#[derive(Deserialize, Serialize, Debug, Clone, FromRow, FromQueryResult)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedAnime {
    pub id: String,
    pub user_id: Option<String>,
    pub group_id: Option<String>,
    pub content_type: Option<String>,
    pub name: String,
    pub channel_id: String,
    pub thumbnail: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    pub group_name: Option<String>,
    pub group_icon: Option<String>,
    pub average_rating: Option<f64>,
    pub url: Option<String>,
    pub launch_year: Option<i32>,
}

/// The user's anime channels plus the catalog titles they don't have yet,
/// as one filtered subquery.
fn push_combined_animes(builder: &mut QueryBuilder<Postgres>, user_id: &str, search: Option<&str>) {
    builder.push(
        r#"(
            SELECT ch.id, ch.user_id, ch.group_id, ch.name, ch.channel_id, ch.thumbnail,
                   ch.created_at, ch.updated_at, g.name AS group_name, g.icon AS group_icon,
                   ch.url, ch.content_type,
                   NULL::float8 AS average_rating, NULL::int AS launch_year
            FROM channels ch
            LEFT JOIN groups g ON g.id = ch.group_id
            WHERE ch.content_type = 'anime' AND ch.user_id = "#,
    );
    builder.push_bind(user_id.to_string());
    builder.push(
        r#"
            UNION ALL
            SELECT c.id, NULL, NULL, c.title, c.channel_id, c.poster_image_url,
                   NULL, NULL, c.title, NULL, c.id, 'anime',
                   c.average_rating, c.launch_year
            FROM crunchyroll_channels c
            WHERE NOT EXISTS (
                SELECT 1 FROM channels c2
                WHERE c2.name = c.title AND c2.content_type = 'anime' AND c2.user_id = "#,
    );
    builder.push_bind(user_id.to_string());
    builder.push(")) AS combined_animes");
    if let Some(search) = search {
        builder.push(" WHERE name ILIKE ");
        builder.push_bind(format!("%{}%", search));
    }
}

#[tracing::instrument(name = "Get all animes", skip(inner))]
pub async fn all_animes(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Query(params): Query<AnimePaginationParams>,
) -> Result<Json<PaginatedAnimesResponse>, AppError> {
    let _start_time = std::time::Instant::now();
    let InnerState { db, .. } = inner;

    let page = params.page.unwrap_or(1).max(1);
    let limit = params.limit.unwrap_or(25).clamp(1, 100);
    let offset = (page - 1) * limit;

    let redis_cache = &inner.redis_cache;
    let cache_key = redis_cache
        .user_key(
            &user_id,
            &format!(
                "v2_animes:{}:{}:{}",
                page,
                limit,
                params.search.clone().unwrap_or_default()
            ),
        )
        .await;

    if let Ok(Some(cached_response)) = redis_cache
        .get_json::<PaginatedAnimesResponse>(&cache_key)
        .await
    {
        return Ok(Json(cached_response));
    }

    let fetch_timeout = tokio::time::Duration::from_secs(10);

    let search = params
        .search
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let mut builder: QueryBuilder<Postgres> = QueryBuilder::new("SELECT * FROM ");
    push_combined_animes(&mut builder, &user_id, search);
    builder.push(" ORDER BY name DESC LIMIT ");
    builder.push_bind(limit);
    builder.push(" OFFSET ");
    builder.push_bind(offset);
    let animes: Vec<UnifiedAnime> = timeout_query(
        fetch_timeout,
        builder.build_query_as::<UnifiedAnime>().fetch_all(&db),
    )
    .await?;

    // Counted over the very same rows, so the total matches the pages.
    let mut count_builder: QueryBuilder<Postgres> = QueryBuilder::new("SELECT COUNT(*) FROM ");
    push_combined_animes(&mut count_builder, &user_id, search);
    let total_count: i64 = timeout_query(
        fetch_timeout,
        count_builder.build_query_scalar::<i64>().fetch_one(&db),
    )
    .await?;

    let total_pages = ((total_count as f64) / (limit as f64)).ceil() as i32;

    let response = PaginatedAnimesResponse {
        data: animes,
        pagination: PaginationInfo {
            total: total_count,
            page,
            limit,
            total_pages,
        },
    };

    let redis_cache = &inner.redis_cache;
    if let Err(e) = redis_cache.set_json(&cache_key, &response, 300).await {
        tracing::warn!("all_animes: redis SETEX error: {:?}", e);
    }

    Ok(Json(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{auth_user, fixtures};

    #[tokio::test]
    async fn total_counts_the_rows_the_list_returns() {
        let db = crate::test_db!();
        let p = &db.pool;
        let me = fixtures::user(p, None).await;
        let group = fixtures::group(p, &me).await;
        // A YouTube channel is not an anime and must not count.
        fixtures::channel(p, &me, &group).await;
        for title in ["Alpha", "Beta"] {
            sqlx::query(
                "INSERT INTO crunchyroll_channels (id, title, channel_id) VALUES ($1, $2, 'cr')",
            )
            .bind(fixtures::new_id())
            .bind(title)
            .execute(p)
            .await
            .unwrap();
        }
        let email = fixtures::email_of(p, &me).await;

        for search in [None, Some("alp".to_string())] {
            let Json(res) = all_animes(
                auth_user(&email, &me),
                State(db.inner_state()),
                Query(AnimePaginationParams {
                    page: Some(1),
                    limit: Some(25),
                    search: search.clone(),
                }),
            )
            .await
            .unwrap();
            assert_eq!(res.pagination.total, res.data.len() as i64, "{search:?}");
        }
    }
}
