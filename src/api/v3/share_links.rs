use crate::api::common::middleware::AuthUser;
use crate::api::common::page_window;
use crate::api::common::permissions::{require_group_role, GroupRole};
use anyhow::Result;
use axum::{
    extract::{Path, Query, State},
    Json,
};
use chrono::{NaiveDateTime, Utc};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, EntityTrait, FromQueryResult, JoinType, Order,
    PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, RelationTrait, Set,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    api::{
        common::{ApiResponse, PaginatedResponse, PaginationInfo},
        v3::entities::{group_members, groups, share_links},
    },
    errors::AppError,
    InnerState,
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateShareLinkRequest {
    pub group_id: String,
    pub link_code: String,
    pub link_type: String,
    pub permission: Option<String>,
    pub expires_at: Option<NaiveDateTime>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateShareLinkRequest {
    pub link_code: Option<String>,
    pub link_type: Option<String>,
    pub permission: Option<String>,
    pub expires_at: Option<NaiveDateTime>,
}

#[derive(Debug, Serialize, Deserialize, FromQueryResult, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ShareLinkResponse {
    pub id: String,
    pub group_id: String,
    pub link_code: String,
    pub link_type: String,
    pub permission: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub expires_at: Option<NaiveDateTime>,
    pub group_name: Option<String>,
    pub group_icon: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ListShareLinksParams {
    pub page: Option<u32>,
    pub limit: Option<u32>,
    pub search: Option<String>,
}

#[tracing::instrument(name = "List share links for user", skip(inner))]
pub async fn list_share_links(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Query(params): Query<ListShareLinksParams>,
) -> Result<Json<PaginatedResponse<ShareLinkResponse>>, AppError> {
    let InnerState {
        sea_db,
        redis_cache,
        ..
    } = inner;

    let (page, limit, offset) = page_window(params.page, params.limit, 20, 100);

    let cache_key = redis_cache
        .user_key(
            &user_id,
            &format!(
                "share_links:{}:{}:{}",
                page,
                limit,
                params.search.clone().unwrap_or_default()
            ),
        )
        .await;

    if let Ok(Some(cached)) = redis_cache
        .get_json::<PaginatedResponse<ShareLinkResponse>>(&cache_key)
        .await
    {
        return Ok(Json(cached));
    }

    // A subquery, not a join on group_members: the join listed each link
    // once per member of its group.
    let base_access = Condition::any()
        .add(groups::Column::UserId.eq(user_id.clone()))
        .add(
            groups::Column::Id.in_subquery(
                sea_orm::sea_query::Query::select()
                    .column(group_members::Column::GroupId)
                    .from(group_members::Entity)
                    .and_where(group_members::Column::UserId.eq(user_id.clone()))
                    .to_owned(),
            ),
        );

    let mut count_q = share_links::Entity::find()
        .join(JoinType::LeftJoin, share_links::Relation::Groups.def())
        .filter(base_access.clone());

    if let Some(search) = &params.search {
        if !search.trim().is_empty() {
            let s = format!("%{}%", search.trim());
            count_q = count_q.filter(
                Condition::any()
                    .add(share_links::Column::LinkCode.ilike(s.clone()))
                    .add(share_links::Column::LinkType.ilike(s.clone())),
            );
        }
    }

    let total_result_u64 = count_q.count(&sea_db).await?;

    let total_result = total_result_u64.try_into().unwrap();

    let mut data_q = share_links::Entity::find()
        .join(JoinType::LeftJoin, share_links::Relation::Groups.def())
        .filter(base_access)
        .select_only()
        .column(share_links::Column::Id)
        .column(share_links::Column::GroupId)
        .column(share_links::Column::LinkCode)
        .column(share_links::Column::LinkType)
        .column(share_links::Column::Permission)
        .column(share_links::Column::CreatedAt)
        .column(share_links::Column::ExpiresAt)
        .column_as(groups::Column::Name, "group_name")
        .column_as(groups::Column::Icon, "group_icon")
        .limit(limit as u64)
        .offset(offset as u64)
        .order_by(share_links::Column::CreatedAt, Order::Desc);

    if let Some(search) = &params.search {
        if !search.trim().is_empty() {
            let s = format!("%{}%", search.trim());
            data_q = data_q.filter(
                Condition::any()
                    .add(share_links::Column::LinkCode.ilike(s.clone()))
                    .add(share_links::Column::LinkType.ilike(s.clone())),
            );
        }
    }

    let share_links_result: Vec<ShareLinkResponse> = data_q
        .into_model::<ShareLinkResponse>()
        .all(&sea_db)
        .await?;

    let response = PaginatedResponse {
        data: share_links_result,
        pagination: PaginationInfo::new(page, limit, total_result),
    };

    let _ = redis_cache.set_json(&cache_key, &response, 300).await;

    Ok(Json(response))
}

#[tracing::instrument(name = "Create share link", skip(inner, payload))]
pub async fn create_share_link(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Json(payload): Json<CreateShareLinkRequest>,
) -> Result<Json<ApiResponse<ShareLinkResponse>>, AppError> {
    let InnerState {
        sea_db,
        redis_cache,
        ..
    } = inner;

    require_group_role(
        sea_db.get_postgres_connection_pool(),
        &payload.group_id,
        &user_id,
        GroupRole::Editor,
    )
    .await?;

    let id = Uuid::new_v4().to_string();
    let created_at = Some(Utc::now().naive_utc());

    let new_share_link = share_links::ActiveModel {
        id: Set(id.clone()),
        group_id: Set(payload.group_id.clone()),
        link_code: Set(payload.link_code.clone()),
        link_type: Set(payload.link_type.clone()),
        permission: Set(payload.permission),
        created_at: Set(created_at),
        expires_at: Set(payload.expires_at),
    };

    new_share_link.insert(&sea_db).await?;

    let share_link_with_group = share_links::Entity::find()
        .filter(share_links::Column::Id.eq(id.clone()))
        .join(JoinType::LeftJoin, share_links::Relation::Groups.def())
        .select_only()
        .column(share_links::Column::Id)
        .column(share_links::Column::GroupId)
        .column(share_links::Column::LinkCode)
        .column(share_links::Column::LinkType)
        .column(share_links::Column::Permission)
        .column(share_links::Column::CreatedAt)
        .column(share_links::Column::ExpiresAt)
        .column_as(groups::Column::Name, "group_name")
        .column_as(groups::Column::Icon, "group_icon")
        .into_model::<ShareLinkResponse>()
        .one(&sea_db)
        .await?
        .ok_or_else(|| AppError::NotFound("Failed to retrieve created share link".to_string()))?;

    redis_cache.invalidate_user(&user_id).await;

    Ok(Json(ApiResponse::success(share_link_with_group)))
}

#[tracing::instrument(name = "Update share link", skip(inner, payload))]
pub async fn update_share_link(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Path(share_link_id): Path<String>,
    Json(payload): Json<UpdateShareLinkRequest>,
) -> Result<Json<ApiResponse<ShareLinkResponse>>, AppError> {
    let InnerState {
        sea_db,
        redis_cache,
        ..
    } = inner;

    let existing = share_links::Entity::find()
        .filter(share_links::Column::Id.eq(share_link_id.clone()))
        .join(JoinType::LeftJoin, share_links::Relation::Groups.def())
        .join(JoinType::LeftJoin, groups::Relation::GroupMembers.def())
        .filter(
            Condition::any()
                .add(groups::Column::UserId.eq(user_id.clone()))
                .add(
                    Condition::all()
                        .add(group_members::Column::UserId.eq(user_id.clone()))
                        .add(group_members::Column::Role.is_in(vec!["admin", "editor"])),
                ),
        )
        .one(&sea_db)
        .await?;

    let share_link = match existing {
        Some(sl) => sl,
        None => {
            return Err(AppError::Permission(anyhow::anyhow!(
                "You do not have permission to update this share link"
            )))
        }
    };

    let mut active: share_links::ActiveModel = share_link.into();

    if let Some(link_code) = payload.link_code {
        active.link_code = Set(link_code);
    }
    if let Some(link_type) = payload.link_type {
        active.link_type = Set(link_type);
    }
    if let Some(permission) = payload.permission {
        active.permission = Set(Some(permission));
    }
    if let Some(expires_at) = payload.expires_at {
        active.expires_at = Set(Some(expires_at));
    }

    active.update(&sea_db).await?;

    let updated_share_link = share_links::Entity::find()
        .filter(share_links::Column::Id.eq(share_link_id.clone()))
        .join(JoinType::LeftJoin, share_links::Relation::Groups.def())
        .select_only()
        .column(share_links::Column::Id)
        .column(share_links::Column::GroupId)
        .column(share_links::Column::LinkCode)
        .column(share_links::Column::LinkType)
        .column(share_links::Column::Permission)
        .column(share_links::Column::CreatedAt)
        .column(share_links::Column::ExpiresAt)
        .column_as(groups::Column::Name, "group_name")
        .column_as(groups::Column::Icon, "group_icon")
        .into_model::<ShareLinkResponse>()
        .one(&sea_db)
        .await?
        .ok_or_else(|| AppError::NotFound("Failed to retrieve updated share link".to_string()))?;

    redis_cache.invalidate_user(&user_id).await;

    Ok(Json(ApiResponse::success(updated_share_link)))
}

#[tracing::instrument(name = "Delete share link", skip(inner))]
pub async fn delete_share_link(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Path(share_link_id): Path<String>,
) -> Result<Json<ApiResponse<String>>, AppError> {
    let InnerState {
        sea_db,
        redis_cache,
        ..
    } = inner;

    let existing = share_links::Entity::find()
        .filter(share_links::Column::Id.eq(share_link_id.clone()))
        .join(JoinType::LeftJoin, share_links::Relation::Groups.def())
        .join(JoinType::LeftJoin, groups::Relation::GroupMembers.def())
        .filter(
            Condition::any()
                .add(groups::Column::UserId.eq(user_id.clone()))
                .add(
                    Condition::all()
                        .add(group_members::Column::UserId.eq(user_id.clone()))
                        .add(group_members::Column::Role.is_in(vec!["admin", "editor"])),
                ),
        )
        .one(&sea_db)
        .await?;

    if existing.is_none() {
        return Err(AppError::Permission(anyhow::anyhow!(
            "You do not have permission to delete this share link"
        )));
    }

    let result = share_links::Entity::delete_many()
        .filter(share_links::Column::Id.eq(share_link_id.clone()))
        .exec(&sea_db)
        .await?;

    if result.rows_affected == 0 {
        return Err(AppError::NotFound(format!(
            "Share link {} not found",
            share_link_id
        )));
    }

    redis_cache.invalidate_user(&user_id).await;

    Ok(Json(ApiResponse::success(format!(
        "Share link {} deleted successfully",
        share_link_id
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{auth_user, fixtures};

    #[tokio::test]
    async fn each_link_is_listed_once_however_many_members() {
        let db = crate::test_db!();
        let p = &db.pool;
        let owner = fixtures::user(p, None).await;
        let group = fixtures::group(p, &owner).await;
        for _ in 0..3 {
            let m = fixtures::user(p, None).await;
            fixtures::member(p, &group, &m, "viewer").await;
        }
        sqlx::query(
            "INSERT INTO share_links (id, group_id, link_code, link_type) VALUES ($1, $2, $3, 'view')",
        )
        .bind(fixtures::new_id())
        .bind(&group)
        .bind(fixtures::new_id())
        .execute(p)
        .await
        .unwrap();
        let email = fixtures::email_of(p, &owner).await;

        let Json(res) = list_share_links(
            auth_user(&email, &owner),
            State(db.inner_state()),
            Query(ListShareLinksParams {
                page: None,
                limit: None,
                search: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(res.data.len(), 1);
        assert_eq!(res.pagination.total, 1);
    }
}
