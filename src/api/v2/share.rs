use crate::api::common::middleware::AuthUser;
use crate::api::common::permissions::{require_group_role, GroupRole};
use axum::{
    extract::{Path, State},
    Json,
};
use chrono::{Duration, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

use crate::api::common::group_copy::copy_group_tree;
use crate::api::common::limits::enforce_group_sharing_allowed;
use crate::api::v2::groups::Group;
use crate::api::{common::ApiResponse, v2::channels::ChannelWithGroup};
use crate::{errors::AppError, InnerState};

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerateShareLinkRequest {
    pub group_id: String,
    pub link_type: String,
    pub permission: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerateShareLinkResponse {
    pub share_link: String,
}

#[derive(Debug, FromRow, Deserialize, Serialize)]
pub struct ShareLink {
    pub id: String,
    pub group_id: String,
    pub link_code: String,
    pub link_type: String,
    pub permission: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub expires_at: Option<NaiveDateTime>,
}

#[derive(Debug, Deserialize, FromRow, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumedShareLinkResponse {
    pub group_id: String,
    pub group_name: String,
    pub group_description: Option<String>,
    pub link_type: String,
    pub permission: Option<String>,
    pub channel_count: i64,
    pub channels: Vec<ChannelWithGroup>,
}

#[tracing::instrument(name = "Generate share link", skip(inner))]
pub async fn generate_share_link(
    State(inner): State<InnerState>,
    AuthUser { user_id, .. }: AuthUser,
    Json(payload): Json<GenerateShareLinkRequest>,
) -> Result<Json<ApiResponse<GenerateShareLinkResponse>>, AppError> {
    let InnerState { db, .. } = inner;

    require_group_role(&db, &payload.group_id, &user_id, GroupRole::Admin).await?;

    enforce_group_sharing_allowed(&db, &user_id).await?;

    let share_link_id = Uuid::new_v4().to_string(); // Generate UUID for id
    let link_code = Uuid::new_v4().to_string();
    let expires_at = Utc::now() + Duration::days(7); // Link valid for 7 days

    let new_share_link = match sqlx::query_as::<_, ShareLink>(
        r#"
        INSERT INTO share_links (id, group_id, link_code, link_type, permission, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        RETURNING id, group_id, link_code, link_type, permission, created_at, expires_at
        "#,
    )
    .bind(&share_link_id) // Bind the generated ID
    .bind(&payload.group_id)
    .bind(&link_code)
    .bind(&payload.link_type)
    .bind(payload.permission)
    .bind(expires_at)
    .fetch_one(&db)
    .await
    {
        Ok(share_link) => share_link,
        Err(e) => {
            tracing::error!(
                "generate_share_link: Database error while inserting share link {}: {:?}",
                link_code,
                e
            );
            return Err(AppError::from(e));
        }
    };

    inner.redis_cache.invalidate_user(&user_id).await;

    let share_link_url = format!(
        "{}/share/{}/{}",
        std::env::var("GROUPIFY_HOST").unwrap_or_else(|_| "http://localhost:3000".to_string()),
        new_share_link.link_type,
        new_share_link.link_code
    );

    Ok(Json(ApiResponse::success(GenerateShareLinkResponse {
        share_link: share_link_url,
    })))
}

/// A live (unexpired) share link with its group and the group's channels.
async fn load_share_link(
    db: &sqlx::PgPool,
    link_code: &str,
    link_type: Option<&str>,
) -> Result<(ShareLink, Group, Vec<ChannelWithGroup>), AppError> {
    let share_link = sqlx::query_as::<_, ShareLink>(
        r#"
        SELECT id, group_id, link_code, link_type, permission, created_at, expires_at
        FROM share_links
        WHERE link_code = $1 AND ($2::text IS NULL OR link_type = $2)
        "#,
    )
    .bind(link_code)
    .bind(link_type)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| AppError::NotFound("Share link not found".to_string()))?;

    if share_link
        .expires_at
        .is_some_and(|expires_at| Utc::now().naive_utc() > expires_at)
    {
        return Err(AppError::NotFound("Share link has expired".to_string()));
    }

    let group = sqlx::query_as::<_, Group>("SELECT * FROM groups WHERE id = $1")
        .bind(&share_link.group_id)
        .fetch_one(db)
        .await?;

    // Holding the link is what grants the look: the caller isn't a member
    // yet, so this doesn't filter by membership (which made it come back
    // empty).
    let channels = sqlx::query_as::<_, ChannelWithGroup>(
        r#"SELECT c.*, g.name AS group_name, g.icon AS group_icon
           FROM channels c JOIN groups g ON g.id = c.group_id
           WHERE c.group_id = $1
           ORDER BY c.created_at DESC"#,
    )
    .bind(&share_link.group_id)
    .fetch_all(db)
    .await?;

    Ok((share_link, group, channels))
}

#[tracing::instrument(name = "Get share link details", skip(inner))]
pub async fn get_share_link(
    _user: AuthUser,
    State(inner): State<InnerState>,
    Path(link_code): Path<String>,
) -> Result<Json<ApiResponse<ConsumedShareLinkResponse>>, AppError> {
    let (share_link, group, channels) = load_share_link(&inner.db, &link_code, None).await?;
    Ok(Json(ApiResponse::success(ConsumedShareLinkResponse {
        group_id: group.id.unwrap_or_default(),
        group_name: group.name,
        group_description: group.description,
        link_type: share_link.link_type,
        permission: share_link.permission,
        channel_count: channels.len() as i64,
        channels,
    })))
}

#[tracing::instrument(name = "Consume share link", skip(inner))]
pub async fn consume_share_link(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
    Path((link_type, link_code)): Path<(String, String)>,
) -> Result<Json<ApiResponse<ConsumedShareLinkResponse>>, AppError> {
    let db = &inner.db;
    let (share_link, group, channels) = load_share_link(db, &link_code, Some(&link_type)).await?;
    let group_id = group.id.clone().unwrap_or_default();

    let response = match share_link.link_type.as_str() {
        "copy" => {
            let copy_name = format!("Copy of {}", group.name);
            let new_group_id = copy_group_tree(db, &group_id, &user_id, &copy_name).await?;
            ConsumedShareLinkResponse {
                group_id: new_group_id,
                group_name: copy_name,
                group_description: group.description,
                link_type: share_link.link_type,
                permission: share_link.permission,
                channel_count: channels.len() as i64,
                channels,
            }
        }
        kind @ ("view" | "edit" | "admin") => {
            let role = match kind {
                "view" => "viewer",
                "edit" => "editor",
                _ => "admin",
            };
            sqlx::query(
                r#"
                INSERT INTO group_members (id, group_id, user_id, role)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (group_id, user_id)
                DO UPDATE SET role = EXCLUDED.role, updated_at = CURRENT_TIMESTAMP
                "#,
            )
            .bind(Uuid::now_v7().to_string())
            .bind(&group_id)
            .bind(&user_id)
            .bind(role)
            .execute(db)
            .await?;
            ConsumedShareLinkResponse {
                group_id,
                group_name: group.name,
                group_description: group.description,
                link_type: share_link.link_type,
                permission: Some(role.to_string()),
                channel_count: channels.len() as i64,
                channels,
            }
        }
        _ => return Err(AppError::BadRequest("Unknown link type".to_string())),
    };

    inner.redis_cache.invalidate_user(&user_id).await;
    Ok(Json(ApiResponse::success(response)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{auth_user, fixtures};

    async fn link(pool: &sqlx::PgPool, group: &str, kind: &str) -> String {
        let code = fixtures::new_id();
        sqlx::query(
            "INSERT INTO share_links (id, group_id, link_code, link_type, expires_at)
             VALUES ($1, $2, $3, $4, now() + interval '1 day')",
        )
        .bind(fixtures::new_id())
        .bind(group)
        .bind(&code)
        .bind(kind)
        .execute(pool)
        .await
        .unwrap();
        code
    }

    async fn count(pool: &sqlx::PgPool, sql: &'static str, arg: &str) -> i64 {
        sqlx::query_scalar(sql)
            .bind(arg)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Owner's group with a subgroup: 2 channels on top, 1 below.
    async fn shared_tree(pool: &sqlx::PgPool) -> (String, String) {
        let owner = fixtures::user(pool, None).await;
        let root = fixtures::group(pool, &owner).await;
        let child = fixtures::group(pool, &owner).await;
        sqlx::query("UPDATE groups SET parent_id = $1, nesting_level = 1 WHERE id = $2")
            .bind(&root)
            .bind(&child)
            .execute(pool)
            .await
            .unwrap();
        fixtures::channel(pool, &owner, &root).await;
        fixtures::channel(pool, &owner, &root).await;
        fixtures::channel(pool, &owner, &child).await;
        (owner, root)
    }

    #[tokio::test]
    async fn copy_link_copies_the_whole_tree_with_channels() {
        let db = crate::test_db!();
        let p = &db.pool;
        let (_, root) = shared_tree(p).await;
        let code = link(p, &root, "copy").await;
        let me = fixtures::user(p, None).await;
        fixtures::subscribe(p, &me, "basic", None).await;
        let email = fixtures::email_of(p, &me).await;

        let Json(res) = consume_share_link(
            auth_user(&email, &me),
            State(db.inner_state()),
            Path(("copy".into(), code)),
        )
        .await
        .unwrap();
        let copy = res.data.unwrap();
        assert_eq!(
            copy.channel_count, 2,
            "the shared group's channels are listed"
        );

        assert_eq!(
            count(p, "SELECT COUNT(*) FROM groups WHERE user_id = $1", &me).await,
            2
        );
        assert_eq!(
            count(p, "SELECT COUNT(*) FROM channels WHERE user_id = $1", &me).await,
            3
        );
        assert_eq!(
            count(p, "SELECT COUNT(*) FROM groups WHERE id = $1 AND parent_id IS NULL AND name LIKE 'Copy of %'", &copy.group_id).await,
            1
        );
        assert_eq!(
            count(
                p,
                "SELECT COUNT(*) FROM groups WHERE parent_id = $1",
                &copy.group_id
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn copy_respects_the_plan_and_writes_nothing_when_refused() {
        let db = crate::test_db!();
        let p = &db.pool;
        let (_, root) = shared_tree(p).await;
        let code = link(p, &root, "copy").await;
        let me = fixtures::user(p, None).await;
        fixtures::subscribe(p, &me, "free", None).await; // no subgroups
        let email = fixtures::email_of(p, &me).await;

        let res = consume_share_link(
            auth_user(&email, &me),
            State(db.inner_state()),
            Path(("copy".into(), code)),
        )
        .await;
        assert!(matches!(res, Err(AppError::Permission(_))));
        assert_eq!(
            count(p, "SELECT COUNT(*) FROM groups WHERE user_id = $1", &me).await,
            0
        );
    }

    #[tokio::test]
    async fn collaboration_links_grant_roles_and_list_channels() {
        let db = crate::test_db!();
        let p = &db.pool;
        let (_, root) = shared_tree(p).await;
        for (kind, role) in [("view", "viewer"), ("edit", "editor"), ("admin", "admin")] {
            let code = link(p, &root, kind).await;
            let me = fixtures::user(p, None).await;
            let email = fixtures::email_of(p, &me).await;
            let Json(res) = consume_share_link(
                auth_user(&email, &me),
                State(db.inner_state()),
                Path((kind.into(), code)),
            )
            .await
            .unwrap_or_else(|e| panic!("{kind}: {e}"));
            assert_eq!(res.data.unwrap().channel_count, 2, "{kind}");
            let granted: String = sqlx::query_scalar(
                "SELECT role FROM group_members WHERE group_id = $1 AND user_id = $2",
            )
            .bind(&root)
            .bind(&me)
            .fetch_one(p)
            .await
            .unwrap();
            assert_eq!(granted, role);
        }
    }

    #[tokio::test]
    async fn expired_and_unknown_links_are_not_found() {
        let db = crate::test_db!();
        let p = &db.pool;
        let (_, root) = shared_tree(p).await;
        let code = link(p, &root, "view").await;
        sqlx::query(
            "UPDATE share_links SET expires_at = now() - interval '1 minute' WHERE link_code = $1",
        )
        .bind(&code)
        .execute(p)
        .await
        .unwrap();
        let me = fixtures::user(p, None).await;
        let email = fixtures::email_of(p, &me).await;
        for code in [code, "nope".to_string()] {
            let res =
                get_share_link(auth_user(&email, &me), State(db.inner_state()), Path(code)).await;
            assert!(matches!(res, Err(AppError::NotFound(_))));
        }
    }
}
