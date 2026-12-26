use crate::api::common::middleware::AuthUser;
use anyhow::Result;
use axum::{extract::State, Json};
use chrono::{DateTime, FixedOffset, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use sea_orm::{ColumnTrait, EntityTrait, FromQueryResult, QueryFilter};
use serde::{Deserialize, Serialize};

use crate::{
    api::{
        common::ApiResponse,
        v3::entities::{subscription_plans, subscription_plans_users, users},
    },
    errors::AppError,
    InnerState,
};

#[derive(Debug, Serialize, Deserialize, FromQueryResult)]
#[serde(rename_all = "camelCase")]
pub struct User {
    pub id: String,
    pub email: String,
    pub username: String,
    pub created_at: NaiveDateTime,
    pub updated_at: NaiveDateTime,
    pub plan_name: String,
    pub max_channels: i32,
    pub max_groups: i32,
    pub can_create_subgroups: bool,
    pub price_monthly: Decimal,
    pub price_yearly: Decimal,
    pub subscription_start_date: DateTime<FixedOffset>,
    pub subscription_end_date: DateTime<FixedOffset>,
    pub group_count: i32,
    pub channel_count: i32,
    pub can_add_channel: bool,
    pub can_add_group: bool,
    /// True when the user has a Google (YouTube) session linked, so
    /// playlist imports can be resolved with their own authorization
    /// (spec 007/008 — replaces client API keys).
    pub youtube_synced: bool,
}

#[tracing::instrument(name = "Get current user data", skip(inner))]
pub async fn me(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
) -> Result<Json<ApiResponse<User>>, AppError> {
    let db = &inner.sea_db;

    let user = match users::Entity::find()
        .filter(users::Column::Id.eq(user_id.clone()))
        .one(db)
        .await?
    {
        Some(u) => u,
        None => {
            return Err(AppError::Permission(anyhow::anyhow!(
                "You do not have permission to modify this user"
            )))
        }
    };

    // COUNT(*) is a BIGINT: decoding it as i32 failed, and the error was
    // swallowed into zeros.
    let (group_count, channels_count, youtube_synced): (i64, i64, bool) = sqlx::query_as(
        r#"SELECT
               (SELECT COUNT(*) FROM groups WHERE user_id = $1),
               (SELECT COUNT(*) FROM channels WHERE user_id = $1),
               -- A Google session lets the backend resolve playlists with the
               -- user's own authorization.
               EXISTS(SELECT 1 FROM sessions WHERE user_id = $1 AND provider = 'google')"#,
    )
    .bind(&user_id)
    .fetch_one(&inner.db)
    .await?;
    let group_count = i32::try_from(group_count).unwrap_or(i32::MAX);
    let channels_count = i32::try_from(channels_count).unwrap_or(i32::MAX);

    let subscription_plans_users = subscription_plans_users::Entity::find()
        .filter(subscription_plans_users::Column::UserId.eq(user_id))
        .find_also_related(subscription_plans::Entity)
        .all(db)
        .await?;

    // The latest active subscription, as the plan limits use.
    let now = Utc::now().fixed_offset();
    let current = subscription_plans_users
        .into_iter()
        .filter(|(sub_user, _)| sub_user.ended_at.is_none_or(|end| end > now))
        .max_by_key(|(sub_user, _)| sub_user.started_at);

    if let Some((active_subscription, Some(plan))) = current {
        return Ok(Json(ApiResponse::success(User {
            id: user.id,
            email: user.email,
            username: user.display_name.unwrap_or_default(),
            created_at: user.created_at.unwrap_or_default(),
            updated_at: user.updated_at.unwrap_or_default(),

            plan_name: plan.name,
            max_channels: plan.max_channels,
            max_groups: plan.max_groups,
            can_create_subgroups: plan.can_create_subgroups,
            price_monthly: plan.price_monthly,
            price_yearly: plan.price_yearly,

            subscription_start_date: active_subscription.started_at.unwrap_or_default(),
            subscription_end_date: active_subscription.ended_at.unwrap_or_default(),

            group_count,
            channel_count: channels_count,

            can_add_channel: channels_count < plan.max_channels,
            can_add_group: group_count < plan.max_groups,
            youtube_synced,
        })));
    }

    Ok(Json(ApiResponse::error(
        "No active subscription".to_string(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{auth_user, fixtures};

    #[tokio::test]
    async fn me_reports_real_usage_counts() {
        let db = crate::test_db!();
        let p = &db.pool;
        let user = fixtures::user(p, None).await;
        fixtures::subscribe(p, &user, "free", None).await;
        let g1 = fixtures::group(p, &user).await;
        let g2 = fixtures::group(p, &user).await;
        for g in [&g1, &g1, &g2] {
            fixtures::channel(p, &user, g).await;
        }
        let email = fixtures::email_of(p, &user).await;

        let Json(res) = me(auth_user(&email, &user), State(db.inner_state()))
            .await
            .unwrap();
        let me = res.data.expect("active plan");
        assert_eq!((me.group_count, me.channel_count), (2, 3));
        assert_eq!(me.can_add_group, 2 < me.max_groups);
    }
}
