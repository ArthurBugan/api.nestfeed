use crate::errors::AppError;

#[derive(Debug, sqlx::FromRow)]
pub struct PlanLimits {
    max_channels: i32,
    max_groups: i32,
    can_create_subgroups: bool,
}

#[derive(Debug)]
pub struct UsageCounts {
    channels_total: i64,
    groups_total: i64,
    channels_in_group: i64,
}

pub async fn get_active_plan_limits(
    db: &sqlx::PgPool,
    user_id: &str,
) -> Result<PlanLimits, AppError> {
    let plan = sqlx::query_as::<_, PlanLimits>(
        r#"SELECT sp.max_channels, sp.max_groups, sp.can_create_subgroups
           FROM subscription_plans_users spu
           INNER JOIN subscription_plans sp ON sp.id = spu.subscription_plan_id
           WHERE spu.user_id = $1
             AND (spu.ended_at IS NULL OR spu.ended_at > CURRENT_TIMESTAMP)
           ORDER BY spu.started_at DESC
           LIMIT 1"#,
    )
    .bind(user_id)
    .fetch_optional(db)
    .await?;

    match plan {
        Some(p) => Ok(p),
        None => Err(AppError::NotFound(
            "No active subscription plan found".to_string(),
        )),
    }
}

pub async fn get_usage_counts(
    db: &sqlx::PgPool,
    user_id: &str,
    group_id: &str,
) -> Result<UsageCounts, AppError> {
    let channels_total =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM channels WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(db)
            .await?;

    let channels_in_group = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM channels WHERE user_id = $1 AND group_id = $2",
    )
    .bind(user_id)
    .bind(group_id)
    .fetch_one(db)
    .await?;

    let groups_total =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM groups WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(db)
            .await?;

    tracing::info!(
        "Channels total: {}, channels in group: {}, groups total: {}",
        channels_total,
        channels_in_group,
        groups_total
    );
    Ok(UsageCounts {
        channels_total,
        groups_total,
        channels_in_group,
    })
}

pub async fn enforce_channel_addition_limit(
    db: &sqlx::PgPool,
    user_id: &str,
    group_id: &str,
    incoming_count: i64,
) -> Result<(), AppError> {
    let plan = get_active_plan_limits(db, user_id).await?;
    let usage = get_usage_counts(db, user_id, group_id).await?;

    let remaining_channels = (plan.max_channels as i64) - usage.channels_in_group;
    tracing::info!(
        "Remaining channels: {}, incoming count: {}",
        remaining_channels,
        incoming_count
    );
    if incoming_count > remaining_channels {
        return Err(AppError::Permission(anyhow::anyhow!(format!(
            "Channel limit exceeded: attempting to add {}, remaining {}",
            incoming_count, remaining_channels
        ))));
    }

    if usage.groups_total > plan.max_groups as i64 {
        return Err(AppError::Permission(anyhow::anyhow!(
            "Group limit exceeded for current plan"
        )));
    }

    Ok(())
}

pub async fn enforce_group_creation_limit(
    db: &sqlx::PgPool,
    user_id: &str,
    is_subgroup: bool,
) -> Result<(), AppError> {
    let plan = get_active_plan_limits(db, user_id).await?;

    if is_subgroup && !plan.can_create_subgroups {
        return Err(AppError::Permission(anyhow::anyhow!(
            "Current plan does not allow creating subgroups"
        )));
    }

    let groups_total =
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM groups WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(db)
            .await?;

    if groups_total >= plan.max_groups as i64 {
        return Err(AppError::Permission(anyhow::anyhow!(
            "Group limit exceeded for current plan: used {} of {}",
            groups_total,
            plan.max_groups
        )));
    }

    Ok(())
}

/// Whether `user_id` may receive a copy of a group tree of `groups` groups,
/// the largest holding `largest_group` channels.
pub async fn enforce_group_copy_limit(
    db: &sqlx::PgPool,
    user_id: &str,
    groups: i64,
    largest_group: i64,
) -> Result<(), AppError> {
    let plan = get_active_plan_limits(db, user_id).await?;
    let owned: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM groups WHERE user_id = $1")
        .bind(user_id)
        .fetch_one(db)
        .await?;
    if groups > 1 && !plan.can_create_subgroups {
        return Err(AppError::Permission(anyhow::anyhow!(
            "Current plan does not allow subgroups"
        )));
    }
    if owned + groups > plan.max_groups as i64 {
        return Err(AppError::Permission(anyhow::anyhow!(
            "Group limit exceeded for current plan: {} owned, {} to copy, {} allowed",
            owned,
            groups,
            plan.max_groups
        )));
    }
    if largest_group > plan.max_channels as i64 {
        return Err(AppError::Permission(anyhow::anyhow!(
            "Channel limit exceeded for current plan: a group holds {}, {} allowed",
            largest_group,
            plan.max_channels
        )));
    }
    Ok(())
}

pub async fn enforce_group_sharing_allowed(
    db: &sqlx::PgPool,
    user_id: &str,
) -> Result<(), AppError> {
    let plan_name = sqlx::query_scalar::<_, String>(
        r#"SELECT sp.name
           FROM subscription_plans_users spu
           INNER JOIN subscription_plans sp ON sp.id = spu.subscription_plan_id
           WHERE spu.user_id = $1
             AND (spu.ended_at IS NULL OR spu.ended_at > CURRENT_TIMESTAMP)
           ORDER BY spu.started_at DESC
           LIMIT 1"#,
    )
    .bind(user_id)
    .fetch_optional(db)
    .await?;

    match plan_name {
        Some(name) => {
            let lname = name.to_lowercase();
            let allowed = lname.contains("basic") || lname.contains("pro");
            if !allowed {
                return Err(AppError::Permission(anyhow::anyhow!(
                    "Current plan does not allow sharing groups"
                )));
            }
            Ok(())
        }
        None => Err(AppError::NotFound(
            "No active subscription plan found".to_string(),
        )),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fixtures;

    fn is_permission(r: &Result<(), AppError>) -> bool {
        matches!(r, Err(AppError::Permission(_)))
    }

    #[tokio::test]
    async fn active_plan_is_the_latest_unexpired_one() {
        let db = crate::test_db!();
        let user = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &user, "pro", Some(1)).await; // expired
        fixtures::subscribe(&db.pool, &user, "free", None).await;

        let plan = get_active_plan_limits(&db.pool, &user).await.unwrap();
        assert_eq!(plan.max_groups, 3);
        assert_eq!(plan.max_channels, 20);
        assert!(!plan.can_create_subgroups);
    }

    #[tokio::test]
    async fn no_plan_or_only_expired_plan_is_not_found() {
        let db = crate::test_db!();
        let user = fixtures::user(&db.pool, None).await;
        assert!(matches!(
            get_active_plan_limits(&db.pool, &user).await,
            Err(AppError::NotFound(_))
        ));

        fixtures::subscribe(&db.pool, &user, "basic", Some(2)).await;
        assert!(matches!(
            get_active_plan_limits(&db.pool, &user).await,
            Err(AppError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn usage_counts_are_scoped_to_user_and_group() {
        let db = crate::test_db!();
        let user = fixtures::user(&db.pool, None).await;
        let other = fixtures::user(&db.pool, None).await;
        let g1 = fixtures::group(&db.pool, &user).await;
        let g2 = fixtures::group(&db.pool, &user).await;
        let og = fixtures::group(&db.pool, &other).await;
        fixtures::channel(&db.pool, &user, &g1).await;
        fixtures::channel(&db.pool, &user, &g1).await;
        fixtures::channel(&db.pool, &user, &g2).await;
        fixtures::channel(&db.pool, &other, &og).await;

        let usage = get_usage_counts(&db.pool, &user, &g1).await.unwrap();
        assert_eq!(usage.channels_total, 3);
        assert_eq!(usage.channels_in_group, 2);
        assert_eq!(usage.groups_total, 2);
    }

    #[tokio::test]
    async fn free_plan_blocks_fourth_group_and_subgroups() {
        let db = crate::test_db!();
        let user = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &user, "free", None).await;

        assert!(is_permission(
            &enforce_group_creation_limit(&db.pool, &user, true).await
        ));
        for _ in 0..2 {
            fixtures::group(&db.pool, &user).await;
        }
        assert!(enforce_group_creation_limit(&db.pool, &user, false)
            .await
            .is_ok());
        fixtures::group(&db.pool, &user).await;
        assert!(is_permission(
            &enforce_group_creation_limit(&db.pool, &user, false).await
        ));
    }

    #[tokio::test]
    async fn basic_plan_allows_subgroups() {
        let db = crate::test_db!();
        let user = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &user, "basic", None).await;
        assert!(enforce_group_creation_limit(&db.pool, &user, true)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn channel_limit_counts_remaining_slots() {
        let db = crate::test_db!();
        let user = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &user, "free", None).await;
        let group = fixtures::group(&db.pool, &user).await;
        for _ in 0..18 {
            fixtures::channel(&db.pool, &user, &group).await;
        }
        assert!(enforce_channel_addition_limit(&db.pool, &user, &group, 2)
            .await
            .is_ok());
        assert!(is_permission(
            &enforce_channel_addition_limit(&db.pool, &user, &group, 3).await
        ));
    }

    #[tokio::test]
    async fn only_paid_plans_can_share_groups() {
        let db = crate::test_db!();
        let free = fixtures::user(&db.pool, None).await;
        let basic = fixtures::user(&db.pool, None).await;
        let pro = fixtures::user(&db.pool, None).await;
        let none = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &free, "free", None).await;
        fixtures::subscribe(&db.pool, &basic, "basic", None).await;
        fixtures::subscribe(&db.pool, &pro, "pro", None).await;

        assert!(is_permission(
            &enforce_group_sharing_allowed(&db.pool, &free).await
        ));
        assert!(enforce_group_sharing_allowed(&db.pool, &basic)
            .await
            .is_ok());
        assert!(enforce_group_sharing_allowed(&db.pool, &pro).await.is_ok());
        assert!(matches!(
            enforce_group_sharing_allowed(&db.pool, &none).await,
            Err(AppError::NotFound(_))
        ));
    }
}
