//! Who may do what in a group: the one place that answers it.

use sqlx::PgPool;

use crate::errors::AppError;

/// A user's standing in a group, weakest first, so roles compare with `>=`.
/// Membership roles other than admin and editor (such as "viewer") are
/// `Member`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum GroupRole {
    Member,
    Editor,
    Admin,
    Owner,
}

/// The user's role in the group, in one query. `None` when the group doesn't
/// exist or the user has no part in it.
pub async fn group_role(
    db: &PgPool,
    group_id: &str,
    user_id: &str,
) -> Result<Option<GroupRole>, AppError> {
    let rank: Option<i32> = sqlx::query_scalar(
        r#"
        SELECT CASE
            WHEN g.user_id = $2 THEN 3
            ELSE COALESCE(MAX(CASE
                WHEN gm.role IS NULL THEN NULL -- no membership row
                WHEN gm.role = 'admin' THEN 2
                WHEN gm.role = 'editor' THEN 1
                ELSE 0
            END), -1)
        END
        FROM groups g
        LEFT JOIN group_members gm ON gm.group_id = g.id AND gm.user_id = $2
        WHERE g.id = $1
        GROUP BY g.user_id
        "#,
    )
    .bind(group_id)
    .bind(user_id)
    .fetch_optional(db)
    .await?;

    Ok(match rank {
        Some(3) => Some(GroupRole::Owner),
        Some(2) => Some(GroupRole::Admin),
        Some(1) => Some(GroupRole::Editor),
        Some(0) => Some(GroupRole::Member),
        _ => None,
    })
}

/// The user's role, or a permission error when it is below `min`. A group
/// that doesn't exist gets the same error, so its existence isn't revealed.
pub async fn require_group_role(
    db: &PgPool,
    group_id: &str,
    user_id: &str,
    min: GroupRole,
) -> Result<GroupRole, AppError> {
    match group_role(db, group_id, user_id).await? {
        Some(role) if role >= min => Ok(role),
        _ => Err(AppError::Permission(anyhow::anyhow!(
            "You do not have permission to do this in this group"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fixtures;

    #[tokio::test]
    async fn resolves_each_role_and_denies_strangers() {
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

        for (user, role) in [
            (&owner, Some(GroupRole::Owner)),
            (&admin, Some(GroupRole::Admin)),
            (&editor, Some(GroupRole::Editor)),
            (&viewer, Some(GroupRole::Member)),
            (&stranger, None),
        ] {
            assert_eq!(group_role(p, &group, user).await.unwrap(), role);
        }
        assert_eq!(group_role(p, "no-such-group", &owner).await.unwrap(), None);
    }

    #[tokio::test]
    async fn owners_of_other_groups_get_nothing_here() {
        let db = crate::test_db!();
        let p = &db.pool;
        let alice = fixtures::user(p, None).await;
        let bob = fixtures::user(p, None).await;
        let alices = fixtures::group(p, &alice).await;
        fixtures::group(p, &bob).await;
        fixtures::member(p, &alices, &bob, "viewer").await;

        assert_eq!(
            group_role(p, &alices, &bob).await.unwrap(),
            Some(GroupRole::Member)
        );
        assert!(matches!(
            require_group_role(p, &alices, &bob, GroupRole::Editor).await,
            Err(AppError::Permission(_))
        ));
        assert!(require_group_role(p, &alices, &alice, GroupRole::Admin)
            .await
            .is_ok());
    }
}
