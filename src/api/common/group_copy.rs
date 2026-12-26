//! Copying a group, with its subgroups and channels, to another user.

use sqlx::PgPool;
use uuid::Uuid;

use crate::api::common::limits::enforce_group_copy_limit;
use crate::errors::AppError;

/// Copies `source_root` and every group below it, with their channels, to
/// `new_owner` in one transaction, and returns the new root's id. The copy
/// is a new top-level group named `root_name`. The new owner's plan limits
/// apply to the whole tree.
pub async fn copy_group_tree(
    db: &PgPool,
    source_root: &str,
    new_owner: &str,
    root_name: &str,
) -> Result<String, AppError> {
    // The depth cap stops a parent cycle from recursing forever.
    let tree: Vec<(String, i32)> = sqlx::query_as(
        r#"
        WITH RECURSIVE tree AS (
            SELECT id, 0 AS depth FROM groups WHERE id = $1
            UNION ALL
            SELECT g.id, t.depth + 1 FROM groups g JOIN tree t ON g.parent_id = t.id
            WHERE t.depth < 32 AND g.id <> $1
        )
        SELECT DISTINCT ON (id) id, depth FROM tree ORDER BY id, depth
        "#,
    )
    .bind(source_root)
    .fetch_all(db)
    .await?;
    if tree.is_empty() {
        return Err(AppError::NotFound("Group not found".to_string()));
    }
    let old_ids: Vec<String> = tree.into_iter().map(|(id, _)| id).collect();

    let largest_group: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(n), 0) FROM (SELECT COUNT(*) AS n FROM channels WHERE group_id = ANY($1) GROUP BY group_id) t",
    )
    .bind(&old_ids)
    .fetch_one(db)
    .await?;
    enforce_group_copy_limit(db, new_owner, old_ids.len() as i64, largest_group).await?;

    let new_ids: Vec<String> = old_ids.iter().map(|_| Uuid::new_v4().to_string()).collect();
    let new_root = new_ids[old_ids.iter().position(|id| id == source_root).unwrap_or(0)].clone();

    let mut tx = db.begin().await?;
    sqlx::query(
        r#"
        INSERT INTO groups (id, name, icon, user_id, description, category, parent_id,
                            nesting_level, display_order, enable_groupshelf, created_at, updated_at)
        SELECT m.new_id,
               CASE WHEN g.id = $3 THEN $4 ELSE g.name END,
               g.icon, $5, g.description, g.category,
               CASE WHEN g.id = $3 THEN NULL ELSE p.new_id END,
               GREATEST(COALESCE(g.nesting_level, 0) - COALESCE(root.nesting_level, 0), 0),
               g.display_order, false, now(), now()
        FROM UNNEST($1::text[], $2::text[]) AS m(old_id, new_id)
        JOIN groups g ON g.id = m.old_id
        JOIN groups root ON root.id = $3
        LEFT JOIN UNNEST($1::text[], $2::text[]) AS p(old_id, new_id) ON p.old_id = g.parent_id
        "#,
    )
    .bind(&old_ids)
    .bind(&new_ids)
    .bind(source_root)
    .bind(root_name)
    .bind(new_owner)
    .execute(&mut *tx)
    .await?;

    // A copied channel's id is the new group's id plus the source channel's,
    // unique without another round trip.
    sqlx::query(
        r#"
        INSERT INTO channels (id, group_id, user_id, name, thumbnail, channel_id, content_type,
                              url, new_content, created_at, updated_at)
        SELECT m.new_id || '/' || c.id, m.new_id, $3, c.name, c.thumbnail, c.channel_id,
               c.content_type, c.url, false, now(), now()
        FROM channels c
        JOIN UNNEST($1::text[], $2::text[]) AS m(old_id, new_id) ON m.old_id = c.group_id
        "#,
    )
    .bind(&old_ids)
    .bind(&new_ids)
    .bind(new_owner)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(new_root)
}
