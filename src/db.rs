use anyhow::Result;
use sqlx::{postgres::PgPoolOptions, PgPool};

/// How long a request may wait for a pooled Postgres connection before it
/// fails with 503. sqlx's default is 30 s, so with Postgres down or the pool
/// saturated every request hung for 30 s. Healthy checkouts take
/// microseconds; 3 s leaves room for a burst to drain while failing well
/// inside client and proxy timeouts. The pool is shared with SeaORM.
pub const DB_ACQUIRE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Connects to `DATABASE_URL` and applies pending migrations. The pool is
/// shared by sqlx and SeaORM.
pub async fn init_db() -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .acquire_timeout(DB_ACQUIRE_TIMEOUT)
        .connect(&std::env::var("DATABASE_URL")?)
        .await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}
