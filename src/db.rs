use anyhow::Result;
use sqlx::PgPool;

/// Connects to `DATABASE_URL` and applies pending migrations.
pub async fn init_db() -> Result<PgPool> {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}
