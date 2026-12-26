use anyhow::Result;
use sqlx::{postgres::PgPoolOptions, PgPool};

/// Connects to `DATABASE_URL` and applies pending migrations. The pool is
/// shared by sqlx and SeaORM.
pub async fn init_db() -> Result<PgPool> {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&std::env::var("DATABASE_URL")?)
        .await?;
    sqlx::migrate!().run(&pool).await?;
    Ok(pool)
}
