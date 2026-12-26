//! Test-only helpers: one fresh, fully migrated Postgres database per test.
//!
//! Safety rules, so a test can never touch production data:
//! - the admin URL comes from `TEST_DATABASE_URL` only; `DATABASE_URL` and
//!   `.env` are never read here;
//! - the URL must point at a local host (127.0.0.1, ::1, localhost or a unix
//!   socket), anything else panics before connecting;
//! - every test gets its own `groupify_test_<uuid>` database; the whole
//!   throwaway cluster (all those databases) is deleted by `scripts/test.sh`.
//!
//! Run the suite with `scripts/test.sh`, which starts a throwaway cluster and
//! sets `TEST_DATABASE_URL`. Tests that need a database skip (with a notice)
//! when the variable is absent, so plain `cargo test` still runs the rest.

use sea_orm::DatabaseConnection;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection, PgConnection, PgPool};
use url::Url;

pub struct TestDb {
    pub pool: PgPool,
    pub sea: DatabaseConnection,
}

/// Panics unless `raw` is a postgres URL for a local server.
pub fn assert_local_database_url(raw: &str) -> Url {
    let url = Url::parse(raw).unwrap_or_else(|e| panic!("TEST_DATABASE_URL is not a URL: {e}"));
    assert!(
        matches!(url.scheme(), "postgres" | "postgresql"),
        "TEST_DATABASE_URL must be a postgres URL"
    );
    let host = url.host_str().unwrap_or("");
    let local = matches!(host, "" | "127.0.0.1" | "localhost" | "[::1]" | "::1");
    assert!(
        local,
        "refusing to run tests against non-local database host `{host}`: \
         TEST_DATABASE_URL must point at a throwaway local Postgres"
    );
    url
}

impl TestDb {
    /// A fresh migrated database, or `None` when `TEST_DATABASE_URL` is unset.
    pub async fn new() -> Option<Self> {
        let Some(admin_url) = std::env::var("TEST_DATABASE_URL")
            .ok()
            .filter(|v| !v.is_empty())
        else {
            eprintln!("TEST_DATABASE_URL not set; skipping database test (run scripts/test.sh)");
            return None;
        };
        let admin = assert_local_database_url(&admin_url);

        let name = format!("groupify_test_{}", uuid::Uuid::new_v4().simple());
        let mut conn = PgConnection::connect(admin.as_str())
            .await
            .expect("connect to test Postgres");
        // `name` is built from a UUID above, never from input.
        sqlx::query(sqlx::AssertSqlSafe(format!(r#"CREATE DATABASE "{name}""#)))
            .execute(&mut conn)
            .await
            .expect("create test database");
        conn.close().await.ok();

        let mut db_url = admin.clone();
        db_url.set_path(&name);

        let pool = PgPoolOptions::new()
            .max_connections(5)
            .connect(db_url.as_str())
            .await
            .expect("connect to test database");
        sqlx::migrate!().run(&pool).await.expect("run migrations");

        let sea = sea_orm::SqlxPostgresConnector::from_sqlx_postgres_pool(pool.clone());

        Some(Self { pool, sea })
    }
}

/// The throwaway Redis from scripts/test.sh, or an address where nothing
/// listens. Never a remote host.
pub fn test_redis_url() -> String {
    match std::env::var("TEST_REDIS_URL")
        .ok()
        .filter(|u| !u.is_empty())
    {
        Some(url) => {
            let parsed = Url::parse(&url).expect("TEST_REDIS_URL must be a URL");
            assert!(
                matches!(parsed.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")),
                "TEST_REDIS_URL must point at a local Redis, got {url}"
            );
            url
        }
        None => "redis://127.0.0.1:1/0".to_string(),
    }
}

/// A cache on the throwaway Redis, or None (test skips) when there is none.
pub fn test_cache() -> Option<crate::api::common::cache::RedisCache> {
    std::env::var("TEST_REDIS_URL")
        .ok()
        .filter(|u| !u.is_empty())?;
    let pool = deadpool_redis::Config::from_url(test_redis_url())
        .create_pool(Some(deadpool_redis::Runtime::Tokio1))
        .ok()?;
    Some(crate::api::common::cache::RedisCache { pool })
}

/// Row builders for tests. Ids are random so tests never collide.
pub mod fixtures {
    use sqlx::PgPool;

    pub fn new_id() -> String {
        uuid::Uuid::new_v4().to_string()
    }

    /// Inserts a user and returns its id.
    pub async fn user(pool: &PgPool, password_hash: Option<&str>) -> String {
        let id = new_id();
        sqlx::query("INSERT INTO users (id, email, encrypted_password) VALUES ($1, $2, $3)")
            .bind(&id)
            .bind(format!("{id}@test.local"))
            .bind(password_hash)
            .execute(pool)
            .await
            .expect("insert user");
        id
    }

    pub async fn email_of(pool: &PgPool, user_id: &str) -> String {
        sqlx::query_scalar("SELECT email FROM users WHERE id = $1")
            .bind(user_id)
            .fetch_one(pool)
            .await
            .expect("select email")
    }

    /// Inserts a group owned by `owner` and returns its id.
    pub async fn group(pool: &PgPool, owner: &str) -> String {
        let id = new_id();
        sqlx::query("INSERT INTO groups (id, name, icon, user_id) VALUES ($1, 'g', 'icon', $2)")
            .bind(&id)
            .bind(owner)
            .execute(pool)
            .await
            .expect("insert group");
        id
    }

    pub async fn member(pool: &PgPool, group_id: &str, user_id: &str, role: &str) {
        sqlx::query(
            "INSERT INTO group_members (id, group_id, user_id, role) VALUES ($1, $2, $3, $4)",
        )
        .bind(new_id())
        .bind(group_id)
        .bind(user_id)
        .bind(role)
        .execute(pool)
        .await
        .expect("insert group member");
    }

    pub async fn channel(pool: &PgPool, owner: &str, group_id: &str) {
        sqlx::query("INSERT INTO channels (id, group_id, name, thumbnail, user_id, channel_id) VALUES ($1, $2, 'c', 't', $3, 'UC' || $1)")
            .bind(new_id())
            .bind(group_id)
            .bind(owner)
            .execute(pool)
            .await
            .expect("insert channel");
    }

    /// Subscribes `user_id` to the seeded plan `plan` (free, basic or pro).
    /// `ended_hours_ago` makes the subscription already expired.
    pub async fn subscribe(pool: &PgPool, user_id: &str, plan: &str, ended_hours_ago: Option<i32>) {
        sqlx::query(
            r#"INSERT INTO subscription_plans_users (user_id, subscription_plan_id, started_at, ended_at)
               SELECT $1, id, CURRENT_TIMESTAMP - INTERVAL '30 days',
                      CASE WHEN $3::int IS NULL THEN NULL
                           ELSE CURRENT_TIMESTAMP - make_interval(hours => $3::int) END
               FROM subscription_plans WHERE name = $2"#,
        )
        .bind(user_id)
        .bind(plan)
        .bind(ended_hours_ago)
        .execute(pool)
        .await
        .expect("insert subscription");
    }
}

impl TestDb {
    /// App state backed by this database. Redis, e-mail and OAuth point at
    /// dummy local values: the pool only connects when used.
    pub fn inner_state(&self) -> crate::InnerState {
        use crate::api::v1::oauth::{
            build_discord_oauth_client, build_google_oauth_client, OAuthClients,
        };
        let redis_pool = deadpool_redis::Config::from_url(test_redis_url())
            .create_pool(Some(deadpool_redis::Runtime::Tokio1))
            .expect("redis pool");
        let google = build_google_oauth_client("test".into(), "test".into());
        crate::InnerState {
            db: self.pool.clone(),
            sea_db: self.sea.clone(),
            email_client: crate::email::EmailClient::new(
                "http://127.0.0.1:1".into(),
                "test".into(),
            ),
            oauth_clients: OAuthClients {
                apple: google.clone(),
                google,
                discord: build_discord_oauth_client("test".into(), "test".into()),
            },
            redis_cache: crate::api::common::cache::RedisCache { pool: redis_pool },
            http_client: reqwest::Client::new(),
        }
    }
}

/// A valid JWT for `user_id`/`email`, signed with the test `PAS_TKN`.
pub fn auth_token(email: &str, user_id: &str) -> String {
    static KEY: std::sync::Once = std::sync::Once::new();
    KEY.call_once(|| {
        if std::env::var("PAS_TKN").is_err() {
            std::env::set_var("PAS_TKN", "test-signing-key");
        }
    });
    crate::api::v1::login::generate_token(email, user_id).expect("token")
}

/// An authenticated caller, as the `AuthUser` extractor would produce it.
pub fn auth_user(email: &str, user_id: &str) -> crate::api::common::middleware::AuthUser {
    crate::api::common::middleware::AuthUser {
        user_id: user_id.into(),
        email: email.into(),
    }
}

/// Skip the current test when no throwaway database is configured.
#[macro_export]
macro_rules! test_db {
    () => {
        match $crate::test_support::TestDb::new().await {
            Some(db) => db,
            None => return,
        }
    };
}

#[cfg(test)]
mod tests {
    use super::assert_local_database_url;

    #[test]
    fn accepts_local_urls() {
        assert_local_database_url("postgres://postgres@127.0.0.1:55432/postgres");
        assert_local_database_url("postgresql://u:p@localhost/db");
        assert_local_database_url("postgres://u@[::1]:5432/db");
    }

    #[test]
    #[should_panic(expected = "refusing to run tests against non-local")]
    fn rejects_remote_host() {
        assert_local_database_url("postgresql://postgres:x@135.125.206.125:5431/db");
    }

    #[test]
    #[should_panic(expected = "postgres URL")]
    fn rejects_other_schemes() {
        assert_local_database_url("mysql://root@127.0.0.1/db");
    }
}
