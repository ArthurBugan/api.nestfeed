//! Redis cache with a bounded cost per call.
//!
//! The cache is an optimisation: when Redis is down, slow or black-holed a
//! request must fall back to Postgres quickly instead of waiting on Redis.
//! Every call therefore runs under a hard timeout, and after a failure reads
//! and writes are skipped for a short back-off, so a dead Redis costs about
//! nothing per request. Invalidations are never skipped (a missed one can
//! serve stale data until the TTL); they only get a bounded timeout.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::anyhow;
use deadpool_redis::redis::AsyncCommands;
use deadpool_redis::{Config as RedisConfig, Pool as RedisPool, PoolConfig, Runtime, Timeouts};

/// Budget for one cache read or write. It covers the pool checkout (deadpool
/// PINGs the connection on every checkout) plus the command, so two round
/// trips: healthy Redis needs well under 1 ms locally and a few ms across a
/// network; 300 ms still fits Redis behind 50 ms of one-way latency.
pub const CACHE_OP_TIMEOUT: Duration = Duration::from_millis(300);
/// Budget for one invalidation.
pub const CACHE_INVALIDATE_TIMEOUT: Duration = Duration::from_secs(1);
/// After a failed read or write, skip reads and writes for this long.
pub const CACHE_BACKOFF: Duration = Duration::from_secs(5);

/// JSON cache in Redis. Per-user entries live under a generation number:
/// [`RedisCache::invalidate_user`] bumps it with one `INCR`, which retires
/// every cached view of that user's data at once (old entries expire by TTL).
/// That replaces pattern deletes, which needed `KEYS` (a full keyspace scan
/// that blocks Redis) and had to list every key family by hand.
#[derive(Clone, Debug)]
pub struct RedisCache {
    pub pool: RedisPool,
    breaker: Arc<Breaker>,
}

#[derive(Debug)]
struct Breaker {
    epoch: Instant,
    /// Milliseconds since `epoch` until which reads and writes are skipped.
    open_until_ms: AtomicU64,
}

impl Breaker {
    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }
    fn is_open(&self) -> bool {
        self.now_ms() < self.open_until_ms.load(Ordering::Relaxed)
    }
    fn trip(&self) {
        let until = self.now_ms() + CACHE_BACKOFF.as_millis() as u64;
        self.open_until_ms.store(until, Ordering::Relaxed);
    }
    fn reset(&self) {
        // Load first: the common healthy case then never writes the line.
        if self.open_until_ms.load(Ordering::Relaxed) != 0 {
            self.open_until_ms.store(0, Ordering::Relaxed);
        }
    }
}

fn generation_key(user_id: &str) -> String {
    format!("user:{user_id}:gen")
}

impl RedisCache {
    pub fn new(pool: RedisPool) -> Self {
        Self {
            pool,
            breaker: Arc::new(Breaker {
                epoch: Instant::now(),
                open_until_ms: AtomicU64::new(0),
            }),
        }
    }

    /// Builds the pool with bounded wait/create/recycle timeouts, so no
    /// checkout can hang even outside the per-call timeout.
    pub fn from_url(url: &str) -> anyhow::Result<Self> {
        let mut cfg = RedisConfig::from_url(url);
        cfg.pool = Some(PoolConfig {
            timeouts: Timeouts {
                wait: Some(CACHE_OP_TIMEOUT),
                create: Some(CACHE_OP_TIMEOUT),
                recycle: Some(CACHE_OP_TIMEOUT),
            },
            ..PoolConfig::default()
        });
        Ok(Self::new(cfg.create_pool(Some(Runtime::Tokio1))?))
    }

    /// Runs one Redis call under `budget`. With `skippable`, the call is
    /// skipped while backing off. Any failure starts a new back-off.
    async fn guarded<T>(
        &self,
        budget: Duration,
        skippable: bool,
        op: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        if skippable && self.breaker.is_open() {
            return Err(anyhow!(
                "redis cache skipped: backing off after a recent failure"
            ));
        }
        let result = match tokio::time::timeout(budget, op).await {
            Ok(r) => r,
            Err(_) => Err(anyhow!("redis cache call timed out after {:?}", budget)),
        };
        match &result {
            Ok(_) => self.breaker.reset(),
            Err(_) => self.breaker.trip(),
        }
        result
    }

    pub async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> anyhow::Result<Option<T>> {
        let v: Option<String> = self
            .guarded(CACHE_OP_TIMEOUT, true, async {
                let mut conn = self.pool.get().await?;
                Ok(conn.get(key).await?)
            })
            .await?;
        Ok(match v {
            Some(s) => Some(serde_json::from_str(&s)?),
            None => None,
        })
    }

    pub async fn set_json<T: serde::Serialize>(
        &self,
        key: &str,
        value: &T,
        ttl_secs: u64,
    ) -> anyhow::Result<()> {
        let s = serde_json::to_string(value)?;
        self.guarded(CACHE_OP_TIMEOUT, true, async {
            let mut conn = self.pool.get().await?;
            conn.set_ex::<_, _, ()>(key, s, ttl_secs).await?;
            Ok(())
        })
        .await
    }

    /// Key for `suffix` in `user_id`'s current generation. Build it once and
    /// use it for both the read and the write, so a value computed before an
    /// invalidation is never stored under the new generation.
    pub async fn user_key(&self, user_id: &str, suffix: &str) -> String {
        // While backing off, generation 0 is fine: reads and writes are
        // skipped too.
        let generation: u64 = self
            .guarded(CACHE_OP_TIMEOUT, true, async {
                let mut conn = self.pool.get().await?;
                Ok(conn.get::<_, Option<u64>>(generation_key(user_id)).await?)
            })
            .await
            .ok()
            .flatten()
            .unwrap_or(0);
        format!("user:{user_id}:v{generation}:{suffix}")
    }

    /// Retires every cached entry for `user_id`. A failure is logged, not
    /// returned: the write it follows has already succeeded, and entries
    /// expire on their own.
    pub async fn invalidate_user(&self, user_id: &str) {
        let result = self
            .guarded(CACHE_INVALIDATE_TIMEOUT, false, async {
                let mut conn = self.pool.get().await?;
                conn.incr::<_, _, ()>(generation_key(user_id), 1).await?;
                Ok(())
            })
            .await;
        if let Err(e) = result {
            tracing::warn!(user_id, "cache invalidation failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{fixtures::new_id, test_cache};
    use tokio::io::AsyncReadExt;

    /// A Redis that accepts connections and never answers.
    async fn black_hole() -> u16 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    while matches!(sock.read(&mut buf).await, Ok(n) if n > 0) {}
                });
            }
        });
        port
    }

    #[tokio::test]
    async fn black_holed_redis_fails_fast_then_backs_off() {
        let port = black_hole().await;
        let cache = RedisCache::from_url(&format!("redis://127.0.0.1:{port}/0")).unwrap();

        let started = Instant::now();
        let got = cache.get_json::<String>("k").await;
        let first = started.elapsed();
        assert!(got.is_err(), "a black-holed Redis must report an error");
        assert!(
            first < CACHE_OP_TIMEOUT + Duration::from_millis(200),
            "first get took {first:?}"
        );

        // While backing off, reads, writes and key lookups cost nothing.
        let started = Instant::now();
        assert!(cache.get_json::<String>("k").await.is_err());
        assert!(cache.set_json("k", &"v", 60).await.is_err());
        assert_eq!(cache.user_key("u", "s").await, "user:u:v0:s");
        assert!(
            started.elapsed() < Duration::from_millis(20),
            "backed-off calls took {:?}",
            started.elapsed()
        );

        // Invalidations are still attempted, but bounded.
        let started = Instant::now();
        cache.invalidate_user("u").await;
        assert!(started.elapsed() < CACHE_INVALIDATE_TIMEOUT + Duration::from_millis(200));
    }

    #[tokio::test]
    async fn refused_redis_fails_fast() {
        // Port 1 on localhost: connection refused.
        let cache = RedisCache::from_url("redis://127.0.0.1:1/0").unwrap();
        let started = Instant::now();
        assert!(cache.get_json::<String>("k").await.is_err());
        assert!(started.elapsed() < CACHE_OP_TIMEOUT + Duration::from_millis(200));
    }

    #[tokio::test]
    async fn invalidation_retires_every_entry_of_that_user_only() {
        let Some(cache) = test_cache() else {
            eprintln!("TEST_REDIS_URL not set; skipping (run scripts/test.sh)");
            return;
        };
        let (alice, bob) = (new_id(), new_id());

        let groups = cache.user_key(&alice, "groups:1:25:").await;
        let channel = cache.user_key(&alice, "channel:abc").await;
        let bobs = cache.user_key(&bob, "groups:1:25:").await;
        for key in [&groups, &channel, &bobs] {
            cache.set_json(key, &"cached", 60).await.unwrap();
        }
        assert_eq!(
            cache.get_json::<String>(&groups).await.unwrap().as_deref(),
            Some("cached")
        );

        cache.invalidate_user(&alice).await;

        for (suffix, old) in [("groups:1:25:", &groups), ("channel:abc", &channel)] {
            let fresh = cache.user_key(&alice, suffix).await;
            assert_ne!(&fresh, old);
            assert_eq!(cache.get_json::<String>(&fresh).await.unwrap(), None);
        }
        assert_eq!(
            cache.user_key(&bob, "groups:1:25:").await,
            bobs,
            "other users keep their cache"
        );
    }
}
