use deadpool_redis::redis::AsyncCommands;
use deadpool_redis::Pool as RedisPool;

/// JSON cache in Redis. Per-user entries live under a generation number:
/// [`RedisCache::invalidate_user`] bumps it with one `INCR`, which retires
/// every cached view of that user's data at once (old entries expire by TTL).
/// That replaces pattern deletes, which needed `KEYS` (a full keyspace scan
/// that blocks Redis) and had to list every key family by hand.
#[derive(Clone, Debug)]
pub struct RedisCache {
    pub pool: RedisPool,
}

fn generation_key(user_id: &str) -> String {
    format!("user:{user_id}:gen")
}

impl RedisCache {
    pub async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> anyhow::Result<Option<T>> {
        let mut conn = self.pool.get().await?;
        let v: Option<String> = conn.get(key).await?;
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
        let mut conn = self.pool.get().await?;
        let s = serde_json::to_string(value)?;
        conn.set_ex::<_, _, ()>(key, s, ttl_secs).await?;
        Ok(())
    }

    /// Key for `suffix` in `user_id`'s current generation. Build it once and
    /// use it for both the read and the write, so a value computed before an
    /// invalidation is never stored under the new generation.
    pub async fn user_key(&self, user_id: &str, suffix: &str) -> String {
        let generation: u64 = match self.pool.get().await {
            Ok(mut conn) => conn
                .get::<_, Option<u64>>(generation_key(user_id))
                .await
                .ok()
                .flatten()
                .unwrap_or(0),
            Err(_) => 0,
        };
        format!("user:{user_id}:v{generation}:{suffix}")
    }

    /// Retires every cached entry for `user_id`. A failure is logged, not
    /// returned: the write it follows has already succeeded, and entries
    /// expire on their own.
    pub async fn invalidate_user(&self, user_id: &str) {
        let result: anyhow::Result<()> = async {
            let mut conn = self.pool.get().await?;
            conn.incr::<_, _, ()>(generation_key(user_id), 1).await?;
            Ok(())
        }
        .await;
        if let Err(e) = result {
            tracing::warn!(user_id, "cache invalidation failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::{fixtures::new_id, test_cache};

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
