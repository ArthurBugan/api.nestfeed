use axum::{
    extract::{Query, State},
    http::StatusCode,
    Json,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::future::Future;
use std::time::Duration;
use tracing::{debug, error, warn};

use crate::api::common::cache::RedisCache;

/// How long a cached blog response is served without asking Directus.
/// A post published in Directus shows up at most this late.
const FRESH_TTL_SECS: u64 = 60;
/// How long the last good response is kept for when Directus fails.
const STALE_TTL_SECS: u64 = 24 * 60 * 60;
/// After a failed refresh, the stale copy is served as fresh for this long,
/// so an outage costs one slow upstream attempt per key per interval, not
/// one per request.
const OUTAGE_RETRY_SECS: u64 = 30;
/// Upstream timeout when a stale copy can be served instead. Without one,
/// the shared client's 15 s timeout applies, as before.
const TIMEOUT_WITH_STALE: Duration = Duration::from_secs(3);

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct BlogQueryParams {
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub page: Option<i32>,
    #[serde(default)]
    pub featured: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub search: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct BlogPost {
    pub id: i32,
    pub status: String,
    pub sort: Option<i32>,
    pub date_created: String,
    pub date_updated: String,
    pub image: String,
    pub slug: String,
    pub title: String,
    pub description: String,
    #[serde(rename = "readTime")]
    pub read_time: String,
    pub category: String,
    pub featured: bool,
    pub content: String,
    pub author: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct BlogResponse {
    pub data: Vec<BlogPost>,
    pub total: usize,
}

/// Why fetching from Directus failed.
enum FetchError {
    /// Directus is down, slow or broken (transport error, 5xx, bad JSON):
    /// a stale copy may be served; without one, respond with this status.
    Upstream(StatusCode),
    /// A definite answer (e.g. not found): respond with it, never stale.
    Final(StatusCode),
}

/// Serves `key` from Redis, else calls `fetch` and caches its result.
/// When `fetch` fails upstream, the last good copy (kept `STALE_TTL_SECS`
/// under `{key}:stale`) is served instead. `keep_stale` false skips that
/// copy, for keys anyone can mint in bulk (free-text search).
/// With Redis down this is one plain Directus call, as before caching
/// existed. Bump the `blog:v1` key prefix when the cached types change.
async fn cached<T, F, Fut>(
    cache: &RedisCache,
    key: &str,
    keep_stale: bool,
    fetch: F,
) -> Result<T, StatusCode>
where
    T: Serialize + DeserializeOwned,
    F: FnOnce(Option<Duration>) -> Fut,
    Fut: Future<Output = Result<T, FetchError>>,
{
    let redis_up = match cache.get_json::<T>(key).await {
        Ok(Some(hit)) => return Ok(hit),
        Ok(None) => true,
        Err(e) => {
            // Redis unreachable (or an unreadable entry, which expires with
            // its TTL): skip the other cache calls, each would fail the same.
            debug!("blog cache read failed: {e}");
            false
        }
    };
    if !redis_up {
        return fetch(None).await.map_err(|e| match e {
            FetchError::Upstream(status) | FetchError::Final(status) => status,
        });
    }
    let stale_key = format!("{key}:stale");
    let stale: Option<T> = if keep_stale {
        cache.get_json(&stale_key).await.ok().flatten()
    } else {
        None
    };
    let timeout = stale.is_some().then_some(TIMEOUT_WITH_STALE);
    match fetch(timeout).await {
        Ok(fresh) => {
            if let Err(e) = cache.set_json(key, &fresh, FRESH_TTL_SECS).await {
                warn!("blog cache write failed: {e}");
            } else if keep_stale {
                if let Err(e) = cache.set_json(&stale_key, &fresh, STALE_TTL_SECS).await {
                    warn!("blog stale cache write failed: {e}");
                }
            }
            Ok(fresh)
        }
        Err(FetchError::Final(status)) => Err(status),
        Err(FetchError::Upstream(status)) => match stale {
            Some(stale) => {
                warn!(key, "Directus unavailable; serving stale blog content");
                if let Err(e) = cache.set_json(key, &stale, OUTAGE_RETRY_SECS).await {
                    warn!("blog cache write failed: {e}");
                }
                Ok(stale)
            }
            None => Err(status),
        },
    }
}

fn with_timeout(
    req: reqwest::RequestBuilder,
    timeout: Option<Duration>,
) -> reqwest::RequestBuilder {
    match timeout {
        Some(t) => req.timeout(t),
        None => req,
    }
}

fn prefix_image(post: &mut BlogPost, directus_url: &str) {
    if !post.image.is_empty() && !post.image.starts_with("http") {
        post.image = format!("{}/assets/{}", directus_url, post.image);
    }
}

/// Cache key for a list request: every parameter that changes the answer.
pub(crate) fn list_cache_key(params: &BlogQueryParams) -> String {
    let parts = (
        &params.page,
        &params.limit,
        &params.category,
        &params.featured,
        &params.search,
    );
    format!(
        "blog:v1:list:{}",
        serde_json::to_string(&parts).unwrap_or_default()
    )
}

pub(crate) fn post_cache_key(slug: &str) -> String {
    format!("blog:v1:post:{slug}")
}

/// Fetch blog posts from Directus CMS
#[tracing::instrument(name = "Get v3 get_blog_posts", skip(state))]
pub async fn get_blog_posts(
    Query(params): Query<BlogQueryParams>,
    State(state): State<crate::InnerState>,
) -> Result<Json<BlogResponse>, StatusCode> {
    let directus_url =
        std::env::var("DIRECTUS_URL").map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    load_blog_posts(
        &state.http_client,
        &state.redis_cache,
        &directus_url,
        &params,
    )
    .await
    .map(Json)
}

/// Blog list, from the shared cache or Directus (list and count requested
/// together).
pub(crate) async fn load_blog_posts(
    client: &reqwest::Client,
    cache: &RedisCache,
    directus_url: &str,
    params: &BlogQueryParams,
) -> Result<BlogResponse, StatusCode> {
    let key = list_cache_key(params);
    cached(cache, &key, params.search.is_none(), |timeout| {
        fetch_blog_posts(client, directus_url, params, timeout)
    })
    .await
}

async fn fetch_blog_posts(
    client: &reqwest::Client,
    directus_url: &str,
    params: &BlogQueryParams,
    timeout: Option<Duration>,
) -> Result<BlogResponse, FetchError> {
    use FetchError::Upstream;
    const ERR: StatusCode = StatusCode::INTERNAL_SERVER_ERROR;

    // This endpoint is public: only published posts, whatever the caller asks.
    // Filters are built as JSON values so user input can't alter their shape.
    let mut filters = vec![serde_json::json!({"status": {"_eq": "published"}})];
    if let Some(category) = &params.category {
        filters.push(serde_json::json!({"category": {"_eq": category}}));
    }
    if let Some(featured) = params.featured {
        filters.push(serde_json::json!({"featured": {"_eq": featured}}));
    }
    if let Some(search) = &params.search {
        filters.push(serde_json::json!({"_or": [
            {"title": {"_icontains": search}},
            {"description": {"_icontains": search}},
        ]}));
    }
    let filter = serde_json::json!({"_and": filters}).to_string();

    let mut query_params = vec![("filter", filter.clone())];
    if let Some(limit) = params.limit {
        query_params.push(("limit", limit.to_string()));
    }
    if let Some(page) = params.page {
        query_params.push(("page", page.to_string()));
    }
    query_params.push(("sort", "-date_created".to_string()));

    let list_request = with_timeout(
        client
            .get(format!("{}/items/posts", directus_url))
            .query(&query_params),
        timeout,
    );
    // The count takes the same filter, so `total` matches what is listed.
    let count_request = with_timeout(
        client
            .get(format!("{}/items/posts?aggregate[count]=*", directus_url))
            .query(&[("filter", &filter)]),
        timeout,
    );

    let list = async {
        let response = list_request.send().await.map_err(|e| {
            error!("Failed to fetch blog posts from Directus: {}", e);
            Upstream(ERR)
        })?;
        if !response.status().is_success() {
            error!(
                "Directus API returned error status: {} for blog posts request. Query params: {:?}",
                response.status(),
                query_params
            );
            return Err(Upstream(ERR));
        }
        response.json::<Value>().await.map_err(|e| {
            error!("Failed to parse Directus JSON response: {}", e);
            Upstream(ERR)
        })
    };
    let count = async {
        let response = count_request.send().await.map_err(|e| {
            error!("Failed to fetch filtered post count from Directus: {}", e);
            Upstream(ERR)
        })?;
        if !response.status().is_success() {
            warn!("Failed to get post count from Directus, using listed count as fallback");
            return Ok(None);
        }
        let count_data: Value = response.json().await.map_err(|e| {
            error!("Failed to parse total count JSON response: {}", e);
            Upstream(ERR)
        })?;
        // Handle both string and number formats from Directus
        Ok(Some(match count_data["data"][0]["count"].as_str() {
            Some(count_str) => count_str.parse().unwrap_or(0),
            None => count_data["data"][0]["count"].as_u64().unwrap_or(0) as usize,
        }))
    };
    let (directus_response, total_count) = tokio::try_join!(list, count)?;

    let posts_data = directus_response["data"].as_array().ok_or_else(|| {
        error!(
            "Directus response missing or invalid 'data' field: {:?}",
            directus_response
        );
        Upstream(ERR)
    })?;

    let posts: Vec<BlogPost> = posts_data
        .iter()
        .filter_map(|post| {
            let mut blog_post: BlogPost = match serde_json::from_value(post.clone()) {
                Ok(post) => post,
                Err(e) => {
                    warn!(
                        "Failed to parse blog post from Directus response: {}. Post data: {:?}",
                        e, post
                    );
                    return None;
                }
            };
            prefix_image(&mut blog_post, directus_url);
            Some(blog_post)
        })
        .collect();

    let total = total_count.unwrap_or(posts.len());
    Ok(BlogResponse { data: posts, total })
}

/// Fetch a single blog post by slug from Directus CMS
pub async fn get_blog_post_by_slug(
    axum::extract::Path(slug): axum::extract::Path<String>,
    State(state): State<crate::InnerState>,
) -> Result<Json<BlogPost>, StatusCode> {
    let directus_url =
        std::env::var("DIRECTUS_URL").map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    load_blog_post(&state.http_client, &state.redis_cache, &directus_url, &slug)
        .await
        .map(Json)
}

pub(crate) async fn load_blog_post(
    client: &reqwest::Client,
    cache: &RedisCache,
    directus_url: &str,
    slug: &str,
) -> Result<BlogPost, StatusCode> {
    cached(cache, &post_cache_key(slug), true, |timeout| {
        fetch_blog_post(client, directus_url, slug, timeout)
    })
    .await
}

async fn fetch_blog_post(
    client: &reqwest::Client,
    directus_url: &str,
    slug: &str,
    timeout: Option<Duration>,
) -> Result<BlogPost, FetchError> {
    let response = with_timeout(
        client.get(format!("{}/items/posts", directus_url)).query(&[
            ("filter[slug][_eq]", slug),
            ("filter[status][_eq]", "published"),
        ]),
        timeout,
    )
    .send()
    .await
    .map_err(|e| {
        error!(
            "Failed to fetch blog post by slug '{}' from Directus: {}",
            slug, e
        );
        FetchError::Upstream(StatusCode::INTERNAL_SERVER_ERROR)
    })?;

    let status = response.status();
    if !status.is_success() {
        warn!(
            "Blog post with slug '{}' not found in Directus. Status: {}",
            slug, status
        );
        // A Directus outage may be bridged with a stale copy; a 4xx may not.
        return Err(if status.is_server_error() {
            FetchError::Upstream(StatusCode::NOT_FOUND)
        } else {
            FetchError::Final(StatusCode::NOT_FOUND)
        });
    }

    let directus_response: Value = response.json().await.map_err(|e| {
        error!(
            "Failed to parse Directus JSON response for slug '{}': {}",
            slug, e
        );
        FetchError::Upstream(StatusCode::INTERNAL_SERVER_ERROR)
    })?;

    let posts_data = directus_response["data"].as_array().ok_or_else(|| {
        error!(
            "Directus response missing or invalid 'data' field: {:?}",
            directus_response
        );
        FetchError::Upstream(StatusCode::INTERNAL_SERVER_ERROR)
    })?;

    let post_data = posts_data.first().ok_or_else(|| {
        error!(
            "Directus response for slug '{}' has no posts: {:?}",
            slug, directus_response
        );
        FetchError::Final(StatusCode::INTERNAL_SERVER_ERROR)
    })?;

    let mut blog_post: BlogPost = serde_json::from_value(post_data.clone()).map_err(|e| {
        error!(
            "Failed to parse blog post data for slug '{}': {}. Post data: {:?}",
            slug, e, post_data
        );
        FetchError::Final(StatusCode::INTERNAL_SERVER_ERROR)
    })?;
    prefix_image(&mut blog_post, directus_url);
    Ok(blog_post)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::test_cache;
    use axum::{extract::RawQuery, routing::get, Router};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    /// A local stand-in for Directus that counts calls, records query
    /// strings, and can be switched to failing with 500.
    #[derive(Clone, Default)]
    struct MockDirectus {
        calls: Arc<AtomicUsize>,
        queries: Arc<Mutex<Vec<String>>>,
        failing: Arc<AtomicBool>,
    }

    impl MockDirectus {
        async fn start(&self) -> String {
            let mock = self.clone();
            let app = Router::new().route(
                "/items/posts",
                get(move |RawQuery(q): RawQuery| {
                    let mock = mock.clone();
                    async move {
                        let q = q.unwrap_or_default();
                        mock.calls.fetch_add(1, Ordering::SeqCst);
                        mock.queries.lock().unwrap().push(q.clone());
                        if mock.failing.load(Ordering::SeqCst) {
                            return (StatusCode::INTERNAL_SERVER_ERROR, "{}".to_string());
                        }
                        let body = if q.contains("aggregate") {
                            serde_json::json!({"data": [{"count": "7"}]})
                        } else {
                            serde_json::json!({"data": [post_json("first-post")]})
                        };
                        (StatusCode::OK, body.to_string())
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            format!("http://{addr}")
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    fn post_json(slug: &str) -> Value {
        serde_json::json!({
            "id": 1, "status": "published", "sort": null,
            "date_created": "2026-01-01", "date_updated": "2026-01-01",
            "image": "abc", "slug": slug, "title": "T", "description": "D",
            "readTime": "3 min", "category": "news", "featured": false,
            "content": "C", "author": null
        })
    }

    /// Params with a unique category, so runs never share cache keys.
    fn unique_params() -> BlogQueryParams {
        BlogQueryParams {
            category: Some(format!("cat-{}", uuid::Uuid::new_v4())),
            page: Some(1),
            featured: None,
            limit: Some(10),
            search: None,
        }
    }

    #[tokio::test]
    async fn second_request_is_served_from_cache() {
        let Some(cache) = test_cache() else {
            eprintln!("TEST_REDIS_URL not set; skipping (run scripts/test.sh)");
            return;
        };
        let mock = MockDirectus::default();
        let url = mock.start().await;
        let client = reqwest::Client::new();
        let params = unique_params();

        let first = load_blog_posts(&client, &cache, &url, &params)
            .await
            .unwrap();
        assert_eq!(mock.calls(), 2, "list and count on a miss");
        assert_eq!(first.total, 7);
        assert_eq!(first.data[0].image, format!("{url}/assets/abc"));

        let second = load_blog_posts(&client, &cache, &url, &params)
            .await
            .unwrap();
        assert_eq!(second, first);
        assert_eq!(mock.calls(), 2, "a hit makes no upstream call");

        let other_page = BlogQueryParams {
            page: Some(2),
            ..params.clone()
        };
        load_blog_posts(&client, &cache, &url, &other_page)
            .await
            .unwrap();
        assert_eq!(mock.calls(), 4, "another page is another key");
    }

    #[tokio::test]
    async fn count_uses_the_same_filters_as_the_list() {
        let Some(cache) = test_cache() else {
            eprintln!("TEST_REDIS_URL not set; skipping (run scripts/test.sh)");
            return;
        };
        let mock = MockDirectus::default();
        let url = mock.start().await;
        let params = BlogQueryParams {
            search: Some(format!("needle-{}", uuid::Uuid::new_v4().simple())),
            ..unique_params()
        };
        load_blog_posts(&reqwest::Client::new(), &cache, &url, &params)
            .await
            .unwrap();

        let queries = mock.queries.lock().unwrap().clone();
        let count = queries
            .iter()
            .find(|q| q.contains("aggregate"))
            .expect("a count request");
        let filter = ::url::form_urlencoded::parse(count.as_bytes())
            .find(|(k, _)| k == "filter")
            .map(|(_, v)| v.into_owned())
            .expect("count carries a filter");
        assert!(
            filter.contains(r#""status":{"_eq":"published"}"#),
            "{filter}"
        );
        assert!(
            filter.contains(params.category.as_deref().unwrap()),
            "{filter}"
        );
        assert!(
            filter.contains(params.search.as_deref().unwrap()),
            "{filter}"
        );
    }

    #[tokio::test]
    async fn stale_copy_is_served_when_directus_fails() {
        let Some(cache) = test_cache() else {
            eprintln!("TEST_REDIS_URL not set; skipping (run scripts/test.sh)");
            return;
        };
        let mock = MockDirectus::default();
        let url = mock.start().await;
        let client = reqwest::Client::new();
        let params = unique_params();

        let good = load_blog_posts(&client, &cache, &url, &params)
            .await
            .unwrap();
        // The fresh entry expires; Directus goes down.
        let mut conn = cache.pool.get().await.unwrap();
        deadpool_redis::redis::cmd("DEL")
            .arg(list_cache_key(&params))
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
        mock.failing.store(true, Ordering::SeqCst);

        let served = load_blog_posts(&client, &cache, &url, &params)
            .await
            .unwrap();
        assert_eq!(served, good);
        assert_eq!(mock.calls(), 4, "Directus was tried before going stale");

        let again = load_blog_posts(&client, &cache, &url, &params)
            .await
            .unwrap();
        assert_eq!(again, good);
        assert_eq!(
            mock.calls(),
            4,
            "the stale copy is reused during the outage"
        );

        // Nothing cached yet: the failure shows, as before.
        let cold = unique_params();
        assert_eq!(
            load_blog_posts(&client, &cache, &url, &cold).await,
            Err(StatusCode::INTERNAL_SERVER_ERROR)
        );
    }

    #[tokio::test]
    async fn post_by_slug_is_cached_with_stale_fallback() {
        let Some(cache) = test_cache() else {
            eprintln!("TEST_REDIS_URL not set; skipping (run scripts/test.sh)");
            return;
        };
        let mock = MockDirectus::default();
        let url = mock.start().await;
        let client = reqwest::Client::new();
        let slug = format!("first-post-{}", uuid::Uuid::new_v4().simple());

        let post = load_blog_post(&client, &cache, &url, &slug).await.unwrap();
        load_blog_post(&client, &cache, &url, &slug).await.unwrap();
        assert_eq!(mock.calls(), 1);
        let query = mock.queries.lock().unwrap()[0].clone();
        assert!(query.contains("published"), "{query}");

        let mut conn = cache.pool.get().await.unwrap();
        deadpool_redis::redis::cmd("DEL")
            .arg(post_cache_key(&slug))
            .query_async::<()>(&mut conn)
            .await
            .unwrap();
        mock.failing.store(true, Ordering::SeqCst);
        assert_eq!(load_blog_post(&client, &cache, &url, &slug).await, Ok(post));
        assert_eq!(
            load_blog_post(&client, &cache, &url, "never-seen").await,
            Err(StatusCode::NOT_FOUND)
        );
    }

    #[tokio::test]
    async fn works_without_redis() {
        let mock = MockDirectus::default();
        let url = mock.start().await;
        let pool = deadpool_redis::Config::from_url("redis://127.0.0.1:1/0")
            .create_pool(Some(deadpool_redis::Runtime::Tokio1))
            .unwrap();
        let cache = RedisCache { pool };
        let client = reqwest::Client::new();
        let params = unique_params();

        for _ in 0..2 {
            let r = load_blog_posts(&client, &cache, &url, &params)
                .await
                .unwrap();
            assert_eq!(r.total, 7);
        }
        assert_eq!(mock.calls(), 4, "every request goes to Directus, as before");
    }
}
