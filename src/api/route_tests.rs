//! Routes the clients call, exercised through the real routers.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;

use crate::test_support::{auth_token, fixtures};

async fn call(
    db: &crate::test_support::TestDb,
    method: Method,
    uri: &str,
    user: &str,
) -> (StatusCode, Value) {
    let state = db.inner_state();
    let app = crate::api::v2::create_v2_router(state.clone())
        .merge(crate::api::v3::create_v3_router(state.clone()))
        .with_state(state);
    let email = fixtures::email_of(&db.pool, user).await;
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .header(
            "authorization",
            format!("Bearer {}", auth_token(&email, user)),
        )
        .body(Body::empty())
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn lists_a_groups_channels_paginated() {
    let db = crate::test_db!();
    let p = &db.pool;
    let owner = fixtures::user(p, None).await;
    let group = fixtures::group(p, &owner).await;
    for _ in 0..3 {
        fixtures::channel(p, &owner, &group).await;
    }
    let viewer = fixtures::user(p, None).await;
    fixtures::member(p, &group, &viewer, "viewer").await;
    let stranger = fixtures::user(p, None).await;

    let uri = format!("/api/v2/channels/group/{group}?page=1&limit=2");
    for user in [&owner, &viewer] {
        let (status, body) = call(&db, Method::GET, &uri, user).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"].as_array().unwrap().len(), 2);
        assert_eq!(body["pagination"]["total"], 3);
        assert_eq!(body["pagination"]["totalPages"], 2);
    }
    let (status, _) = call(&db, Method::GET, &uri, &stranger).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn deletes_only_the_users_own_websites() {
    let db = crate::test_db!();
    let p = &db.pool;
    let me = fixtures::user(p, None).await;
    let other = fixtures::user(p, None).await;
    let group = fixtures::group(p, &me).await;
    let website = fixtures::new_id();
    sqlx::query(
        "INSERT INTO channels (id, group_id, name, thumbnail, user_id, content_type, url)
         VALUES ($1, $2, 'site', 't', $3, 'website', 'https://example.com')",
    )
    .bind(&website)
    .bind(&group)
    .bind(&me)
    .execute(p)
    .await
    .unwrap();

    let uri = format!("/api/v3/websites/{website}");
    let (status, _) = call(&db, Method::DELETE, &uri, &other).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "someone else's website");
    let (status, _) = call(&db, Method::DELETE, &uri, &me).await;
    assert_eq!(status, StatusCode::OK);
    let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM channels WHERE id = $1")
        .bind(&website)
        .fetch_one(p)
        .await
        .unwrap();
    assert_eq!(left, 0);
    let (status, _) = call(&db, Method::DELETE, &uri, &me).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "already gone");
}

#[tokio::test]
async fn consumes_a_share_link_on_the_v3_path() {
    let db = crate::test_db!();
    let p = &db.pool;
    let owner = fixtures::user(p, None).await;
    let group = fixtures::group(p, &owner).await;
    let code = fixtures::new_id();
    sqlx::query(
        "INSERT INTO share_links (id, group_id, link_code, link_type, expires_at)
         VALUES ($1, $2, $3, 'view', now() + interval '1 day')",
    )
    .bind(fixtures::new_id())
    .bind(&group)
    .bind(&code)
    .execute(p)
    .await
    .unwrap();
    let me = fixtures::user(p, None).await;

    let (status, body) = call(
        &db,
        Method::POST,
        &format!("/api/v3/share-links/view/{code}"),
        &me,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["groupId"], group.as_str());
    assert_eq!(body["data"]["permission"], "viewer");
}
