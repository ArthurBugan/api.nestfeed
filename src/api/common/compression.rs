//! Response compression (gzip and brotli).
//!
//! The API's list endpoints return large, very repetitive JSON (a heavy
//! account's `/api/v3/groups/shelf?limit=100` is ~225 KB raw, ~19-25 KB
//! compressed). Nothing in front of the app compressed it, so clients on slow
//! links paid for every byte.

use tower_http::compression::{
    predicate::{NotForContentType, Predicate, SizeAbove},
    CompressionLayer, CompressionLevel,
};

/// Bodies smaller than this go out as-is: below ~1 KB the gzip header and
/// framing eat most of the gain and the response already fits in one packet.
pub const MIN_COMPRESS_BYTES: u64 = 1024;

/// Quality 1 for both gzip and brotli (tower-http shares one level across
/// codecs). Measured on the heavy account's shelf page (225 KB raw): quality 1
/// gives gzip 24.6 KB / brotli 18.6 KB, quality 4 gives 20.9 KB / 16.9 KB but
/// costs roughly twice the CPU (gzip ~0.4 ms vs ~1 ms per response). The
/// codecs' own defaults are worse still: gzip 6 and especially brotli 11,
/// which takes tens of milliseconds on a body this size. The first 10x of the
/// gain comes from compressing at all, so the cheapest level wins.
pub const COMPRESSION_QUALITY: i32 = 1;

/// The compression layer applied to the whole app.
///
/// Clients that send no `Accept-Encoding` (or only `identity`) get the plain
/// body. Compressed responses carry `Vary: Accept-Encoding`. Images, gRPC and
/// server-sent events are never compressed; the API serves none of those today
/// (the v3 proxy returns JSON metadata, not image bytes), but this keeps it
/// safe if one is added.
pub fn compression_layer() -> CompressionLayer<impl Predicate> {
    let predicate = SizeAbove::new(MIN_COMPRESS_BYTES)
        .and(NotForContentType::GRPC)
        .and(NotForContentType::IMAGES)
        .and(NotForContentType::SSE);

    CompressionLayer::new()
        .gzip(true)
        .br(true)
        .quality(CompressionLevel::Precise(COMPRESSION_QUALITY))
        .compress_when(predicate)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::{header, Request, StatusCode},
        routing::get,
        Json, Router,
    };
    use std::io::Read;
    use tower::ServiceExt;

    fn big_payload() -> serde_json::Value {
        let items: Vec<_> = (0..500)
            .map(|i| {
                serde_json::json!({
                    "id": format!("group-{i}"),
                    "name": format!("Heavy group {i}"),
                    "icon": "icon",
                    "channels": [],
                })
            })
            .collect();
        serde_json::json!({ "data": items })
    }

    fn app() -> Router {
        Router::new()
            .route("/big", get(|| async { Json(big_payload()) }))
            .route(
                "/small",
                get(|| async { Json(serde_json::json!({ "ok": true })) }),
            )
            .layer(compression_layer())
    }

    async fn get_with(uri: &str, accept: Option<&str>) -> axum::response::Response {
        let mut req = Request::builder().uri(uri);
        if let Some(a) = accept {
            req = req.header(header::ACCEPT_ENCODING, a);
        }
        app()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    fn expected_json() -> Vec<u8> {
        serde_json::to_vec(&big_payload()).unwrap()
    }

    #[tokio::test]
    async fn large_json_is_gzipped_when_requested() {
        let res = get_with("/big", Some("gzip")).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_ENCODING], "gzip");
        assert_eq!(res.headers()[header::VARY], "accept-encoding");
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();

        let mut plain = Vec::new();
        flate2::read::GzDecoder::new(&body[..])
            .read_to_end(&mut plain)
            .unwrap();
        assert_eq!(plain, expected_json());
        assert!(
            body.len() * 5 < plain.len(),
            "{} vs {}",
            body.len(),
            plain.len()
        );
    }

    #[tokio::test]
    async fn browser_accept_encoding_prefers_brotli() {
        let res = get_with("/big", Some("gzip, deflate, br, zstd")).await;
        assert_eq!(res.headers()[header::CONTENT_ENCODING], "br");
    }

    #[tokio::test]
    async fn identity_without_accept_encoding() {
        let res = get_with("/big", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert!(res.headers().get(header::CONTENT_ENCODING).is_none());
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.to_vec(), expected_json());
    }

    #[tokio::test]
    async fn unsupported_encoding_gets_identity() {
        let res = get_with("/big", Some("zstd")).await;
        assert!(res.headers().get(header::CONTENT_ENCODING).is_none());
    }

    #[tokio::test]
    async fn tiny_bodies_are_not_compressed() {
        let res = get_with("/small", Some("gzip, br")).await;
        assert!(res.headers().get(header::CONTENT_ENCODING).is_none());
        let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], br#"{"ok":true}"#);
    }
}
