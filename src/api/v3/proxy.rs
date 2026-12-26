use crate::api::common::middleware::AuthUser;
use crate::{api::common::ApiResponse, errors::AppError};
use axum::Json;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::net::{IpAddr, SocketAddr};

#[derive(Debug, Deserialize)]
pub struct FetchUrlRequest {
    pub url: String,
    pub group_id: Option<String>,
    pub content_type: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelMetadata {
    pub id: String,
    pub name: String,
    pub thumbnail: Option<String>,
    pub group_id: Option<String>,
    pub content_type: String,
    pub url: String,
    pub new_content: bool,
}

const MAX_REDIRECTS: usize = 3;
/// Most bytes read from a page. Reading normally stops much earlier, at
/// `</head>`, since every tag we use lives in the head.
const MAX_BODY_BYTES: usize = 1024 * 1024;
const HEAD_END: &[u8] = b"</head>";
const FETCH_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Fetch metadata (title, site name, image) from a public web page.
#[tracing::instrument(name = "Fetch URL metadata", skip_all)]
pub async fn fetch_url_metadata(
    _user: AuthUser,
    Json(payload): Json<FetchUrlRequest>,
) -> Result<Json<ApiResponse<ChannelMetadata>>, AppError> {
    let mut url = payload.url.trim().to_string();
    if !url.starts_with("http://") && !url.starts_with("https://") {
        url = format!("https://{}", url);
    }
    let (url, html) = fetch_public_page(&url).await?;
    let url = url.to_string();
    let page = Page::new(html);

    let title: String = page.meta("title").unwrap_or_else(|| "Unknown".to_string());

    let name: String = page.meta("og:site_name").unwrap_or_else(|| title.clone());

    let thumbnail: Option<String> = extract_best_image(&page, &url);

    let id = create_id_from_url(&url);

    Ok(Json(ApiResponse::success(ChannelMetadata {
        id,
        name,
        thumbnail,
        group_id: payload.group_id,
        content_type: payload
            .content_type
            .unwrap_or_else(|| "website".to_string()),
        url,
        new_content: false,
    })))
}

fn get_base_url(url: &str) -> String {
    if let Ok(parsed) = url::Url::parse(url) {
        let host = parsed.host_str().unwrap_or("");
        let scheme = parsed.scheme();
        if let Some(port) = parsed.port() {
            return format!("{}://{}:{}", scheme, host, port);
        }
        return format!("{}://{}", scheme, host);
    }
    url.to_string()
}

/// A fetched page with its ASCII-lowercased copy, made once and shared by
/// every metadata lookup.
struct Page {
    html: String,
    lower: String,
}

impl Page {
    fn new(html: String) -> Self {
        let lower = html.to_ascii_lowercase();
        Self { html, lower }
    }

    fn meta(&self, name: &str) -> Option<String> {
        extract_meta(&self.html, &self.lower, name)
    }
}

/// `lower` must be `html.to_ascii_lowercase()`: ASCII lowercasing keeps byte
/// offsets identical, so positions found in `lower` can slice the original
/// `html` (preserving the value's case).
fn extract_meta(html: &str, lower: &str, name: &str) -> Option<String> {
    let search = name.to_ascii_lowercase();

    if search == "title" {
        let start = lower.find("<title")?;
        let open_end = start + lower[start..].find('>')? + 1;
        let close = open_end + lower[open_end..].find("</title>")?;
        return Some(html[open_end..close].trim().to_string());
    }

    let patterns = vec![
        format!("property=\"{}\"", search),
        format!("property='{}'", search),
        format!("name=\"{}\"", search),
        format!("name='{}'", search),
    ];

    let mut search_start = 0;
    while search_start < lower.len() {
        if let Some(meta_pos) = lower[search_start..].find("<meta") {
            let abs_pos = search_start + meta_pos;
            let line_end = lower[abs_pos..]
                .find('>')
                .map(|e| e + abs_pos + 1)
                .unwrap_or(lower.len());
            let tag = &lower[abs_pos..line_end.min(lower.len())];

            let mut has_target = false;
            for pattern in &patterns {
                if tag.contains(pattern) {
                    has_target = true;
                    break;
                }
            }

            if has_target {
                if let Some(cs) = tag.find("content=") {
                    let after = &tag[cs + "content=".len()..];
                    if let Some(quote) = after.chars().next().filter(|c| *c == '"' || *c == '\'') {
                        if let Some(len) = after[1..].find(quote) {
                            let value_start = abs_pos + cs + "content=".len() + 1;
                            return Some(html[value_start..value_start + len].to_string());
                        }
                    }
                }
            }

            search_start = line_end;
        } else {
            break;
        }
    }
    None
}

fn create_id_from_url(url: &str) -> String {
    let mut hasher = DefaultHasher::new();
    url.hash(&mut hasher);
    format!("{:x}", hasher.finish())
}

fn extract_best_image(page: &Page, url: &str) -> Option<String> {
    let base = get_base_url(url);

    let image_meta_tags = vec![
        "og:image",
        "og:image:url",
        "twitter:image",
        "twitter:image:src",
    ];

    for tag in image_meta_tags {
        if let Some(img) = page.meta(tag) {
            if !img.is_empty() {
                let resolved = resolve_url(&base, &img);
                return Some(resolved);
            }
        }
    }

    Some(format!("{}/favicon.ico", base))
}

fn resolve_url(base: &str, path: &str) -> String {
    if path.starts_with("http://") || path.starts_with("https://") {
        return path.to_string();
    }
    if path.starts_with("//") {
        return format!("https:{}", path);
    }
    if path.starts_with('/') {
        return format!("{}{}", base, path);
    }
    format!("{}/{}", base, path)
}

/// Whether `ip` is a publicly routable address (not loopback, private,
/// link-local/cloud-metadata, CGNAT, multicast, reserved...).
fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, ..] = v4.octets();
            !(v4.is_private()
                || v4.is_loopback()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || a == 0
                || a >= 240
                || (a == 100 && (b & 0xc0) == 64) // 100.64.0.0/10 CGNAT
                || (a == 198 && (b & 0xfe) == 18)) // 198.18.0.0/15 benchmarking
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public_ip(IpAddr::V4(v4));
            }
            let first = v6.segments()[0];
            !(v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (first & 0xfe00) == 0xfc00 // fc00::/7 unique local
                || (first & 0xffc0) == 0xfe80) // fe80::/10 link local
        }
    }
}

/// Resolves `url`'s host and returns one address, refusing the request if any
/// resolved address is not public.
async fn resolve_public(url: &url::Url) -> Result<SocketAddr, AppError> {
    let refuse = || AppError::BadRequest("URL must point to a public website".to_string());
    if !matches!(url.scheme(), "http" | "https") {
        return Err(refuse());
    }
    let host = url.host_str().ok_or_else(refuse)?;
    let port = url.port_or_known_default().ok_or_else(refuse)?;
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.trim_matches(['[', ']']), port))
        .await
        .map_err(|_| AppError::BadRequest("Could not resolve URL host".to_string()))?
        .collect();
    if addrs.is_empty() || !addrs.iter().all(|a| is_public_ip(a.ip())) {
        return Err(refuse());
    }
    Ok(addrs[0])
}

/// GETs a public page, following up to `MAX_REDIRECTS` redirects (each one
/// re-checked), pinning the connection to the vetted IP and reading only the
/// page's head (see `read_head`).
async fn fetch_public_page(start: &str) -> Result<(url::Url, String), AppError> {
    fetch_page(start, |url| async move { resolve_public(&url).await }).await
}

/// `fetch_public_page` with the address check passed in, so tests can reach
/// a local server. Production code always passes `resolve_public`.
async fn fetch_page<R, F>(start: &str, resolve: R) -> Result<(url::Url, String), AppError>
where
    R: Fn(url::Url) -> F,
    F: std::future::Future<Output = Result<SocketAddr, AppError>>,
{
    let external = |e: reqwest::Error| {
        AppError::ExternalService(anyhow::anyhow!("Failed to fetch URL: {}", e))
    };
    let mut url =
        url::Url::parse(start).map_err(|_| AppError::BadRequest("Invalid URL".to_string()))?;

    for _ in 0..=MAX_REDIRECTS {
        let addr = resolve(url.clone()).await?;
        let host = url.host_str().unwrap_or_default().to_string();
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(FETCH_TIMEOUT)
            .resolve(&host, addr)
            .build()
            .map_err(external)?;
        let mut response = client.get(url.clone()).send().await.map_err(external)?;

        if response.status().is_redirection() {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .ok_or_else(|| {
                    AppError::ExternalService(anyhow::anyhow!("Redirect without location"))
                })?;
            url = url
                .join(location)
                .map_err(|_| AppError::BadRequest("Invalid redirect".to_string()))?;
            continue;
        }

        let body = read_head(&mut response).await.map_err(external)?;
        return Ok((url, String::from_utf8_lossy(&body).into_owned()));
    }
    Err(AppError::ExternalService(anyhow::anyhow!(
        "Too many redirects"
    )))
}

/// Streams the body until `</head>` has arrived or `MAX_BODY_BYTES` were
/// read, then drops the connection: the title and meta tags are in the head,
/// so the rest of the page is never downloaded. If the transfer fails or
/// times out after some bytes arrived, what arrived is used.
async fn read_head(response: &mut reqwest::Response) -> Result<Vec<u8>, reqwest::Error> {
    let mut body = Vec::new();
    loop {
        let chunk = match response.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(e) if !body.is_empty() => {
                tracing::debug!(error = %e, bytes = body.len(), "page body ended early");
                break;
            }
            Err(e) => return Err(e),
        };
        // Re-scan the tail of what we had, in case `</head>` spans chunks.
        let scan_from = body.len().saturating_sub(HEAD_END.len() - 1);
        let take = chunk.len().min(MAX_BODY_BYTES - body.len());
        body.extend_from_slice(&chunk[..take]);
        let head_done = body[scan_from..]
            .windows(HEAD_END.len())
            .any(|w| w.eq_ignore_ascii_case(HEAD_END));
        if head_done || body.len() >= MAX_BODY_BYTES {
            break;
        }
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_and_special_addresses_are_not_public() {
        for ip in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "255.255.255.255",
            "::1",
            "fc00::1",
            "fe80::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
        ] {
            assert!(!is_public_ip(ip.parse().unwrap()), "{ip} must be blocked");
        }
        for ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
            assert!(is_public_ip(ip.parse().unwrap()), "{ip} is public");
        }
    }

    #[tokio::test]
    async fn refuses_internal_targets_without_fetching() {
        for u in [
            "http://127.0.0.1:6379/",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]/",
            "ftp://example.com/",
            "http://localhost:8000/",
        ] {
            let url = url::Url::parse(u).unwrap();
            assert!(resolve_public(&url).await.is_err(), "{u} must be refused");
        }
    }

    #[test]
    fn meta_values_keep_their_case_and_survive_unicode() {
        let html = r#"<html><head><title>Café Ñandú</title>
            <meta property="og:image" content="https://cdn.example.com/Img/Logo.PNG">
            <meta name="og:site_name" content="MySite"></head></html>"#;
        let page = Page::new(html.to_string());
        assert_eq!(page.meta("title").as_deref(), Some("Café Ñandú"));
        assert_eq!(
            page.meta("og:image").as_deref(),
            Some("https://cdn.example.com/Img/Logo.PNG")
        );
        assert_eq!(page.meta("og:site_name").as_deref(), Some("MySite"));
    }

    #[test]
    fn title_with_attributes() {
        assert_eq!(
            Page::new(r#"<title data-x="1">Hello</title>"#.to_string())
                .meta("title")
                .as_deref(),
            Some("Hello")
        );
    }

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A one-route HTTP server on 127.0.0.1 that sends `head`, then filler
    /// bytes in `chunk`-sized writes every `every` until `total` bytes were
    /// sent or the client hangs up. Returns its URL and a counter of bytes
    /// written to the socket.
    async fn page_server(
        head: &'static str,
        total: usize,
        chunk: usize,
        every: Duration,
    ) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sent = Arc::new(AtomicUsize::new(0));
        let counter = sent.clone();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            socket.set_nodelay(true).unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = socket.read(&mut buf).await.unwrap();
                request.extend_from_slice(&buf[..n]);
            }
            let headers = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: {total}\r\n\r\n"
            );
            socket.write_all(headers.as_bytes()).await.unwrap();
            for piece in head.as_bytes().chunks(chunk) {
                socket.write_all(piece).await.unwrap();
                counter.fetch_add(piece.len(), Ordering::SeqCst);
                if !every.is_zero() {
                    tokio::time::sleep(every).await;
                }
            }
            let filler = vec![b'a'; chunk];
            let mut left = total - head.len();
            while left > 0 {
                let n = left.min(chunk);
                if socket.write_all(&filler[..n]).await.is_err() {
                    return;
                }
                counter.fetch_add(n, Ordering::SeqCst);
                left -= n;
                if !every.is_zero() {
                    tokio::time::sleep(every).await;
                }
            }
        });
        (format!("http://{addr}/"), sent)
    }

    async fn fetch_local(url: &str) -> (url::Url, String) {
        fetch_page(url, |u| async move {
            Ok(SocketAddr::new(
                "127.0.0.1".parse().unwrap(),
                u.port().unwrap(),
            ))
        })
        .await
        .unwrap()
    }

    const HEAD: &str = "<html><HEAD><title>Big</title>\
        <meta property='og:image' content='/i.png'></HEAD><body>";

    #[tokio::test]
    async fn a_huge_page_is_read_only_up_to_its_head() {
        let total = 100 * 1024 * 1024;
        let (url, sent) = page_server(HEAD, total, 64 * 1024, Duration::ZERO).await;
        let started = Instant::now();
        let (_, html) = fetch_local(&url).await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert!(html.len() <= MAX_BODY_BYTES, "kept {} bytes", html.len());
        assert_eq!(Page::new(html).meta("title").as_deref(), Some("Big"));
        tokio::time::sleep(Duration::from_millis(200)).await;
        let sent = sent.load(Ordering::SeqCst);
        assert!(
            sent < 16 * 1024 * 1024,
            "server sent {sent} of {total} bytes"
        );
    }

    #[tokio::test]
    async fn a_huge_page_without_a_head_end_stops_at_the_cap() {
        let total = 100 * 1024 * 1024;
        let (url, sent) =
            page_server("<html><title>No end", total, 64 * 1024, Duration::ZERO).await;
        let started = Instant::now();
        let (_, html) = fetch_local(&url).await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(html.len(), MAX_BODY_BYTES);
        tokio::time::sleep(Duration::from_millis(200)).await;
        let sent = sent.load(Ordering::SeqCst);
        assert!(
            sent < 16 * 1024 * 1024,
            "server sent {sent} of {total} bytes"
        );
    }

    #[tokio::test]
    async fn a_slow_page_returns_once_its_head_arrives() {
        // 300 KB at 20 KB/s would take 15 s, past FETCH_TIMEOUT.
        let (url, _) = page_server(HEAD, 300 * 1024, 2 * 1024, Duration::from_millis(100)).await;
        let started = Instant::now();
        let (_, html) = fetch_local(&url).await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        let page = Page::new(html);
        assert_eq!(page.meta("title").as_deref(), Some("Big"));
        assert_eq!(page.meta("og:image").as_deref(), Some("/i.png"));
    }

    #[tokio::test]
    async fn head_end_split_across_chunks_is_found() {
        // 3-byte writes split `</HEAD>` across reads.
        let (url, _) = page_server(
            "<html><title>T</title></HEAD>",
            64 * 1024,
            3,
            Duration::from_millis(5),
        )
        .await;
        let started = Instant::now();
        let (_, html) = fetch_local(&url).await;
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        assert!(html.len() < 64, "kept {} bytes", html.len());
    }
}
