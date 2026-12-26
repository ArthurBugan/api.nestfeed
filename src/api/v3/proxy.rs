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
const MAX_BODY_BYTES: usize = 1024 * 1024;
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

    let title: String = extract_meta(&html, "title").unwrap_or_else(|| "Unknown".to_string());

    let name: String = extract_meta(&html, "og:site_name").unwrap_or_else(|| title.clone());

    let thumbnail: Option<String> = extract_best_image(&html, &url);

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

fn extract_meta(html: &str, name: &str) -> Option<String> {
    // ASCII lowercasing keeps byte offsets identical, so positions found in
    // `lower` can slice the original `html` (preserving the value's case).
    let lower = html.to_ascii_lowercase();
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

fn extract_best_image(html: &str, url: &str) -> Option<String> {
    let base = get_base_url(url);

    let image_meta_tags = vec![
        "og:image",
        "og:image:url",
        "twitter:image",
        "twitter:image:src",
    ];

    for tag in image_meta_tags {
        if let Some(img) = extract_meta(html, tag) {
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
/// re-checked), pinning the connection to the vetted IP and capping the body.
async fn fetch_public_page(start: &str) -> Result<(url::Url, String), AppError> {
    let external = |e: reqwest::Error| {
        AppError::ExternalService(anyhow::anyhow!("Failed to fetch URL: {}", e))
    };
    let mut url =
        url::Url::parse(start).map_err(|_| AppError::BadRequest("Invalid URL".to_string()))?;

    for _ in 0..=MAX_REDIRECTS {
        let addr = resolve_public(&url).await?;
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

        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(external)? {
            body.extend_from_slice(&chunk);
            if body.len() >= MAX_BODY_BYTES {
                body.truncate(MAX_BODY_BYTES);
                break;
            }
        }
        return Ok((url, String::from_utf8_lossy(&body).into_owned()));
    }
    Err(AppError::ExternalService(anyhow::anyhow!(
        "Too many redirects"
    )))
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
        assert_eq!(extract_meta(html, "title").as_deref(), Some("Café Ñandú"));
        assert_eq!(
            extract_meta(html, "og:image").as_deref(),
            Some("https://cdn.example.com/Img/Logo.PNG")
        );
        assert_eq!(
            extract_meta(html, "og:site_name").as_deref(),
            Some("MySite")
        );
    }

    #[test]
    fn title_with_attributes() {
        assert_eq!(
            extract_meta(r#"<title data-x="1">Hello</title>"#, "title").as_deref(),
            Some("Hello")
        );
    }
}
