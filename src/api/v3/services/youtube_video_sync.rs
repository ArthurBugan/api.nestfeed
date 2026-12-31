//! YouTube Video Sync Service
//!
//! This module handles syncing videos from YouTube API to the local database.
//! Quota-efficient: uses playlistItems.list (1 unit) + videos.list (1 unit) per channel
//! instead of search.list (100 units).

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt};
use reqwest::Client;
use sea_orm::{ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter, QuerySelect, Set};
use serde::Deserialize;
use tracing::{error, info, warn};

use crate::api::v3::entities::videos;
use crate::errors::AppError;

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct YoutubeVideoListResponse {
    pub kind: String,
    pub etag: String,
    pub next_page_token: Option<String>,
    pub prev_page_token: Option<String>,
    pub page_info: PageInfo,
    pub items: Vec<YoutubeVideoItem>,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageInfo {
    pub total_results: i32,
    pub results_per_page: i32,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct YoutubeVideoItem {
    pub kind: String,
    pub etag: String,
    pub id: String,
    pub snippet: Option<VideoSnippet>,
    pub content_details: Option<ContentDetails>,
    pub statistics: Option<Statistics>,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VideoSnippet {
    pub published_at: String,
    pub channel_id: String,
    pub title: String,
    pub description: String,
    pub thumbnails: Thumbnails,
    pub channel_title: String,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Thumbnails {
    pub default: Thumbnail,
    pub medium: Thumbnail,
    pub high: Thumbnail,
    pub standard: Option<Thumbnail>,
    pub maxres: Option<Thumbnail>,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Thumbnail {
    pub url: String,
    #[allow(dead_code)]
    pub width: Option<i32>,
    #[allow(dead_code)]
    pub height: Option<i32>,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContentDetails {
    pub duration: String,
}

#[derive(Debug, serde::Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Statistics {
    pub view_count: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaylistItemsResponse {
    items: Vec<PlaylistItem>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaylistItem {
    content_details: PlaylistItemContentDetails,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaylistItemContentDetails {
    video_id: String,
}

const GOOGLE_API_BASE: &str = "https://www.googleapis.com";
const YOUTUBE_WEB_BASE: &str = "https://www.youtube.com";

/// Longest video YouTube accepts as a Short (3 minutes since October 2024).
/// Only videos this short are checked against /shorts/; the group feed also
/// uses it as the fallback when the check could not tell.
pub const SHORT_MAX_SECONDS: i32 = 180;

/// A client that does not follow redirects, for the /shorts/ check: YouTube
/// answers 200 for a Short and redirects anything else to /watch.
fn shorts_client() -> &'static Client {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(4))
            .build()
            .expect("shorts http client")
    })
}

/// Reads the answer to `HEAD /shorts/{id}`: 200 is a Short, a redirect to
/// the watch page is a regular video, anything else (a consent page, a
/// rate limit, an error) is unknown.
fn classify_shorts_response(status: reqwest::StatusCode, location: Option<&str>) -> Option<bool> {
    if status == reqwest::StatusCode::OK {
        return Some(true);
    }
    if status.is_redirection() && location.is_some_and(|l| l.contains("/watch")) {
        return Some(false);
    }
    None
}

/// Channels synced at once. Each channel is two YouTube calls in a row, so
/// with 4 a 24-channel group waited out six round trips of upstream latency
/// back to back. 32 covers most groups in one wave while still bounding how
/// many requests one sync sends to Google at a time; no DB connection is
/// held while a channel waits on the network.
pub const SYNC_CONCURRENCY: usize = 32;

/// Longest a group sync may take. Channels that finish in time keep their
/// videos; the rest are dropped and picked up by the next sync, so a stalled
/// upstream cannot hold the request (and the user) for minutes.
pub const SYNC_DEADLINE: Duration = Duration::from_secs(20);

pub struct VideoSyncService {
    db: DatabaseConnection,
    http_client: Client,
    api_base: String,
    web_base: String,
    deadline: Duration,
}

impl VideoSyncService {
    /// Shared http client comes from app state so connection pools are
    /// reused across requests instead of being rebuilt per call.
    pub fn new(db: DatabaseConnection, http_client: Client) -> Self {
        Self {
            db,
            http_client,
            api_base: GOOGLE_API_BASE.to_string(),
            web_base: YOUTUBE_WEB_BASE.to_string(),
            deadline: SYNC_DEADLINE,
        }
    }

    /// Points the service at a local stand-in for the Google APIs.
    #[cfg(test)]
    fn with_api_base(mut self, api_base: &str) -> Self {
        self.api_base = api_base.trim_end_matches('/').to_string();
        self.web_base = self.api_base.clone();
        self
    }

    #[cfg(test)]
    fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// Sync videos for all channels in a group
    #[tracing::instrument(name = "Sync YouTube videos", skip(self, google_token))]
    pub async fn sync_group_videos(
        &self,
        user_id: &str,
        group_id: &str,
        google_token: &str,
        channel_ids: Vec<String>,
    ) -> Result<usize, AppError> {
        let mut total_synced = 0;
        let attempted = channel_ids.len();
        let deadline = tokio::time::Instant::now() + self.deadline;

        // Channels are independent — sync them concurrently (bounded so one
        // big group cannot burst unbounded at Google), each one's result
        // handled as it lands so a failure in one channel doesn't stop the
        // others, and whatever finished before the deadline is kept.
        let mut results = stream::iter(channel_ids)
            .map(|channel_id| async move {
                let result = self
                    .sync_channel_videos(user_id, group_id, &channel_id, google_token)
                    .await;
                (channel_id, result)
            })
            .buffer_unordered(SYNC_CONCURRENCY);

        let mut succeeded = 0usize;
        let mut failed = 0usize;
        let mut timed_out = false;
        let mut last_error: Option<AppError> = None;
        loop {
            match tokio::time::timeout_at(deadline, results.next()).await {
                Ok(Some((_, Ok(count)))) => {
                    succeeded += 1;
                    total_synced += count;
                }
                Ok(Some((channel_id, Err(e)))) => {
                    error!("Failed to sync videos for channel {}: {:?}", channel_id, e);
                    failed += 1;
                    last_error = Some(e);
                }
                Ok(None) => break,
                Err(_) => {
                    timed_out = true;
                    break;
                }
            }
        }
        // Dropping the stream cancels the channels still in flight. Each
        // channel's videos go in with one statement, so none is half-written.
        drop(results);

        if timed_out {
            warn!(
                "Video sync for group {} hit its {:?} deadline: {} of {} channels done, {} failed",
                group_id,
                self.deadline,
                succeeded + failed,
                attempted,
                failed
            );
        }

        // One failing channel should not fail the group, but if no channel
        // got through (revoked token, quota exhausted, Google down) report
        // it instead of a misleading "synced 0 videos".
        if succeeded == 0 {
            if let Some(e) = last_error {
                return Err(e);
            }
            if timed_out {
                return Err(AppError::ExternalService(anyhow::anyhow!(
                    "YouTube did not answer within {:?}",
                    self.deadline
                )));
            }
        }

        info!(
            "Total videos synced for group {}: {}",
            group_id, total_synced
        );

        Ok(total_synced)
    }

    async fn sync_channel_videos(
        &self,
        user_id: &str,
        group_id: &str,
        channel_id: &str,
        google_token: &str,
    ) -> Result<usize, AppError> {
        let max_results = 10;

        // Step 1: Get existing video IDs from DB for this channel (no API call)
        let existing_videos: HashSet<String> = self
            .get_existing_video_ids(user_id, channel_id)
            .await?
            .into_iter()
            .collect();

        let playlist_video_ids = self
            .fetch_uploads_playlist(channel_id, google_token, max_results)
            .await?;

        if playlist_video_ids.is_empty() {
            info!(
                "No videos found in uploads playlist for channel: {}",
                channel_id
            );
            return Ok(0);
        }

        // Step 3: Filter out videos we already have and were updated < 24h ago
        let video_ids_to_fetch: Vec<String> = playlist_video_ids
            .into_iter()
            .filter(|vid| !existing_videos.contains(vid))
            .collect();

        if video_ids_to_fetch.is_empty() {
            info!("All videos already synced for channel: {}", channel_id);
            return Ok(0);
        }

        let videos_response = self
            .fetch_video_details(&video_ids_to_fetch, google_token)
            .await?;

        let durations: Vec<(String, Option<i32>)> = videos_response
            .items
            .iter()
            .map(|item| {
                let duration = item
                    .content_details
                    .as_ref()
                    .and_then(|cd| parse_duration(&cd.duration).ok());
                (item.id.clone(), duration)
            })
            .collect();
        let shorts = self.check_shorts(&durations).await;

        let mut rows = Vec::with_capacity(videos_response.items.len());

        for item in videos_response.items {
            if let Some(snippet) = item.snippet {
                let duration_seconds = item
                    .content_details
                    .as_ref()
                    .and_then(|cd| parse_duration(&cd.duration).ok());

                let views_count = item
                    .statistics
                    .as_ref()
                    .and_then(|s| s.view_count.as_ref().and_then(|v| v.parse::<i32>().ok()));

                let thumbnail = snippet
                    .thumbnails
                    .maxres
                    .as_ref()
                    .or(snippet.thumbnails.standard.as_ref())
                    .or(Some(&snippet.thumbnails.high))
                    .map(|t| t.url.clone());

                let video_db_id = format!("{}_{}_{}", user_id, channel_id, item.id);
                let is_short = shorts.get(&item.id).copied().flatten();
                // Shorts open in the Shorts player, like on YouTube.
                let video_url = if is_short == Some(true) {
                    format!("https://www.youtube.com/shorts/{}", item.id)
                } else {
                    format!("https://www.youtube.com/watch?v={}", item.id)
                };

                rows.push(videos::ActiveModel {
                    id: Set(video_db_id),
                    channel_id: Set(channel_id.to_string()),
                    group_id: Set(group_id.to_string()),
                    user_id: Set(user_id.to_string()),
                    title: Set(snippet.title),
                    description: Set(Some(snippet.description)),
                    thumbnail: Set(thumbnail),
                    url: Set(Some(video_url)),
                    published_at: Set(Some(
                        DateTime::parse_from_rfc3339(&snippet.published_at)
                            .map_err(|e| {
                                error!("Failed to parse published_at: {:?}", e);
                                AppError::BadRequest("Invalid published_at format".to_string())
                            })?
                            .with_timezone(&Utc)
                            .naive_utc(),
                    )),
                    content_type: Set("youtube".to_string()),
                    external_id: Set(Some(item.id.clone())),
                    duration_seconds: Set(duration_seconds),
                    views_count: Set(views_count),
                    is_short: Set(is_short),
                    created_at: Set(Some(Utc::now().naive_utc())),
                    updated_at: Set(Some(Utc::now().naive_utc())),
                });
            }
        }

        if rows.is_empty() {
            return Ok(0);
        }

        // One statement for the channel's videos instead of one per video.
        // The same channel in two of the user's groups maps to one row.
        let inserted = videos::Entity::insert_many(rows)
            .on_conflict(
                sea_orm::sea_query::OnConflict::column(videos::Column::Id)
                    .do_nothing()
                    .to_owned(),
            )
            .exec_without_returning(&self.db)
            .await?;

        Ok(inserted as usize)
    }

    /// The YouTube ids of `user_id`'s stored videos for a channel. Videos are
    /// stored per user, so another user's copy of the channel doesn't count
    /// (it used to, and the second user got no videos).
    async fn get_existing_video_ids(
        &self,
        user_id: &str,
        channel_id: &str,
    ) -> Result<Vec<String>, AppError> {
        // Served by idx_videos_user_channel; only the id is read, not the
        // whole row with its description.
        let ids: Vec<Option<String>> = videos::Entity::find()
            .select_only()
            .column(videos::Column::ExternalId)
            .filter(videos::Column::UserId.eq(user_id))
            .filter(videos::Column::ChannelId.eq(channel_id))
            .into_tuple()
            .all(&self.db)
            .await?;
        Ok(ids.into_iter().flatten().collect())
    }

    /// Asks youtube.com which of the videos are Shorts, all at once. Videos
    /// longer than a Short can be are regular videos without asking; those
    /// with no duration are left unknown.
    async fn check_shorts(
        &self,
        videos: &[(String, Option<i32>)],
    ) -> HashMap<String, Option<bool>> {
        let checks = videos.iter().map(|(id, duration)| async move {
            let is_short = match duration {
                None => None,
                Some(d) if *d > SHORT_MAX_SECONDS => Some(false),
                Some(_) => self.is_short(id).await,
            };
            (id.clone(), is_short)
        });
        futures::future::join_all(checks)
            .await
            .into_iter()
            .collect()
    }

    async fn is_short(&self, video_id: &str) -> Option<bool> {
        let url = format!("{}/shorts/{}", self.web_base, video_id);
        let response = shorts_client()
            .head(&url)
            // Skips the EU cookie-consent redirect, which would hide the answer.
            .header(reqwest::header::COOKIE, "SOCS=CAI")
            .send()
            .await
            .map_err(|e| warn!("Shorts check failed for {}: {:?}", video_id, e))
            .ok()?;
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok());
        classify_shorts_response(response.status(), location)
    }

    /// Fetch video IDs from channel's uploads playlist (1 quota unit)
    async fn fetch_uploads_playlist(
        &self,
        channel_id: &str,
        token: &str,
        max_results: i32,
    ) -> Result<Vec<String>, AppError> {
        // Channel uploads playlist ID is "UU" + channel_id (without "UC" prefix)
        let uploads_playlist_id = if let Some(rest) = channel_id.strip_prefix("UC") {
            format!("UU{rest}")
        } else {
            format!("UU{}", channel_id)
        };

        let url = format!(
            "{}/youtube/v3/playlistItems?playlistId={}&part=contentDetails&maxResults={}",
            self.api_base,
            uploads_playlist_id,
            max_results.min(50)
        );

        let response = self
            .http_client
            .get(&url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|e| {
                error!("HTTP error fetching playlist: {:?}", e);
                AppError::ExternalService(anyhow::Error::new(e))
            })?;

        if !response.status().is_success() {
            let error_text = response.text().await.unwrap_or_default();
            error!("YouTube API error: {}", error_text);
            return Err(AppError::ExternalService(anyhow::anyhow!(
                "YouTube API error: {}",
                error_text
            )));
        }

        let data: PlaylistItemsResponse = response.json().await.map_err(|e| {
            error!("Failed to parse playlist response: {:?}", e);
            AppError::ExternalService(anyhow::Error::new(e))
        })?;

        Ok(data
            .items
            .into_iter()
            .map(|i| i.content_details.video_id)
            .collect())
    }

    /// Fetch video details by IDs (1 quota unit for up to 50 videos)
    async fn fetch_video_details(
        &self,
        video_ids: &[String],
        token: &str,
    ) -> Result<YoutubeVideoListResponse, AppError> {
        let ids_param = video_ids.join(",");
        let url = format!(
            "{}/youtube/v3/videos?id={}&part=snippet,contentDetails,statistics",
            self.api_base, ids_param
        );

        let response = self
            .http_client
            .get(&url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|e| {
                error!("HTTP error fetching video details: {:?}", e);
                AppError::ExternalService(anyhow::Error::new(e))
            })?;

        if !response.status().is_success() {
            let error_text = response.text().await.unwrap_or_default();
            error!("YouTube API error: {}", error_text);
            return Err(AppError::ExternalService(anyhow::anyhow!(
                "YouTube API error: {}",
                error_text
            )));
        }

        response.json().await.map_err(|e| {
            error!("Failed to parse videos response: {:?}", e);
            AppError::ExternalService(anyhow::Error::new(e))
        })
    }
}

fn parse_duration(duration_str: &str) -> Result<i32, Box<dyn std::error::Error>> {
    // ISO 8601 as YouTube sends it: P[nD][T[nH][nM][nS]], days for streams
    // and videos of a day or more.
    let rest = duration_str
        .strip_prefix('P')
        .ok_or("duration must start with P")?;
    let mut total_seconds = 0i32;
    let mut current_num = String::new();
    let mut in_time = false;
    for c in rest.chars() {
        if c.is_ascii_digit() {
            current_num.push(c);
            continue;
        }
        if c == 'T' {
            in_time = true;
            continue;
        }
        let num: i32 = current_num.parse()?;
        current_num.clear();
        total_seconds += match (c, in_time) {
            ('D', false) => num * 86_400,
            ('W', false) => num * 604_800,
            ('H', true) => num * 3600,
            ('M', true) => num * 60,
            ('S', true) => num,
            _ => return Err(format!("unsupported duration unit {c}").into()),
        };
    }
    if !current_num.is_empty() {
        return Err("duration ends without a unit".into());
    }
    Ok(total_seconds)
}

#[cfg(test)]
mod tests {
    use super::{classify_shorts_response, parse_duration};
    use reqwest::StatusCode;

    #[test]
    fn reads_the_shorts_page_answer() {
        assert_eq!(classify_shorts_response(StatusCode::OK, None), Some(true));
        assert_eq!(
            classify_shorts_response(
                StatusCode::SEE_OTHER,
                Some("https://www.youtube.com/watch?v=abc")
            ),
            Some(false)
        );
        // A consent page or a rate limit says nothing about the video.
        assert_eq!(
            classify_shorts_response(
                StatusCode::FOUND,
                Some("https://consent.youtube.com/m?continue=x")
            ),
            None
        );
        assert_eq!(
            classify_shorts_response(StatusCode::TOO_MANY_REQUESTS, None),
            None
        );
        assert_eq!(classify_shorts_response(StatusCode::NOT_FOUND, None), None);
    }

    #[test]
    fn parses_iso8601_durations() {
        assert_eq!(parse_duration("PT1H2M3S").unwrap(), 3723);
        assert_eq!(parse_duration("PT15M").unwrap(), 900);
        assert_eq!(parse_duration("PT45S").unwrap(), 45);
        assert_eq!(parse_duration("PT2H").unwrap(), 7200);
        assert_eq!(parse_duration("PT0S").unwrap(), 0);
        assert_eq!(parse_duration("P1DT2H").unwrap(), 93_600);
        assert_eq!(parse_duration("P2D").unwrap(), 172_800);
        assert!(parse_duration("garbage").is_err());
    }

    #[tokio::test]
    async fn another_users_copy_of_a_channel_does_not_count_as_synced() {
        use crate::test_support::fixtures;
        let db = crate::test_db!();
        let p = &db.pool;
        let alice = fixtures::user(p, None).await;
        let bob = fixtures::user(p, None).await;
        let group = fixtures::group(p, &alice).await;
        sqlx::query(
            "INSERT INTO videos (id, channel_id, group_id, user_id, title, content_type, external_id)
             VALUES ($1, 'UCx', $2, $3, 't', 'youtube', 'vid1')",
        )
        .bind(fixtures::new_id())
        .bind(&group)
        .bind(&alice)
        .execute(p)
        .await
        .unwrap();

        let service = super::VideoSyncService::new(db.sea.clone(), reqwest::Client::new());
        assert_eq!(
            service.get_existing_video_ids(&alice, "UCx").await.unwrap(),
            vec!["vid1"]
        );
        assert!(service
            .get_existing_video_ids(&bob, "UCx")
            .await
            .unwrap()
            .is_empty());
    }

    /// A stand-in for the YouTube Data API on a local port: every channel's
    /// uploads playlist holds ten videos, each call waits `delay`, and a
    /// channel whose id contains "SLOW" never answers.
    struct MockYoutube {
        base: String,
        max_in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        shorts_asked: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    async fn mock_youtube(delay: std::time::Duration) -> MockYoutube {
        use axum::{extract::Query, routing::get, Json, Router};
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let enter = {
            let (in_flight, max_in_flight) = (in_flight.clone(), max_in_flight.clone());
            move || {
                let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                max_in_flight.fetch_max(now, Ordering::SeqCst);
            }
        };
        let (enter2, in_flight2) = (enter.clone(), in_flight.clone());
        let in_flight3 = in_flight.clone();
        let app = Router::new()
            .route(
                "/youtube/v3/playlistItems",
                get(move |Query(q): Query<HashMap<String, String>>| {
                    enter();
                    let in_flight = in_flight2.clone();
                    async move {
                        let playlist = q["playlistId"].clone();
                        if playlist.contains("SLOW") {
                            tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                        }
                        tokio::time::sleep(delay).await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        Json(serde_json::json!({ "items": (0..10)
                            .map(|i| serde_json::json!({ "contentDetails": { "videoId": format!("{playlist}-{i}") } }))
                            .collect::<Vec<_>>() }))
                    }
                }),
            )
            .route(
                "/youtube/v3/videos",
                get(move |Query(q): Query<HashMap<String, String>>| {
                    enter2();
                    let in_flight = in_flight3.clone();
                    async move {
                        tokio::time::sleep(delay).await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        let thumb = serde_json::json!({ "url": "https://i.example/t.jpg" });
                        Json(serde_json::json!({
                            "kind": "k", "etag": "e",
                            "pageInfo": { "totalResults": 0, "resultsPerPage": 50 },
                            "items": q["id"].split(',').map(|id| serde_json::json!({
                                "kind": "k", "etag": "e", "id": id,
                                "snippet": {
                                    "publishedAt": "2026-01-01T00:00:00Z", "channelId": "UCx",
                                    "title": id, "description": "d", "channelTitle": "c",
                                    "thumbnails": { "default": thumb, "medium": thumb, "high": thumb }
                                },
                                // Odd videos are 30 s, even ones 10 min.
                                "contentDetails": { "duration": if id.ends_with(['1', '3', '5', '7', '9']) { "PT30S" } else { "PT10M" } },
                                "statistics": { "viewCount": "1" }
                            })).collect::<Vec<_>>()
                        }))
                    }
                }),
            );
        let shorts_asked = Arc::new(AtomicUsize::new(0));
        let asked = shorts_asked.clone();
        // Like youtube.com: of the 30 s videos, those ending in 1, 3 or 5 are
        // Shorts; 7 redirects to the watch page; 9 gets a consent page.
        let app = app.route(
            "/shorts/{id}",
            axum::routing::head(
                move |axum::extract::Path(id): axum::extract::Path<String>| {
                    asked.fetch_add(1, Ordering::SeqCst);
                    async move {
                        use axum::http::{header, StatusCode};
                        use axum::response::IntoResponse;
                        if id.ends_with(['1', '3', '5']) {
                            StatusCode::OK.into_response()
                        } else if id.ends_with('7') {
                            (
                                StatusCode::SEE_OTHER,
                                [(header::LOCATION, format!("/watch?v={id}"))],
                            )
                                .into_response()
                        } else {
                            (
                                StatusCode::FOUND,
                                [(header::LOCATION, "https://consent.youtube.com/m")],
                            )
                                .into_response()
                        }
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        MockYoutube {
            base,
            max_in_flight,
            shorts_asked,
        }
    }

    async fn video_count(p: &sqlx::PgPool, user_id: &str) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM videos WHERE user_id = $1")
            .bind(user_id)
            .fetch_one(p)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn syncs_channels_concurrently_up_to_the_bound_and_skips_known_videos() {
        use crate::test_support::fixtures;
        use std::sync::atomic::Ordering;
        let db = crate::test_db!();
        let p = &db.pool;
        let user = fixtures::user(p, None).await;
        let group = fixtures::group(p, &user).await;
        let mock = mock_youtube(std::time::Duration::from_millis(100)).await;
        let service = super::VideoSyncService::new(db.sea.clone(), reqwest::Client::new())
            .with_api_base(&mock.base);
        let channels: Vec<String> = (0..40).map(|i| format!("UCch{i}")).collect();

        let started = std::time::Instant::now();
        let synced = service
            .sync_group_videos(&user, &group, "token", channels.clone())
            .await
            .unwrap();
        let elapsed = started.elapsed();

        assert_eq!(synced, 400);
        assert_eq!(video_count(p, &user).await, 400);
        // Bounded, but far past the old four at a time: 40 channels of two
        // 100 ms calls take two waves (~0.4 s), not ten (~2 s).
        let peak = mock.max_in_flight.load(Ordering::SeqCst);
        assert!(peak <= super::SYNC_CONCURRENCY, "peak {peak}");
        assert!(peak > 4, "peak {peak}");
        assert!(
            elapsed < std::time::Duration::from_millis(1500),
            "{elapsed:?}"
        );

        // A second sync finds every video already stored.
        let again = service
            .sync_group_videos(&user, &group, "token", channels)
            .await
            .unwrap();
        assert_eq!(again, 0);
        assert_eq!(video_count(p, &user).await, 400);
    }

    #[tokio::test]
    async fn marks_shorts_from_the_shorts_page_and_skips_long_videos() {
        use crate::test_support::fixtures;
        use std::sync::atomic::Ordering;
        let db = crate::test_db!();
        let p = &db.pool;
        let user = fixtures::user(p, None).await;
        let group = fixtures::group(p, &user).await;
        let mock = mock_youtube(std::time::Duration::ZERO).await;
        let service = super::VideoSyncService::new(db.sea.clone(), reqwest::Client::new())
            .with_api_base(&mock.base);

        service
            .sync_group_videos(&user, &group, "token", vec!["UCa".into()])
            .await
            .unwrap();

        // Only the five 30 s videos were looked up; 10 min ones can't be Shorts.
        assert_eq!(mock.shorts_asked.load(Ordering::SeqCst), 5);
        let rows: Vec<(Option<String>, Option<bool>, Option<String>)> = sqlx::query_as(
            "SELECT external_id, is_short, url FROM videos WHERE user_id = $1 ORDER BY external_id",
        )
        .bind(&user)
        .fetch_all(p)
        .await
        .unwrap();
        let by_id: std::collections::HashMap<_, _> = rows
            .into_iter()
            .map(|(id, short, url)| (id.unwrap_or_default(), (short, url.unwrap_or_default())))
            .collect();
        assert_eq!(by_id["UUa-1"].0, Some(true));
        assert!(by_id["UUa-1"].1.ends_with("/shorts/UUa-1"));
        assert_eq!(by_id["UUa-7"].0, Some(false));
        assert!(by_id["UUa-7"].1.ends_with("/watch?v=UUa-7"));
        assert_eq!(by_id["UUa-9"].0, None, "consent page: unknown");
        assert_eq!(by_id["UUa-2"].0, Some(false), "10 min: never a Short");
    }

    #[tokio::test]
    async fn a_stalled_channel_does_not_hold_the_sync_past_its_deadline() {
        use crate::test_support::fixtures;
        let db = crate::test_db!();
        let p = &db.pool;
        let user = fixtures::user(p, None).await;
        let group = fixtures::group(p, &user).await;
        let mock = mock_youtube(std::time::Duration::from_millis(10)).await;
        let service = super::VideoSyncService::new(db.sea.clone(), reqwest::Client::new())
            .with_api_base(&mock.base)
            .with_deadline(std::time::Duration::from_millis(500));

        let mut channels: Vec<String> = (0..5).map(|i| format!("UCok{i}")).collect();
        channels.push("UCSLOW".to_string());
        let started = std::time::Instant::now();
        let synced = service
            .sync_group_videos(&user, &group, "token", channels)
            .await
            .unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(3));
        // The five channels that answered keep their videos.
        assert_eq!(synced, 50);
        assert_eq!(video_count(p, &user).await, 50);

        // When nothing answers in time the sync reports an error.
        let started = std::time::Instant::now();
        let result = service
            .sync_group_videos(
                &user,
                &group,
                "token",
                vec!["UCSLOW1".into(), "UCSLOW2".into()],
            )
            .await;
        assert!(result.is_err());
        assert!(started.elapsed() < std::time::Duration::from_secs(3));
    }
}
