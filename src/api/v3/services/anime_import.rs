use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Datelike, Utc};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgPool;
use tracing::{error, info, warn};

const ANILIST_URL: &str = "https://graphql.anilist.co";
const JOB_NAME: &str = "anilist_anime_import";
const ADVISORY_LOCK_KEY: i64 = 0x616e_696c_6973_74;
const PER_PAGE: i32 = 50;
const REQUEST_SPACING: Duration = Duration::from_millis(2500);
const MAX_RETRIES: u32 = 4;
const RUN_EVERY: chrono::Duration = chrono::Duration::days(7);
const RETRY_AFTER_FAILURE: chrono::Duration = chrono::Duration::days(1);
const CHECK_EVERY: Duration = Duration::from_secs(60 * 60);

const SEASON_QUERY: &str = r#"
query ($season: MediaSeason, $year: Int, $page: Int, $perPage: Int) {
  Page(page: $page, perPage: $perPage) {
    pageInfo { hasNextPage }
    media(season: $season, seasonYear: $year, type: ANIME, isAdult: false, sort: POPULARITY_DESC) {
      id
      format
      status
      episodes
      seasonYear
      isAdult
      averageScore
      genres
      description(asHtml: false)
      title { romaji english }
      coverImage { extraLarge large }
      bannerImage
      externalLinks { site url }
    }
  }
}
"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
pub enum Season {
    Winter,
    Spring,
    Summer,
    Fall,
}

impl Season {
    fn as_anilist(self) -> &'static str {
        match self {
            Season::Winter => "WINTER",
            Season::Spring => "SPRING",
            Season::Summer => "SUMMER",
            Season::Fall => "FALL",
        }
    }

    fn next(self) -> (Season, i32) {
        match self {
            Season::Winter => (Season::Spring, 0),
            Season::Spring => (Season::Summer, 0),
            Season::Summer => (Season::Fall, 0),
            Season::Fall => (Season::Winter, 1),
        }
    }
}

pub fn current_season(now: DateTime<Utc>) -> (Season, i32) {
    let year = now.year();
    match now.month() {
        12 => (Season::Winter, year + 1),
        1 | 2 => (Season::Winter, year),
        3..=5 => (Season::Spring, year),
        6..=8 => (Season::Summer, year),
        _ => (Season::Fall, year),
    }
}

pub fn seasons_to_import(from_year: i32, now: DateTime<Utc>) -> Vec<(Season, i32)> {
    let end = current_season(now);
    let mut out = Vec::new();
    let mut cursor = (Season::Winter, from_year);
    while (cursor.1, cursor.0) <= (end.1, end.0) {
        out.push(cursor);
        let (season, carry) = cursor.0.next();
        cursor = (season, cursor.1 + carry);
    }
    out
}

pub fn parse_crunchyroll_url(url: &str) -> Option<(String, Option<String>)> {
    let lower = url.to_ascii_lowercase();
    if !lower.contains("crunchyroll.com") {
        return None;
    }
    let path = url.split("crunchyroll.com").nth(1)?;
    let segments: Vec<&str> = path
        .split(['/', '?', '#'])
        .filter(|s| !s.is_empty())
        .collect();
    let idx = segments
        .iter()
        .position(|s| s.eq_ignore_ascii_case("series"))?;
    let id = segments.get(idx + 1)?;
    let valid = id.len() >= 6 && id.chars().all(|c| c.is_ascii_alphanumeric());
    if !valid {
        return None;
    }
    let slug = segments
        .get(idx + 2)
        .filter(|s| s.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'))
        .map(|s| s.to_string());
    Some((id.to_ascii_uppercase(), slug))
}

pub fn clean_description(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut in_tag = false;
    for c in raw.chars() {
        match c {
            '<' => in_tag = true,
            '>' if in_tag => in_tag = false,
            _ if !in_tag => out.push(c),
            _ => {}
        }
    }
    let decoded = out
        .replace("&amp;", "&")
        .replace("&quot;", "\"")
        .replace("&#039;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">");
    let without_source = match decoded.find("(Source:") {
        Some(i) => &decoded[..i],
        None => &decoded,
    };
    without_source
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n")
}

#[derive(Debug, Deserialize)]
struct GraphQlResponse {
    data: Option<PageData>,
    errors: Option<Vec<serde_json::Value>>,
}

#[derive(Debug, Deserialize)]
struct PageData {
    #[serde(rename = "Page")]
    page: Page,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    page_info: PageInfo,
    media: Vec<Media>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PageInfo {
    has_next_page: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Media {
    pub id: i64,
    pub format: Option<String>,
    pub status: Option<String>,
    pub episodes: Option<i32>,
    pub season_year: Option<i32>,
    pub is_adult: Option<bool>,
    pub average_score: Option<i32>,
    #[serde(default)]
    pub genres: Vec<String>,
    pub description: Option<String>,
    pub title: Title,
    pub cover_image: Option<CoverImage>,
    pub banner_image: Option<String>,
    #[serde(default)]
    pub external_links: Vec<ExternalLink>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Title {
    pub romaji: Option<String>,
    pub english: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CoverImage {
    pub extra_large: Option<String>,
    pub large: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExternalLink {
    pub site: Option<String>,
    pub url: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnimeRow {
    pub id: String,
    pub external_id: String,
    pub slug_title: Option<String>,
    pub title: String,
    pub description: Option<String>,
    pub kind: String,
    pub is_new: bool,
    pub average_rating: Option<f64>,
    pub poster_image_url: Option<String>,
    pub wide_image_url: Option<String>,
    pub episode_count: Option<i32>,
    pub season_count: i32,
    pub launch_year: Option<i32>,
    pub is_simulcast: bool,
    pub tenant_categories: Vec<String>,
}

fn crunchyroll_link(media: &Media) -> Option<(String, Option<String>)> {
    media.external_links.iter().find_map(|l| {
        let is_cr = l
            .site
            .as_deref()
            .map(|s| s.eq_ignore_ascii_case("crunchyroll"))
            .unwrap_or(false);
        if is_cr {
            l.url.as_deref().and_then(parse_crunchyroll_url)
        } else {
            None
        }
    })
}

pub fn rows_from_media(entries: &[(Season, i32, Media)]) -> Vec<AnimeRow> {
    let mut grouped: HashMap<String, Vec<(&(Season, i32, Media), Option<String>)>> = HashMap::new();
    for entry in entries {
        if entry.2.is_adult.unwrap_or(false) {
            continue;
        }
        if let Some((id, slug)) = crunchyroll_link(&entry.2) {
            grouped.entry(id).or_default().push((entry, slug));
        }
    }

    let mut rows: Vec<AnimeRow> = grouped
        .into_iter()
        .filter_map(|(id, mut list)| {
            list.sort_by_key(|((season, year, media), _)| {
                (media.season_year.unwrap_or(*year), *season, media.id)
            });
            list.dedup_by_key(|((_, _, media), _)| media.id);
            let ((_, first_year, first), slug) = list.first()?;
            let ((_, _, latest), _) = list.last()?;
            let title = first
                .title
                .english
                .clone()
                .filter(|t| !t.trim().is_empty())
                .or_else(|| first.title.romaji.clone())?;
            let airing = list.iter().any(|((_, _, m), _)| {
                matches!(
                    m.status.as_deref(),
                    Some("RELEASING") | Some("NOT_YET_RELEASED")
                )
            });
            let kind = match first.format.as_deref() {
                Some("MOVIE") => "movie",
                _ => "series",
            };
            let mut genres: Vec<String> = Vec::new();
            for ((_, _, m), _) in &list {
                for g in &m.genres {
                    if !genres.contains(g) {
                        genres.push(g.clone());
                    }
                }
            }
            Some(AnimeRow {
                id,
                external_id: format!("anilist:{}", first.id),
                slug_title: slug.clone(),
                title: title.trim().to_string(),
                description: first
                    .description
                    .as_deref()
                    .map(clean_description)
                    .filter(|d| !d.is_empty()),
                kind: kind.to_string(),
                is_new: airing,
                average_rating: latest
                    .average_score
                    .or(first.average_score)
                    .map(|s| (s as f64 / 20.0 * 10.0).round() / 10.0),
                poster_image_url: first
                    .cover_image
                    .as_ref()
                    .and_then(|c| c.extra_large.clone().or_else(|| c.large.clone())),
                wide_image_url: first
                    .banner_image
                    .clone()
                    .or_else(|| latest.banner_image.clone()),
                episode_count: {
                    let total: i32 = list.iter().filter_map(|((_, _, m), _)| m.episodes).sum();
                    (total > 0).then_some(total)
                },
                season_count: list.len() as i32,
                launch_year: first.season_year.or(Some(*first_year)),
                is_simulcast: airing,
                tenant_categories: genres,
            })
        })
        .collect();
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    rows
}

async fn fetch_page(client: &Client, season: Season, year: i32, page: i32) -> anyhow::Result<Page> {
    let body = json!({
        "query": SEASON_QUERY,
        "variables": { "season": season.as_anilist(), "year": year, "page": page, "perPage": PER_PAGE }
    });

    let mut attempt = 0;
    loop {
        attempt += 1;
        let response = client
            .post(ANILIST_URL)
            .header("Accept", "application/json")
            .json(&body)
            .send()
            .await;

        let retry_after = match response {
            Ok(resp) if resp.status().is_success() => {
                let parsed: GraphQlResponse = resp.json().await?;
                if let Some(errors) = parsed.errors.filter(|e| !e.is_empty()) {
                    anyhow::bail!("AniList returned errors: {:?}", errors);
                }
                return parsed
                    .data
                    .map(|d| d.page)
                    .ok_or_else(|| anyhow::anyhow!("AniList response had no data"));
            }
            Ok(resp)
                if resp.status() == StatusCode::TOO_MANY_REQUESTS
                    || resp.status().is_server_error() =>
            {
                resp.headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .map(Duration::from_secs)
                    .unwrap_or(Duration::from_secs(30 * attempt as u64))
            }
            Ok(resp) => anyhow::bail!("AniList request failed with status {}", resp.status()),
            Err(e) if attempt < MAX_RETRIES => {
                warn!("AniList request error (attempt {}): {}", attempt, e);
                Duration::from_secs(10 * attempt as u64)
            }
            Err(e) => return Err(e.into()),
        };

        if attempt >= MAX_RETRIES {
            anyhow::bail!("AniList kept rate limiting after {} attempts", attempt);
        }
        warn!(
            "AniList throttled {:?} {} page {}, retrying in {:?}",
            season, year, page, retry_after
        );
        tokio::time::sleep(retry_after).await;
    }
}

async fn fetch_season(client: &Client, season: Season, year: i32) -> anyhow::Result<Vec<Media>> {
    let mut media = Vec::new();
    let mut page = 1;
    loop {
        let result = fetch_page(client, season, year, page).await?;
        media.extend(result.media);
        tokio::time::sleep(REQUEST_SPACING).await;
        if !result.page_info.has_next_page || page >= 40 {
            break;
        }
        page += 1;
    }
    Ok(media)
}

const UPSERT_SQL: &str = r#"
INSERT INTO crunchyroll_channels (
  id, external_id, slug_title, title, description, last_public, type, channel_id, new,
  average_rating, poster_image_url, wide_image_url, episode_count, season_count,
  launch_year, is_subbed, is_mature, is_simulcast, tenant_categories
) VALUES ($1, $2, $3, $4, $5, NOW(), $6, 'crunchyroll', $7, $8, $9, $10, $11, $12, $13, TRUE, FALSE, $14, $15)
ON CONFLICT (id) DO UPDATE SET
  slug_title = COALESCE(crunchyroll_channels.slug_title, EXCLUDED.slug_title),
  title = COALESCE(crunchyroll_channels.title, EXCLUDED.title),
  description = COALESCE(crunchyroll_channels.description, EXCLUDED.description),
  poster_image_url = COALESCE(crunchyroll_channels.poster_image_url, EXCLUDED.poster_image_url),
  wide_image_url = COALESCE(crunchyroll_channels.wide_image_url, EXCLUDED.wide_image_url),
  launch_year = COALESCE(crunchyroll_channels.launch_year, EXCLUDED.launch_year),
  tenant_categories = COALESCE(crunchyroll_channels.tenant_categories, EXCLUDED.tenant_categories),
  type = COALESCE(crunchyroll_channels.type, EXCLUDED.type),
  channel_id = COALESCE(crunchyroll_channels.channel_id, EXCLUDED.channel_id),
  average_rating = CASE WHEN crunchyroll_channels.external_id LIKE 'anilist:%'
    THEN COALESCE(EXCLUDED.average_rating, crunchyroll_channels.average_rating)
    ELSE COALESCE(NULLIF(crunchyroll_channels.average_rating, 0), EXCLUDED.average_rating) END,
  episode_count = CASE WHEN crunchyroll_channels.external_id LIKE 'anilist:%'
    THEN GREATEST(crunchyroll_channels.episode_count, EXCLUDED.episode_count)
    ELSE COALESCE(crunchyroll_channels.episode_count, EXCLUDED.episode_count) END,
  season_count = CASE WHEN crunchyroll_channels.external_id LIKE 'anilist:%'
    THEN GREATEST(crunchyroll_channels.season_count, EXCLUDED.season_count)
    ELSE COALESCE(crunchyroll_channels.season_count, EXCLUDED.season_count) END,
  new = CASE WHEN crunchyroll_channels.external_id LIKE 'anilist:%'
    THEN EXCLUDED.new ELSE crunchyroll_channels.new END,
  is_simulcast = CASE WHEN crunchyroll_channels.external_id LIKE 'anilist:%'
    THEN EXCLUDED.is_simulcast ELSE COALESCE(crunchyroll_channels.is_simulcast, EXCLUDED.is_simulcast) END,
  last_public = CASE WHEN EXCLUDED.is_simulcast
    THEN NOW() ELSE crunchyroll_channels.last_public END
RETURNING (xmax = 0) AS inserted
"#;

#[derive(Debug, Default, Serialize)]
pub struct ImportReport {
    pub seasons: Vec<String>,
    pub failed_seasons: Vec<String>,
    pub fetched: usize,
    pub with_crunchyroll: usize,
    pub inserted: usize,
    pub updated: usize,
}

pub async fn upsert_rows(db: &PgPool, rows: &[AnimeRow]) -> anyhow::Result<(usize, usize)> {
    let mut inserted = 0;
    let mut updated = 0;
    let mut tx = db.begin().await?;
    for row in rows {
        let was_inserted: bool = sqlx::query_scalar(UPSERT_SQL)
            .bind(&row.id)
            .bind(&row.external_id)
            .bind(&row.slug_title)
            .bind(&row.title)
            .bind(&row.description)
            .bind(&row.kind)
            .bind(row.is_new)
            .bind(row.average_rating)
            .bind(&row.poster_image_url)
            .bind(&row.wide_image_url)
            .bind(row.episode_count)
            .bind(row.season_count)
            .bind(row.launch_year)
            .bind(row.is_simulcast)
            .bind(&row.tenant_categories)
            .fetch_one(&mut *tx)
            .await?;
        if was_inserted {
            inserted += 1;
        } else {
            updated += 1;
        }
    }
    tx.commit().await?;
    Ok((inserted, updated))
}

pub async fn run_import(
    db: &PgPool,
    client: &Client,
    from_year: i32,
) -> anyhow::Result<ImportReport> {
    let mut report = ImportReport::default();
    let mut entries = Vec::new();
    for (season, year) in seasons_to_import(from_year, Utc::now()) {
        let label = format!("{} {}", season.as_anilist(), year);
        match fetch_season(client, season, year).await {
            Ok(media) => {
                info!("AniList {}: {} titles", label, media.len());
                report.fetched += media.len();
                entries.extend(media.into_iter().map(|m| (season, year, m)));
                report.seasons.push(label);
            }
            Err(e) => {
                error!("AniList {} failed: {:?}", label, e);
                report.failed_seasons.push(label);
            }
        }
    }

    let rows = rows_from_media(&entries);
    report.with_crunchyroll = rows.len();
    let (inserted, updated) = upsert_rows(db, &rows).await?;
    report.inserted = inserted;
    report.updated = updated;
    Ok(report)
}

/// A good run waits a week. A partial or failed one waits a day: a season
/// AniList keeps failing used to make the import rerun every hour, since
/// only an "ok" run counted.
async fn is_due(db: &PgPool) -> anyhow::Result<bool> {
    let last: Option<(String, Option<DateTime<Utc>>, Option<DateTime<Utc>>)> = sqlx::query_as(
        "SELECT last_status, last_started_at, last_finished_at FROM job_runs WHERE name = $1",
    )
    .bind(JOB_NAME)
    .fetch_optional(db)
    .await?;
    let Some((status, started, finished)) = last else {
        return Ok(true);
    };
    let (since, wait) = match status.as_str() {
        "ok" => (finished, RUN_EVERY),
        // "running" here is a run that died without finishing (the advisory
        // lock already keeps two from overlapping).
        _ => (finished.max(started), RETRY_AFTER_FAILURE),
    };
    Ok(since.is_none_or(|t| Utc::now() - t >= wait))
}

async fn run_if_due(db: &PgPool, client: &Client, from_year: i32) -> anyhow::Result<()> {
    let mut conn = db.acquire().await?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(ADVISORY_LOCK_KEY)
        .fetch_one(&mut *conn)
        .await?;
    if !locked {
        return Ok(());
    }

    let outcome = async {
        if !is_due(db).await? {
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO job_runs (name, last_started_at, last_status) VALUES ($1, NOW(), 'running')
             ON CONFLICT (name) DO UPDATE SET last_started_at = NOW(), last_status = 'running'",
        )
        .bind(JOB_NAME)
        .execute(db)
        .await?;

        let result = run_import(db, client, from_year).await;
        let (status, report) = match &result {
            Ok(r) if r.failed_seasons.is_empty() => ("ok", serde_json::to_value(r)?),
            Ok(r) => ("partial", serde_json::to_value(r)?),
            Err(e) => ("error", json!({ "error": e.to_string() })),
        };
        sqlx::query(
            "UPDATE job_runs SET last_finished_at = NOW(), last_status = $2, last_report = $3 WHERE name = $1",
        )
        .bind(JOB_NAME)
        .bind(status)
        .bind(&report)
        .execute(db)
        .await?;
        info!("Anime import finished ({}): {}", status, report);
        result.map(|_| ())
    }
    .await;

    let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(ADVISORY_LOCK_KEY)
        .execute(&mut *conn)
        .await;
    outcome
}

pub fn spawn_scheduler(db: PgPool, client: Client) {
    let enabled = std::env::var("ANIME_IMPORT_ENABLED")
        .map(|v| {
            !matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no" | "off"
            )
        })
        .unwrap_or(true);
    if !enabled {
        info!("Anime import scheduler disabled");
        return;
    }
    let from_year = std::env::var("ANIME_IMPORT_FROM_YEAR")
        .ok()
        .and_then(|v| v.trim().parse::<i32>().ok())
        .unwrap_or(2025);

    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(120)).await;
        loop {
            if let Err(e) = run_if_due(&db, &client, from_year).await {
                error!("Anime import run failed: {:?}", e);
            }
            tokio::time::sleep(CHECK_EVERY).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn media(id: i64, year: i32, title: &str, url: Option<&str>) -> Media {
        Media {
            id,
            format: Some("TV".into()),
            status: Some("FINISHED".into()),
            episodes: Some(12),
            season_year: Some(year),
            is_adult: Some(false),
            average_score: Some(82),
            genres: vec!["Action".into()],
            description: Some("A story.<br><br>(Source: Crunchyroll)".into()),
            title: Title {
                romaji: Some(format!("{} romaji", title)),
                english: Some(title.into()),
            },
            cover_image: Some(CoverImage {
                extra_large: Some(format!("https://img/{}.jpg", id)),
                large: None,
            }),
            banner_image: None,
            external_links: url
                .map(|u| {
                    vec![ExternalLink {
                        site: Some("Crunchyroll".into()),
                        url: Some(u.into()),
                    }]
                })
                .unwrap_or_default(),
        }
    }

    #[test]
    fn maps_months_to_anilist_seasons() {
        let at = |y, m| Utc.with_ymd_and_hms(y, m, 15, 0, 0, 0).unwrap();
        assert_eq!(current_season(at(2026, 1)), (Season::Winter, 2026));
        assert_eq!(current_season(at(2026, 4)), (Season::Spring, 2026));
        assert_eq!(current_season(at(2026, 7)), (Season::Summer, 2026));
        assert_eq!(current_season(at(2026, 10)), (Season::Fall, 2026));
        assert_eq!(current_season(at(2026, 12)), (Season::Winter, 2027));
    }

    #[test]
    fn lists_every_season_up_to_the_current_one() {
        let now = Utc.with_ymd_and_hms(2026, 4, 1, 0, 0, 0).unwrap();
        let seasons = seasons_to_import(2025, now);
        assert_eq!(seasons.first(), Some(&(Season::Winter, 2025)));
        assert_eq!(seasons.last(), Some(&(Season::Spring, 2026)));
        assert_eq!(seasons.len(), 6);
    }

    #[test]
    fn parses_crunchyroll_series_urls() {
        assert_eq!(
            parse_crunchyroll_url("https://www.crunchyroll.com/series/GXJHM3PK5/trigun-stampede"),
            Some(("GXJHM3PK5".into(), Some("trigun-stampede".into())))
        );
        assert_eq!(
            parse_crunchyroll_url("https://www.crunchyroll.com/pt-br/series/gt00365589"),
            Some(("GT00365589".into(), None))
        );
        assert_eq!(
            parse_crunchyroll_url("https://www.crunchyroll.com/trigun"),
            None
        );
        assert_eq!(
            parse_crunchyroll_url("https://www.netflix.com/series/GXJHM3PK5"),
            None
        );
    }

    #[test]
    fn cleans_anilist_descriptions() {
        assert_eq!(
            clean_description(
                "Line one<br>\n<i>Line</i> two &amp; more<br><br>(Source: Crunchyroll)"
            ),
            "Line one\n\nLine two & more"
        );
    }

    #[test]
    fn merges_seasons_of_the_same_crunchyroll_series() {
        let url = "https://www.crunchyroll.com/series/GXJHM3PK5/trigun-stampede";
        let entries = vec![
            (
                Season::Winter,
                2026,
                media(2, 2026, "TRIGUN STARGAZE", Some(url)),
            ),
            (
                Season::Winter,
                2025,
                media(1, 2025, "TRIGUN STAMPEDE", Some(url)),
            ),
            (Season::Winter, 2026, media(3, 2026, "No Crunchyroll", None)),
        ];
        let rows = rows_from_media(&entries);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.id, "GXJHM3PK5");
        assert_eq!(row.title, "TRIGUN STAMPEDE");
        assert_eq!(row.external_id, "anilist:1");
        assert_eq!(row.launch_year, Some(2025));
        assert_eq!(row.season_count, 2);
        assert_eq!(row.episode_count, Some(24));
        assert_eq!(row.average_rating, Some(4.1));
        assert_eq!(row.description.as_deref(), Some("A story."));
        assert!(!row.is_simulcast);
    }

    #[tokio::test]
    #[ignore = "needs ANIME_IMPORT_TEST_DATABASE_URL and network access to AniList"]
    async fn imports_a_real_season_idempotently() {
        let url = std::env::var("ANIME_IMPORT_TEST_DATABASE_URL")
            .expect("ANIME_IMPORT_TEST_DATABASE_URL");
        let db = PgPool::connect(&url).await.unwrap();
        let client = Client::new();
        let media = fetch_season(&client, Season::Winter, 2026).await.unwrap();
        let entries: Vec<_> = media
            .into_iter()
            .map(|m| (Season::Winter, 2026, m))
            .collect();
        let rows = rows_from_media(&entries);
        assert!(!rows.is_empty());

        let (inserted, updated) = upsert_rows(&db, &rows).await.unwrap();
        let (inserted_again, updated_again) = upsert_rows(&db, &rows).await.unwrap();
        println!(
            "rows={} first=({inserted},{updated}) second=({inserted_again},{updated_again})",
            rows.len()
        );
        assert_eq!(inserted + updated, rows.len());
        assert_eq!(inserted_again, 0);
        assert_eq!(updated_again, rows.len());
    }

    #[tokio::test]
    #[ignore = "needs ANIME_IMPORT_TEST_DATABASE_URL and network access to AniList"]
    async fn scheduler_records_runs_and_waits_a_week() {
        let url = std::env::var("ANIME_IMPORT_TEST_DATABASE_URL")
            .expect("ANIME_IMPORT_TEST_DATABASE_URL");
        let db = PgPool::connect(&url).await.unwrap();
        let client = Client::new();
        let (_, current_year) = current_season(Utc::now());
        sqlx::query("DELETE FROM job_runs WHERE name = $1")
            .bind(JOB_NAME)
            .execute(&db)
            .await
            .unwrap();

        run_if_due(&db, &client, current_year).await.unwrap();
        let (status, first_finished): (String, DateTime<Utc>) =
            sqlx::query_as("SELECT last_status, last_finished_at FROM job_runs WHERE name = $1")
                .bind(JOB_NAME)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(status, "ok");

        run_if_due(&db, &client, current_year).await.unwrap();
        let second_finished: DateTime<Utc> =
            sqlx::query_scalar("SELECT last_finished_at FROM job_runs WHERE name = $1")
                .bind(JOB_NAME)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(first_finished, second_finished);
    }

    #[tokio::test]
    async fn failed_runs_back_off_instead_of_retrying_hourly() {
        let db = crate::test_db!();
        let p = &db.pool;
        let set = |status: &'static str, hours_ago: i32| async move {
            sqlx::query(
                "INSERT INTO job_runs (name, last_started_at, last_finished_at, last_status)
                 VALUES ($1, NOW() - make_interval(hours => $2), NOW() - make_interval(hours => $2), $3)
                 ON CONFLICT (name) DO UPDATE SET last_started_at = EXCLUDED.last_started_at,
                     last_finished_at = EXCLUDED.last_finished_at, last_status = EXCLUDED.last_status",
            )
            .bind(JOB_NAME)
            .bind(hours_ago)
            .bind(status)
            .execute(p)
            .await
            .unwrap();
        };
        assert!(is_due(p).await.unwrap(), "never ran");
        for (status, hours_ago, due) in [
            ("ok", 2, false),
            ("ok", 24 * 8, true),
            ("partial", 2, false),
            ("partial", 25, true),
            ("error", 2, false),
            ("error", 25, true),
        ] {
            set(status, hours_ago).await;
            assert_eq!(is_due(p).await.unwrap(), due, "{status} {hours_ago}h ago");
        }
    }

    #[test]
    fn skips_adult_titles() {
        let mut adult = media(
            9,
            2026,
            "Adult",
            Some("https://www.crunchyroll.com/series/GABCDEF12/x"),
        );
        adult.is_adult = Some(true);
        assert!(rows_from_media(&[(Season::Winter, 2026, adult)]).is_empty());
    }
}
