mod authentication;
mod db;
mod email;
mod errors;

mod api;
mod system;

#[cfg(test)]
mod test_support;

use crate::api::v1::routes::create_v1_routes;
use crate::api::v2::create_v2_router;
use crate::api::v3::create_v3_router;
use crate::email::EmailClient;

use crate::db::init_db;

use crate::api::common::metrics::http_metrics;
use crate::api::common::tracing::{
    make_custom_span, on_custom_failure, on_custom_request, on_custom_response, CompactFields,
};
use crate::system::create_system_router;

use anyhow::Result;
use axum::http::header::CONTENT_TYPE;
use axum::http::HeaderName;
use axum::http::Method;
use axum::Router;
use sea_orm::{DatabaseConnection, SqlxPostgresConnector};
use sqlx::PgPool;
use std::error::Error;
use tower::ServiceBuilder;
use tower_cookies::CookieManagerLayer;
use tower_http::cors::CorsLayer;

use std::io::IsTerminal as _;
use tower_http::trace::TraceLayer;
use tracing_subscriber::EnvFilter;

use tower_http::request_id::{MakeRequestUuid, PropagateRequestIdLayer, SetRequestIdLayer};
use tracing_otel_extra::{
    get_resource, init_logger_provider, init_meter_provider, init_tracing_subscriber,
};

use crate::api::common::cache::RedisCache;
use deadpool_redis::{Config as RedisConfig, Runtime};
use opentelemetry::global;
use opentelemetry::KeyValue;
use opentelemetry_otlp::SpanExporter;
use opentelemetry_sdk::trace::{RandomIdGenerator, Sampler, SdkTracerProvider};

use crate::api::v1::oauth::{
    build_apple_oauth_client, build_discord_oauth_client, build_google_oauth_client, OAuthClients,
};

#[derive(Clone, Debug)]
struct InnerState {
    pub db: PgPool,
    pub sea_db: DatabaseConnection,
    pub email_client: EmailClient,
    pub oauth_clients: OAuthClients,
    pub redis_cache: RedisCache,
    /// One shared reqwest client for all outbound HTTP. Reusing it keeps
    /// connection pools alive across requests (no repeat DNS/TLS handshakes)
    /// — building a client per handler call silently disables keep-alive.
    pub http_client: reqwest::Client,
}

fn otlp_env_var(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn traces_endpoint_from_env() -> Option<String> {
    let http = traces_protocol_from_env().starts_with("http");
    if let Some(endpoint) = otlp_env_var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        .or_else(|| otlp_env_var("OTEL_EXPORTER_OTLP_ENDPOINT"))
    {
        // Per the OTLP spec these vars may be a base URL without the signal
        // path; OTLP/HTTP clients are expected to append /v1/traces. gRPC
        // clients use the bare host:port and ignore any path.
        return Some(with_traces_path(&endpoint, http));
    }
    // Derive from other signals: remap their /v1/<signal> path to /v1/traces
    otlp_env_var("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
        .or_else(|| otlp_env_var("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"))
        .map(|endpoint| match endpoint.rsplit_once("/v1/") {
            Some((base, _)) => format!("{}/v1/traces", base.trim_end_matches('/')),
            None => with_traces_path(&endpoint, http),
        })
}

fn with_traces_path(endpoint: &str, http: bool) -> String {
    if !http {
        return endpoint.to_string();
    }
    if endpoint.rsplit_once("/v1/").is_some() {
        // Explicit signal path already present; honor it as-is.
        endpoint.to_string()
    } else {
        format!("{}/v1/traces", endpoint.trim_end_matches('/'))
    }
}

/// Lines held in memory for the stdout log writer before new ones are dropped.
const STDOUT_LOG_BUFFER_LINES: usize = 16_384;

/// Crates that log every frame, connection or query at DEBUG/INFO. They stay
/// at WARN unless RUST_LOG names them explicitly (e.g. `sqlx=debug`), so a
/// blanket `RUST_LOG=debug` does not flood the logs with transport noise.
const NOISY_CRATES: &[&str] = &[
    "tower_http",
    "tonic",
    "h2",
    "hyper",
    "hyper_util",
    "reqwest",
    "tower",
    "opentelemetry",
    "opentelemetry_sdk",
    "opentelemetry_otlp",
    "sqlx",
    "sea_orm",
    "tokio_postgres",
    crate::api::common::tracing::HEADERS_TARGET,
];

/// Filter directives for the subscriber: RUST_LOG if set (default `info`),
/// plus `crate=warn` for each noisy crate RUST_LOG does not mention.
fn env_filter_directives(rust_log: Option<&str>) -> String {
    let base = rust_log
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("info");
    let mentioned: Vec<&str> = base
        .split(',')
        .filter_map(|d| d.split(['=', '[']).next())
        .map(str::trim)
        .collect();
    let mut directives = base.to_string();
    for krate in NOISY_CRATES {
        if !mentioned
            .iter()
            .any(|m| m == krate || m.starts_with(&format!("{krate}::")))
        {
            directives.push(',');
            directives.push_str(krate);
            directives.push_str("=warn");
        }
    }
    directives
}

fn build_env_filter(rust_log: Option<&str>) -> EnvFilter {
    let directives = env_filter_directives(rust_log);
    EnvFilter::try_new(&directives).unwrap_or_else(|e| {
        eprintln!("invalid RUST_LOG ({e}); falling back to info");
        EnvFilter::new(env_filter_directives(None))
    })
}

fn traces_protocol_from_env() -> String {
    otlp_env_var("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")
        .or_else(|| otlp_env_var("OTEL_EXPORTER_OTLP_PROTOCOL"))
        .or_else(|| otlp_env_var("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL"))
        .or_else(|| otlp_env_var("OTEL_EXPORTER_OTLP_LOGS_PROTOCOL"))
        .unwrap_or_else(|| "grpc".to_string())
        .trim()
        .to_ascii_lowercase()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    dotenvy::dotenv().ok();
    let service_name = "api-groupify";
    let resource = get_resource(service_name, &[KeyValue::new("environment", "production")]);

    global::set_text_map_propagator(opentelemetry_sdk::propagation::TraceContextPropagator::new());

    use opentelemetry_otlp::WithExportConfig as _;

    let span_exporter_endpoint = traces_endpoint_from_env();
    let span_exporter_protocol = traces_protocol_from_env();
    let span_exporter = if span_exporter_protocol.starts_with("http") {
        if span_exporter_protocol == "http/json" {
            tracing::warn!(
                "protocol http/json is not supported by opentelemetry-otlp build features, falling back to http/protobuf"
            );
        }
        let builder = SpanExporter::builder()
            .with_http()
            .with_protocol(opentelemetry_otlp::Protocol::HttpBinary);
        let builder = match span_exporter_endpoint {
            Some(ref endpoint) => builder.with_endpoint(endpoint.clone()),
            None => builder,
        };
        builder.build()?
    } else {
        // The endpoint carries its scheme (https://), so tonic's gRPC channel
        // negotiates TLS from it automatically.
        let builder = match span_exporter_endpoint {
            Some(ref endpoint) => SpanExporter::builder()
                .with_tonic()
                .with_endpoint(endpoint.clone()),
            None => SpanExporter::builder().with_tonic(),
        };
        builder.build()?
    };
    tracing::info!(
        endpoint = span_exporter_endpoint
            .as_deref()
            .unwrap_or("default (localhost:4317)"),
        protocol = span_exporter_protocol.as_str(),
        "OTLP span exporter initialized"
    );

    let tracer_provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            1.0,
        ))))
        .with_id_generator(RandomIdGenerator::default())
        .with_resource(resource.clone())
        .with_batch_exporter(span_exporter)
        .build();
    global::set_tracer_provider(tracer_provider.clone());

    let meter_provider = init_meter_provider(&resource, 30)?;
    let env_filter = build_env_filter(std::env::var("RUST_LOG").ok().as_deref());
    let logger_provider = init_logger_provider(&resource)?;

    // Stdout logging goes through a bounded, lossy background writer. With a
    // plain `fmt::layer()` every event takes the global stdout lock inside the
    // request path: under load all tokio workers queue on that lock, and if the
    // log consumer (container log driver, pipe) stops reading, every request
    // blocks. The worker thread drains the buffer; when it is full new lines
    // are dropped instead of blocking. Keep `_stdout_guard` alive for the
    // whole of main so buffered lines are flushed on shutdown.
    let (stdout_writer, _stdout_guard) =
        tracing_appender::non_blocking::NonBlockingBuilder::default()
            .buffered_lines_limit(STDOUT_LOG_BUFFER_LINES)
            .lossy(true)
            .thread_name("stdout-log-writer")
            .finish(std::io::stdout());
    let fmt_layer = tracing_subscriber::fmt::layer()
        .fmt_fields(CompactFields)
        .with_writer(stdout_writer)
        .with_ansi(std::io::stdout().is_terminal());

    let _guard = init_tracing_subscriber(
        service_name,
        env_filter,
        vec![Box::new(fmt_layer)],
        tracer_provider.clone(),
        meter_provider,
        Some(logger_provider),
    )?;

    // One-shot self check: end a synthetic span and force a flush so a
    // misconfigured/broken traces endpoint shows up in the startup logs
    // immediately instead of silently dropping every span.
    {
        use opentelemetry::trace::{Span as _, Tracer, TracerProvider as _};
        let tracer = tracer_provider.tracer("api-groupify-selfcheck");
        let mut span = tracer
            .span_builder("otel.exporter.selfcheck")
            .with_attributes(vec![KeyValue::new("check", "startup")])
            .start(&tracer);
        span.end();
        match tracer_provider.force_flush() {
            Ok(()) => tracing::info!(
                endpoint = span_exporter_endpoint.as_deref().unwrap_or("default"),
                "trace exporter self-check: force_flush ok, spans are being exported"
            ),
            Err(e) => tracing::error!(
                endpoint = span_exporter_endpoint.as_deref().unwrap_or("default"),
                "trace exporter self-check FAILED, traces will not appear in the dashboard. error = {e}"
            ),
        }
    }

    tracing::info!("Starting Groupify API server");

    let email_client = EmailClient::new(std::env::var("EMAIL_BASE_URL")?, std::env::var("EMAIL")?);

    let db = init_db().await?;
    // SeaORM runs on the same pool, so the app holds one set of connections.
    let sea_db = SqlxPostgresConnector::from_sqlx_postgres_pool(db.clone());
    let cfg = RedisConfig::from_url(std::env::var("REDIS_URL").unwrap());
    let redis_pool = cfg.create_pool(Some(Runtime::Tokio1)).unwrap();
    let redis_cache = RedisCache { pool: redis_pool };

    let oauth_id = std::env::var("GOOGLE_OAUTH_CLIENT_ID")?;
    let oauth_secret = std::env::var("GOOGLE_OAUTH_CLIENT")?;

    let google_oauth_client = build_google_oauth_client(oauth_id.clone(), oauth_secret);
    let discord_oauth_client = build_discord_oauth_client(
        std::env::var("DISCORD_OAUTH_CLIENT_ID")?,
        std::env::var("DISCORD_OAUTH_CLIENT")?,
    );
    let apple_oauth_client = build_apple_oauth_client(
        std::env::var("APPLE_OAUTH_CLIENT_ID")?,
        std::env::var("APPLE_TEAM_ID")?,
        std::env::var("APPLE_KEY_ID")?,
        std::env::var("APPLE_PRIVATE_KEY")?,
    );

    let http_client = reqwest::Client::builder()
        .user_agent("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(15))
        .pool_max_idle_per_host(20)
        .build()?;

    crate::api::v3::services::anime_import::spawn_scheduler(db.clone(), http_client.clone());

    let app_state = InnerState {
        db,
        sea_db,
        email_client,
        http_client,
        oauth_clients: OAuthClients {
            google: google_oauth_client,
            discord: discord_oauth_client,
            apple: apple_oauth_client,
        },
        redis_cache,
    };

    let origins = [
        "chrome-extension://dmdgaegnpjnnkcbdngfgkhlehlccbija"
            .parse()
            .unwrap(),
        "chrome-extension://jbifilepodgklfkblilibnbbbncjphde"
            .parse()
            .unwrap(),
        "https://localhost".parse().unwrap(),
        "http://localhost".parse().unwrap(),
        "http://localhost:3000".parse().unwrap(),
        "https://localhost:3000".parse().unwrap(),
        "https://nestfeed.app".parse().unwrap(),
        "https://coolify.nestfeed.app".parse().unwrap(),
        "https://www.youtube.com".parse().unwrap(),
        "https://youtube.com".parse().unwrap(),
    ];

    let cors = CorsLayer::new()
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::OPTIONS,
            Method::PUT,
            Method::DELETE,
            Method::PATCH,
        ])
        .allow_headers([
            CONTENT_TYPE,
            HeaderName::from_static("x-correlation-id"),
            HeaderName::from_static("x-request-id"),
        ])
        .allow_origin(origins)
        .allow_credentials(true)
        // Let browsers reuse a preflight answer for 2 hours (Chrome's cap)
        // instead of the 5-second default. The web app's requests carry
        // x-correlation-id, so without this every API call from a far-away
        // visitor paid an extra OPTIONS round trip before the real request.
        .max_age(std::time::Duration::from_secs(2 * 60 * 60));

    tracing::info!("Building application router with versioned routes");

    let app = Router::new()
        .merge(create_system_router(app_state.clone()).with_state(app_state.clone()))
        .merge(create_v1_routes(app_state.clone()).with_state(app_state.clone()))
        .merge(create_v2_router(app_state.clone()).with_state(app_state.clone()))
        .merge(create_v3_router(app_state.clone()).with_state(app_state.clone()))
        .layer(cors)
        .layer(CookieManagerLayer::new())
        .layer(
            ServiceBuilder::new()
                .layer(SetRequestIdLayer::x_request_id(MakeRequestUuid))
                .layer(
                    TraceLayer::new_for_http()
                        .make_span_with(make_custom_span)
                        .on_request(on_custom_request)
                        .on_response(on_custom_response)
                        .on_failure(on_custom_failure),
                )
                .layer(PropagateRequestIdLayer::x_request_id()),
        )
        .layer(axum::middleware::from_fn(http_metrics));

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3010")
        .await
        .expect("Could not initialize TcpListener");

    tracing::info!(
        "Server listening on {} with versioned API routes",
        listener
            .local_addr()
            .expect("Could not convert listener address to local address")
    );

    tracing::info!("Available API versions:");
    tracing::info!("  - Legacy routes: / (for backward compatibility)");
    tracing::info!("  - V2 API: /api/v2/* (coming soon)");
    tracing::info!("  - System: /health, /metrics");

    axum::serve(listener, app)
        .await
        .expect("Could not successfully connect");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{env_filter_directives, traces_endpoint_from_env};
    use opentelemetry::global;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::trace::{InMemorySpanExporterBuilder, SdkTracerProvider};
    use std::sync::Mutex;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::Registry;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn clear_otel_env() {
        for var in [
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
            "OTEL_EXPORTER_OTLP_PROTOCOL",
            "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
            "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL",
        ] {
            unsafe {
                std::env::remove_var(var);
            }
        }
    }

    fn set_env(key: &str, value: &str) {
        unsafe {
            std::env::set_var(key, value);
        }
    }

    #[test]
    fn traces_endpoint_appends_v1_traces_for_http_without_signal_path() {
        let _g = ENV_LOCK.lock().unwrap();
        clear_otel_env();
        set_env(
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            "https://collector.example.com:4318",
        );
        set_env("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf");
        assert_eq!(
            traces_endpoint_from_env().as_deref(),
            Some("https://collector.example.com:4318/v1/traces")
        );
        clear_otel_env();
    }

    #[test]
    fn traces_endpoint_keeps_explicit_signal_path() {
        let _g = ENV_LOCK.lock().unwrap();
        clear_otel_env();
        set_env(
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            "https://collector.example.com/api/v1/traces",
        );
        assert_eq!(
            traces_endpoint_from_env().as_deref(),
            Some("https://collector.example.com/api/v1/traces")
        );
        clear_otel_env();
    }

    #[test]
    fn traces_endpoint_is_bare_for_grpc() {
        let _g = ENV_LOCK.lock().unwrap();
        clear_otel_env();
        set_env(
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "https://collector.example.com:4317",
        );
        assert_eq!(
            traces_endpoint_from_env().as_deref(),
            Some("https://collector.example.com:4317")
        );
        clear_otel_env();
    }

    #[test]
    fn traces_endpoint_remapped_from_metrics_endpoint() {
        let _g = ENV_LOCK.lock().unwrap();
        clear_otel_env();
        set_env(
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            "https://collector.example.com:4318/v1/metrics",
        );
        set_env("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf");
        assert_eq!(
            traces_endpoint_from_env().as_deref(),
            Some("https://collector.example.com:4318/v1/traces")
        );
        clear_otel_env();
    }

    #[test]
    fn traces_endpoint_none_when_nothing_configured() {
        let _g = ENV_LOCK.lock().unwrap();
        clear_otel_env();
        assert_eq!(traces_endpoint_from_env(), None);
    }

    #[test]
    fn env_filter_defaults_to_info_with_quiet_transport_crates() {
        let d = env_filter_directives(None);
        assert!(d.starts_with("info,"));
        assert!(d.contains("tower_http=warn"));
        assert!(d.contains("sqlx=warn"));
        assert_eq!(env_filter_directives(Some("  ")), d);
    }

    #[test]
    fn env_filter_keeps_rust_log_and_quiets_unnamed_noisy_crates() {
        let d = env_filter_directives(Some("debug"));
        assert!(d.starts_with("debug,"));
        assert!(d.contains("hyper=warn"));
        assert!(d.contains("tonic=warn"));
    }

    #[test]
    fn env_filter_respects_explicitly_named_crates() {
        let d = env_filter_directives(Some("info,sqlx=debug,tower_http::trace=trace"));
        assert!(!d.contains("sqlx=warn"));
        assert!(!d.contains("tower_http=warn"));
        assert!(d.contains("h2=warn"));
        super::build_env_filter(Some(&d));
    }

    #[tokio::test]
    async fn exports_trace_spans() {
        let exporter = InMemorySpanExporterBuilder::new().build();
        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter.clone())
            .build();
        global::set_tracer_provider(provider.clone());

        let subscriber = Registry::default().with(
            tracing_otel_extra::otel::tracing_opentelemetry::OpenTelemetryLayer::new(
                provider.tracer("api-groupify"),
            ),
        );

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("http_request", method = "GET", uri = "/api/v1/test");
            let _guard = span.enter();
            tracing::info!(status = 200, "request complete");
        });

        provider.force_flush().unwrap();

        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "http_request");
    }
}
