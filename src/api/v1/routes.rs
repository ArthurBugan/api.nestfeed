//! V1 API route definitions
//!
//! This module contains all the route definitions for API version 1,
//! maintaining backward compatibility with existing clients.

use axum::{
    middleware,
    routing::{delete, get, patch, post},
    Router,
};

use crate::api::v1::channel::save_youtube_channels;
use crate::{
    api::{common::middleware::auth_middleware, v1::user::update_password},
    InnerState,
};

use crate::api::v1::auth::{check_google_session, disconnect_google, me};
use crate::api::v1::discord_auth::{check_discord_session, disconnect_discord};

/// Creates V1 API routes (existing routes for backward compatibility)
#[tracing::instrument(name = "create_v1_routes", skip(state))]
pub fn create_v1_routes(state: InnerState) -> Router<InnerState> {
    Router::new()
        // YouTube integration routes
        .route("/youtube-channels", post(save_youtube_channels))
        // OAuth routes
        .route("/auth/check-google-session", get(check_google_session))
        .route("/auth/disconnect-google", delete(disconnect_google))
        // New Discord OAuth routes
        .route("/auth/check-discord-session", get(check_discord_session))
        .route("/auth/disconnect-discord", delete(disconnect_discord))
        // The mobile app sends POST, the web app PATCH.
        .route(
            "/auth/update_password",
            patch(update_password).post(update_password),
        )
        .route("/me", get(me))
        .layer(middleware::from_fn(auth_middleware))
        .with_state(state)
}
