use anyhow::Result;
use axum::extract::State;
use axum::Json;
use rand::distr::Alphanumeric;
use rand::*;
use sqlx::{Executor, Postgres, Transaction};
use tower_cookies::Cookies;
use std::collections::HashMap;

use crate::api::common::ApiResponse;
use crate::api::common::utils::setup_auth_cookie;
use crate::api::v1::login::generate_token;
use crate::api::v1::user::{create_user, User};
use crate::InnerState;
use crate::errors::AppError; // Added

use crate::email::EmailClient;

#[tracing::instrument(name = "Subscribe new user", skip(inner, user), fields(user_email = %user.email))]
pub async fn subscribe(
    State(inner): State<InnerState>,
    cookies: Cookies,
    Json(user): Json<User>,
) -> Result<Json<ApiResponse<String>>,  AppError> {
    let InnerState {
        email_client, db, ..
    } = inner;

    let mut transaction = db.begin().await?;

    let user_id = create_user(&mut transaction, user.clone()).await?;
    tracing::info!("User created with ID: {}", user_id);

    let subscription_token = generate_subscription_token();

    store_token(&mut transaction, &user_id, &subscription_token).await?;

    transaction.commit().await?;

    let _resp = send_confirmation_email(&email_client, user.clone(), &subscription_token).await?;

    let domain = std::env::var("GROUPIFY_HOST").map_err(|e| {
        tracing::error!("GROUPIFY_HOST environment variable not set: {:?}", e);
        AppError::Unexpected(anyhow::anyhow!(e).context("GROUPIFY_HOST env var not set"))
    })?;

    let access_token = generate_token(&user.email, &user_id)?;
    setup_auth_cookie(&access_token, &domain, &cookies);    
    Ok(Json(ApiResponse::success("Subscription process completed successfully".to_owned())))
}

#[tracing::instrument(name = "Generate subscription token")]
pub fn generate_subscription_token() -> String {
    let mut rng = rand::rng();
    
    std::iter::repeat_with(|| rng.sample(Alphanumeric))
        .map(char::from)
        .take(56)
        .collect()
}

#[tracing::instrument(
    name = "Send a confirmation email to a new subscriber",
    skip(email_client, user, subscription_token),
    fields(user_email = %user.email, subscription_token_length = subscription_token.len())
)]
pub async fn send_confirmation_email(
    email_client: &EmailClient,
    user: User,
    subscription_token: &str,
) -> Result<reqwest::Response, AppError> {
    
    let confirmation_link = format!(
        "{}/subscriptions/confirm/{}",
        String::from("https://nestfeed.app"),
        subscription_token
    );

    let template_id = 2;

    let mut template_model = HashMap::new();
    template_model.insert("product_name".to_owned(), "Groupify".to_owned());
    template_model.insert("action_url".to_owned(), confirmation_link);
    template_model.insert("support_email".to_owned(), "admin@nestfeed.app".to_owned());
    template_model.insert(
        "login_url".to_owned(),
        "https://nestfeed.app/login".to_owned(),
    );

    let resp = email_client
        .send_email(&user.email, template_model, template_id)
        .await?;

    Ok(resp)
}

#[tracing::instrument(
    name = "Store subscription token in the database",
    skip(subscription_token, transaction, subscriber_id),
    fields(subscriber_id = %subscriber_id, subscription_token_length = subscription_token.len())
)]
pub async fn store_token(
    transaction: &mut Transaction<'_, Postgres>,
    subscriber_id: &str,
    subscription_token: &str,
) -> Result<(), AppError> {
    
    let query = sqlx::query_as::<_, User>(r#" UPDATE users SET confirmation_token = $1, updated_at = CURRENT_TIMESTAMP, confirmation_sent_at = CURRENT_TIMESTAMP WHERE id = $2"#)
        .bind(subscription_token)
        .bind(subscriber_id);

    transaction.execute(query).await?;
    Ok(())
}
