use crate::api::common::middleware::AuthUser;
use crate::{
    api::common::ApiResponse,
    api::v3::entities::{subscription_plans, subscription_plans_users, users},
    errors::AppError,
    InnerState,
};
use axum::{body::Bytes, extract::State, http::HeaderMap, Json};
use base64::Engine as _;
use chrono::Utc;
use hmac::{Hmac, Mac};
use sea_orm::QueryOrder;
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set, TransactionTrait};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::HashMap;
use tracing::{error, info};

#[derive(Debug, Deserialize, Serialize)]
pub struct CreateCheckoutSessionRequest {
    pub plan_name: String,
    #[serde(default)]
    pub customer_name: Option<String>,
    #[serde(default)]
    pub billing_address: Option<BillingAddress>,
    #[serde(default)]
    pub billing_currency: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BillingAddress {
    pub country: String,
    #[serde(default)]
    pub city: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub street: Option<String>,
    #[serde(default)]
    pub zipcode: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
pub struct CheckoutSessionResponse {
    pub session_id: String,
    pub checkout_url: String,
    pub client_secret: Option<String>,
}

// Dodo webhook types
#[derive(Debug, Deserialize, Serialize)]
pub struct DodoCustomer {
    pub customer_id: String,
    pub email: String,
    pub name: String,
    #[serde(default)]
    pub metadata: Option<HashMap<String, serde_json::Value>>,
    #[serde(default)]
    pub phone_number: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DodoSubscriptionData {
    pub subscription_id: String,
    pub status: String,
    pub created_at: String,
    #[serde(default)]
    pub expires_at: Option<String>,
    pub next_billing_date: String,
    pub product_id: String,
    pub quantity: i32,
    pub customer: DodoCustomer,
    #[serde(default)]
    pub metadata: Option<HashMap<String, serde_json::Value>>,
    #[serde(default)]
    pub custom_field_responses: Option<HashMap<String, serde_json::Value>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DodoWebhookPayload {
    #[serde(rename = "type")]
    pub event_type: String,
    #[serde(default)]
    pub business_id: Option<String>,
    pub data: DodoSubscriptionData,
    pub timestamp: String,
}

/// Create a Dodo checkout session for subscription plans
/// Dodo Payments API access: one place for the key, environment and base
/// URL. The base URL is `DODO_URL` when set, else derived from
/// `DODO_ENVIRONMENT` (`live_mode` or test).
pub(crate) struct DodoClient<'a> {
    http: &'a reqwest::Client,
    pub base_url: String,
    api_key: String,
    environment: String,
}

impl<'a> DodoClient<'a> {
    pub fn from_env(http: &'a reqwest::Client) -> Result<Self, AppError> {
        let api_key = std::env::var("DODO_API_KEY")
            .ok()
            .filter(|k| !k.is_empty())
            .ok_or_else(|| AppError::Unexpected(anyhow::anyhow!("DODO_API_KEY is not set")))?;
        let environment =
            std::env::var("DODO_ENVIRONMENT").unwrap_or_else(|_| "test_mode".to_string());
        let base_url = std::env::var("DODO_URL")
            .ok()
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| match environment.as_str() {
                "live_mode" => "https://live.dodopayments.com".to_string(),
                _ => "https://test.dodopayments.com".to_string(),
            });
        Ok(Self {
            http,
            base_url,
            api_key,
            environment,
        })
    }

    pub fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, format!("{}{}", self.base_url, path))
            .bearer_auth(&self.api_key)
            .header("Dodo-Environment", &self.environment)
    }
}

#[tracing::instrument(name = "Create Dodo checkout session", skip_all)]
pub async fn create_checkout_session(
    AuthUser { user_id, .. }: AuthUser,
    headers: HeaderMap,
    State(inner): State<InnerState>,
    Json(payload): Json<CreateCheckoutSessionRequest>,
) -> Result<Json<ApiResponse<CheckoutSessionResponse>>, AppError> {
    let is_mobile = headers
        .get("user-agent")
        .and_then(|v| v.to_str().ok())
        .map(|ua| {
            let ua_lower = ua.to_lowercase();
            ua_lower.contains("mobile")
                || ua_lower.contains("android")
                || ua_lower.contains("iphone")
                || ua_lower.contains("ipad")
                || ua_lower.contains("ipod")
                || ua_lower.contains("nestfeed")
        })
        .unwrap_or(false);

    if is_mobile {
        info!("Mobile client detected, setting confirm=true");
    } else {
        info!("Desktop client detected, not setting confirm=true");
    }

    // Determine product ID based on plan name
    let product_id = match payload.plan_name.as_str() {
        "Basic" => "pdt_0NbiyF78XxSPn9p43kVNX",
        "Pro" => "pdt_0NbiyEerr9uUphnRBJ3ph",
        _ => {
            error!("Unknown plan name: {}", payload.plan_name);
            return Err(AppError::BadRequest(format!(
                "Unknown plan: {}",
                payload.plan_name
            )));
        }
    };

    let client = inner.http_client;
    let mut request_body = serde_json::json!({
        "product_cart": [{
            "product_id": product_id,
            "quantity": 1
        }],
        "metadata": {
            "user_id": user_id,
            "plan_name": payload.plan_name
        }
    });

    if let Some(currency) = &payload.billing_currency {
        request_body["billing_currency"] = serde_json::json!(currency);
    }
    if is_mobile {
        info!("Mobile client detected, setting confirm=true and adding customer details");

        let user = users::Entity::find_by_id(&user_id)
            .one(&inner.sea_db)
            .await
            .map_err(|e| {
                error!("Failed to look up user {}: {}", user_id, e);
                AppError::BadRequest("Failed to look up user".to_string())
            })?
            .ok_or_else(|| {
                error!("User {} not found", user_id);
                AppError::BadRequest("User not found".to_string())
            })?;

        request_body["confirm"] = serde_json::json!(true);

        let existing_customer = subscription_plans_users::Entity::find()
            .filter(subscription_plans_users::Column::UserId.eq(&user_id))
            .filter(subscription_plans_users::Column::ExternalCustomerId.is_not_null())
            .one(&inner.sea_db)
            .await
            .map_err(|e| {
                error!(
                    "Failed to look up existing subscription for user {}: {}",
                    user_id, e
                );
                AppError::BadRequest("Failed to look up subscription".to_string())
            })?;

        if let Some(sub) = existing_customer {
            if let Some(ref customer_id) = sub.external_customer_id {
                request_body["customer"] = serde_json::json!({
                    "customer_id": customer_id,
                    "email": user.email,
                });
            }
        } else {
            let name = payload
                .customer_name
                .clone()
                .or_else(|| user.display_name.clone())
                .unwrap_or_else(|| "User Name".to_string());

            request_body["customer"] = serde_json::json!({
                "email": user.email,
                "name": name,
            });
        }

        if let Some(address) = &payload.billing_address {
            request_body["billing_address"] = serde_json::json!(address);
            request_body["minimal_address"] = serde_json::json!(true);
        }
    }

    let dodo = DodoClient::from_env(&client)?;
    let checkout_url =
        std::env::var("DODO_CHECKOUT").unwrap_or_else(|_| format!("{}/checkouts", dodo.base_url));

    let response = dodo
        .request(reqwest::Method::POST, "/checkouts")
        .json(&request_body)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to create Dodo checkout session: {}", e);
            AppError::BadRequest("Failed to create checkout session".to_string())
        })?;

    let response_status = response.status();
    if !response_status.is_success() {
        let error_text = response.text().await.unwrap_or_default();
        error!("Dodo API error: {} - {}", response_status, error_text);
        return Err(AppError::BadRequest(
            "Failed to create checkout session with Dodo".to_string(),
        ));
    }

    let dodo_response: HashMap<String, serde_json::Value> = response.json().await.map_err(|e| {
        error!("Failed to parse Dodo response: {}", e);
        AppError::BadRequest("Failed to parse checkout session response".to_string())
    })?;

    let session_id = dodo_response
        .get("session_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            error!("Session ID not found in Dodo response: {:?}", dodo_response);
            AppError::BadRequest("Session ID not found in response".to_string())
        })?
        .to_string();

    let client_secret = dodo_response
        .get("client_secret")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let checkout_url = format!("{}/session/{}", checkout_url, session_id);

    Ok(Json(ApiResponse::success(CheckoutSessionResponse {
        session_id,
        checkout_url,
        client_secret,
    })))
}

/// What a Dodo event says a user should have.
struct DodoGrant<'a> {
    user_id: &'a str,
    dodo_plan: &'a str,
    subscription_id: &'a str,
    customer_id: &'a str,
    started_at: Option<chrono::DateTime<chrono::FixedOffset>>,
    /// Next billing date; payment events don't carry it.
    ends_at: Option<chrono::DateTime<chrono::FixedOffset>>,
}

fn json_str(v: Option<&serde_json::Value>) -> Option<&str> {
    v.and_then(|v| v.as_str())
}

fn db_plan_name(dodo_plan: &str) -> Result<&'static str, AppError> {
    match dodo_plan {
        "Basic" => Ok("Groupify Basic Monthly"),
        "Pro" => Ok("Groupify Pro Monthly"),
        other => Err(AppError::BadRequest(format!("Unknown plan: {other}"))),
    }
}

/// Gives the user the plan of a Dodo subscription, in one transaction.
/// Idempotent per subscription id: a repeat (a retried webhook, a renewal,
/// the payment and activation events of one purchase) updates that row; a
/// new subscription first ends the user's other active plans.
async fn grant_subscription(
    db: &sea_orm::DatabaseConnection,
    grant: DodoGrant<'_>,
) -> Result<(), AppError> {
    let plan_name = db_plan_name(grant.dodo_plan)?;
    let txn = db.begin().await?;

    users::Entity::find_by_id(grant.user_id.to_string())
        .one(&txn)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("User {} not found", grant.user_id)))?;
    let plan = subscription_plans::Entity::find()
        .filter(subscription_plans::Column::Name.eq(plan_name))
        .one(&txn)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Subscription plan {plan_name} not found")))?;

    let now = Utc::now().fixed_offset();
    if let Some(existing) = subscription_plans_users::Entity::find()
        .filter(subscription_plans_users::Column::ExternalSubscriptionId.eq(grant.subscription_id))
        .one(&txn)
        .await?
    {
        let mut row: subscription_plans_users::ActiveModel = existing.into();
        row.subscription_plan_id = Set(plan.id);
        if let Some(ends_at) = grant.ends_at {
            row.ended_at = Set(Some(ends_at));
        }
        row.external_customer_id = Set(Some(grant.customer_id.to_string()));
        row.updated_at = Set(Some(now));
        row.update(&txn).await?;
        txn.commit().await?;
        return Ok(());
    }

    subscription_plans_users::Entity::update_many()
        .col_expr(
            subscription_plans_users::Column::EndedAt,
            sea_orm::sea_query::Expr::value(now),
        )
        .filter(subscription_plans_users::Column::UserId.eq(grant.user_id))
        .filter(
            sea_orm::Condition::any()
                .add(subscription_plans_users::Column::EndedAt.is_null())
                .add(subscription_plans_users::Column::EndedAt.gt(now)),
        )
        .exec(&txn)
        .await?;

    subscription_plans_users::ActiveModel {
        user_id: Set(grant.user_id.to_string()),
        subscription_plan_id: Set(plan.id),
        started_at: Set(grant.started_at.or(Some(now))),
        ended_at: Set(grant.ends_at),
        created_at: Set(Some(now)),
        updated_at: Set(Some(now)),
        external_subscription_id: Set(Some(grant.subscription_id.to_string())),
        external_customer_id: Set(Some(grant.customer_id.to_string())),
        ..Default::default()
    }
    .insert(&txn)
    .await?;

    txn.commit().await?;
    Ok(())
}

#[tracing::instrument(name = "Activate subscription from Dodo webhook", skip_all)]
async fn activate_subscription_from_dodo_webhook(
    inner: &InnerState,
    payload: &DodoWebhookPayload,
) -> Result<(), AppError> {
    let meta = |key: &str| {
        payload
            .data
            .metadata
            .as_ref()
            .and_then(|m| m.get(key))
            .and_then(|v| v.as_str())
            .ok_or_else(|| AppError::BadRequest(format!("{key} not found in webhook metadata")))
    };
    let started_at = chrono::DateTime::parse_from_rfc3339(&payload.data.created_at)
        .map_err(|_| AppError::BadRequest("Invalid created_at timestamp".to_string()))?;
    let ends_at = chrono::DateTime::parse_from_rfc3339(&payload.data.next_billing_date)
        .map_err(|_| AppError::BadRequest("Invalid next_billing_date timestamp".to_string()))?;

    grant_subscription(
        &inner.sea_db,
        DodoGrant {
            user_id: meta("user_id")?,
            dodo_plan: meta("plan_name")?,
            subscription_id: &payload.data.subscription_id,
            customer_id: &payload.data.customer.customer_id,
            started_at: Some(started_at),
            ends_at: Some(ends_at),
        },
    )
    .await
}

const WEBHOOK_TOLERANCE_SECS: i64 = 5 * 60;

/// Verifies a Standard Webhooks signature, as sent by Dodo: an HMAC-SHA256 over
/// `{webhook-id}.{webhook-timestamp}.{body}` keyed with the base64 secret
/// (`whsec_` prefix optional), compared in constant time.
fn verify_dodo_signature(
    secret: &str,
    headers: &HeaderMap,
    body: &[u8],
    now: i64,
) -> Result<(), AppError> {
    let invalid = || AppError::Authentication(anyhow::anyhow!("Invalid webhook signature"));
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let (Some(id), Some(timestamp), Some(signatures)) = (
        header("webhook-id"),
        header("webhook-timestamp"),
        header("webhook-signature"),
    ) else {
        return Err(invalid());
    };
    let sent_at: i64 = timestamp.parse().map_err(|_| invalid())?;
    if (now - sent_at).abs() > WEBHOOK_TOLERANCE_SECS {
        return Err(invalid());
    }

    let key = base64::engine::general_purpose::STANDARD
        .decode(secret.strip_prefix("whsec_").unwrap_or(secret))
        .map_err(|_| {
            AppError::Unexpected(anyhow::anyhow!("DODO_WEBHOOK_SECRET is not valid base64"))
        })?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&key)
        .map_err(|_| AppError::Unexpected(anyhow::anyhow!("Invalid webhook key")))?;
    mac.update(id.as_bytes());
    mac.update(b".");
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(body);

    let valid = signatures
        .split(' ')
        .filter_map(|s| s.strip_prefix("v1,"))
        .filter_map(|s| base64::engine::general_purpose::STANDARD.decode(s).ok())
        .any(|sig| mac.clone().verify_slice(&sig).is_ok());
    if valid {
        Ok(())
    } else {
        Err(invalid())
    }
}

/// Handle Dodo webhook for subscription activation
#[tracing::instrument(name = "Handle Dodo subscription webhook", skip(inner, headers, body))]
pub async fn handle_dodo_subscription_webhook(
    State(inner): State<InnerState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<ApiResponse<String>>, AppError> {
    match std::env::var("DODO_WEBHOOK_SECRET")
        .ok()
        .filter(|s| !s.is_empty())
    {
        Some(secret) => verify_dodo_signature(&secret, &headers, &body, Utc::now().timestamp())?,
        None => {
            tracing::warn!("DODO_WEBHOOK_SECRET is not set; accepting an unverified Dodo webhook")
        }
    }
    let payload: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|_| AppError::BadRequest("Invalid webhook payload".to_string()))?;
    let event_type = payload
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    match event_type.as_str() {
        "subscription.active" | "subscription.renewed" => {
            let dodo_payload: DodoWebhookPayload =
                serde_json::from_value(payload).map_err(|e| {
                    error!("Failed to deserialize {} payload: {}", event_type, e);
                    AppError::BadRequest("Invalid webhook payload".to_string())
                })?;
            activate_subscription_from_dodo_webhook(&inner, &dodo_payload).await?;
            Ok(Json(ApiResponse::success(
                "Subscription processed successfully".to_string(),
            )))
        }
        "payment.succeeded" => {
            let data = payload.get("data").ok_or_else(|| {
                AppError::BadRequest("Missing data field in payment webhook".to_string())
            })?;
            let subscription_id = json_str(data.get("subscription_id"));
            let customer_id = json_str(data.get("customer").and_then(|c| c.get("customer_id")));
            let metadata = data.get("metadata");
            let user_id = json_str(metadata.and_then(|m| m.get("user_id")));
            let dodo_plan = json_str(metadata.and_then(|m| m.get("plan_name")));

            if let (Some(subscription_id), Some(customer_id), Some(user_id), Some(dodo_plan)) =
                (subscription_id, customer_id, user_id, dodo_plan)
            {
                let started_at = json_str(data.get("created_at"))
                    .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok());
                grant_subscription(
                    &inner.sea_db,
                    DodoGrant {
                        user_id,
                        dodo_plan,
                        subscription_id,
                        customer_id,
                        started_at,
                        ends_at: None,
                    },
                )
                .await?;
            }

            Ok(Json(ApiResponse::success("Payment processed".to_string())))
        }
        _ => {
            info!("Ignoring Dodo event type: {}", event_type);
            Ok(Json(ApiResponse::success("Event ignored".to_string())))
        }
    }
}

/// The user's Dodo subscriptions that are still running. Active means not
/// yet ended, as everywhere else: Dodo subscriptions carry their next
/// billing date in `ended_at`, so "ended_at IS NULL" never found them.
async fn active_paid_subscriptions(
    db: &sea_orm::DatabaseConnection,
    user_id: &str,
) -> Result<Vec<subscription_plans_users::Model>, AppError> {
    Ok(subscription_plans_users::Entity::find()
        .filter(subscription_plans_users::Column::UserId.eq(user_id))
        .filter(subscription_plans_users::Column::ExternalSubscriptionId.is_not_null())
        .filter(
            sea_orm::Condition::any()
                .add(subscription_plans_users::Column::EndedAt.is_null())
                .add(subscription_plans_users::Column::EndedAt.gt(Utc::now().fixed_offset())),
        )
        .order_by_desc(subscription_plans_users::Column::StartedAt)
        .all(db)
        .await?)
}

/// Cancel the user's subscription
#[tracing::instrument(name = "Cancel user subscription", skip(inner))]
pub async fn cancel_subscription(
    AuthUser { user_id, .. }: AuthUser,
    State(inner): State<InnerState>,
) -> Result<Json<ApiResponse<String>>, AppError> {
    let db = &inner.sea_db;

    info!("Canceling subscription for user: {}", user_id);

    let active_subscriptions = active_paid_subscriptions(db, &user_id).await?;

    if active_subscriptions.is_empty() {
        return Ok(Json(ApiResponse::success(
            "No active subscription to cancel".to_string(),
        )));
    }

    // Get the external subscription ID from the first active subscription
    let external_subscription_id = active_subscriptions
        .first()
        .and_then(|s| s.external_subscription_id.clone())
        .ok_or_else(|| {
            error!("No external subscription ID found for user: {}", user_id);
            AppError::BadRequest("No external subscription ID found".to_string())
        })?;

    let dodo = DodoClient::from_env(&inner.http_client)?;
    let subscription_path = format!("/subscriptions/{}", external_subscription_id);

    let response = dodo
        .request(reqwest::Method::PATCH, &subscription_path)
        .json(&serde_json::json!({ "cancel_at_next_billing_date": true }))
        .send()
        .await
        .map_err(|e| {
            error!("Failed to call Dodo cancel API: {}", e);
            AppError::ExternalService(anyhow::anyhow!("Failed to cancel subscription with Dodo"))
        })?;

    if !response.status().is_success() {
        let error_text = response.text().await.unwrap_or_default();
        error!("Dodo cancel API error: {}", error_text);
        return Err(AppError::ExternalService(anyhow::anyhow!(
            "Failed to cancel subscription: {}",
            error_text
        )));
    }

    let get_response = dodo
        .request(reqwest::Method::GET, &subscription_path)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to call Dodo get subscription API: {}", e);
            AppError::ExternalService(anyhow::anyhow!(
                "Failed to get subscription details from Dodo"
            ))
        })?;

    let subscription_details: serde_json::Value = get_response.json().await.map_err(|e| {
        error!("Failed to parse Dodo get subscription response: {}", e);
        AppError::ExternalService(anyhow::anyhow!("Failed to parse subscription details"))
    })?;

    let expires_at = subscription_details
        .get("next_billing_date")
        .and_then(|v: &serde_json::Value| v.as_str())
        .ok_or_else(|| {
            error!(
                "expires_at not found in Dodo response: {:?}",
                subscription_details
            );
            AppError::BadRequest("expires_at not found in Dodo response".to_string())
        })?;

    let expires_at_date = chrono::DateTime::parse_from_rfc3339(expires_at).map_err(|e| {
        error!("Failed to parse expires_at: {}", e);
        AppError::BadRequest("Invalid expires_at format".to_string())
    })?;

    // End all active subscriptions in local database with the expiration date
    for subscription in active_subscriptions {
        info!(
            "Ending local subscription {} for user {} at {}",
            subscription.id, user_id, expires_at
        );

        let mut active_model: subscription_plans_users::ActiveModel = subscription.into();
        active_model.ended_at = Set(Some(expires_at_date));
        active_model.update(db).await?;
    }

    Ok(Json(ApiResponse::success(
        "Subscription canceled successfully".to_string(),
    )))
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fixtures;
    use axum::http::HeaderValue;

    const SECRET: &str = "whsec_dGVzdC13ZWJob29rLXNlY3JldA=="; // base64("test-webhook-secret")

    fn signed_headers(id: &str, ts: i64, body: &[u8], secret: &str) -> HeaderMap {
        let key = base64::engine::general_purpose::STANDARD
            .decode(secret.trim_start_matches("whsec_"))
            .unwrap();
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        mac.update(format!("{id}.{ts}.").as_bytes());
        mac.update(body);
        let sig = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
        let mut h = HeaderMap::new();
        h.insert("webhook-id", HeaderValue::from_str(id).unwrap());
        h.insert(
            "webhook-timestamp",
            HeaderValue::from_str(&ts.to_string()).unwrap(),
        );
        h.insert(
            "webhook-signature",
            HeaderValue::from_str(&format!("v1,bogus v1,{sig}")).unwrap(),
        );
        h
    }

    #[test]
    fn accepts_valid_signature() {
        let body = br#"{"type":"subscription.active"}"#;
        let now = 1_800_000_000;
        assert!(verify_dodo_signature(
            SECRET,
            &signed_headers("msg_1", now, body, SECRET),
            body,
            now
        )
        .is_ok());
    }

    #[test]
    fn rejects_forged_tampered_stale_or_unsigned() {
        let body = br#"{"type":"subscription.active"}"#;
        let now = 1_800_000_000;
        let other = "whsec_b3RoZXItc2VjcmV0";
        assert!(
            verify_dodo_signature(SECRET, &signed_headers("m", now, body, other), body, now)
                .is_err(),
            "wrong key"
        );
        assert!(
            verify_dodo_signature(SECRET, &signed_headers("m", now, body, SECRET), b"{}", now)
                .is_err(),
            "tampered body"
        );
        assert!(
            verify_dodo_signature(
                SECRET,
                &signed_headers("m", now - 3600, body, SECRET),
                body,
                now
            )
            .is_err(),
            "replayed"
        );
        assert!(
            verify_dodo_signature(SECRET, &HeaderMap::new(), body, now).is_err(),
            "no headers"
        );
    }

    fn webhook(user_id: &str, sub_id: &str, next_billing: &str) -> DodoWebhookPayload {
        webhook_for(user_id, sub_id, "Pro", next_billing)
    }

    fn webhook_for(
        user_id: &str,
        sub_id: &str,
        plan: &str,
        next_billing: &str,
    ) -> DodoWebhookPayload {
        serde_json::from_value(serde_json::json!({
            "type": "subscription.active",
            "timestamp": "2026-12-01T00:00:00Z",
            "data": {
                "subscription_id": sub_id, "status": "active",
                "created_at": "2026-12-01T00:00:00Z", "next_billing_date": next_billing,
                "product_id": "p", "quantity": 1,
                "customer": {"customer_id": "cus_1", "email": "x@test.local", "name": "X"},
                "metadata": {"user_id": user_id, "plan_name": plan}
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn repeated_webhooks_update_one_row() {
        let db = crate::test_db!();
        sqlx::query("INSERT INTO subscription_plans (name, max_channels, max_groups) VALUES ('Groupify Pro Monthly', 999999, 99999)")
            .execute(&db.pool)
            .await
            .unwrap();
        let user = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &user, "free", None).await;
        let state = db.inner_state();

        activate_subscription_from_dodo_webhook(
            &state,
            &webhook(&user, "sub_1", "2027-01-01T00:00:00Z"),
        )
        .await
        .unwrap();
        activate_subscription_from_dodo_webhook(
            &state,
            &webhook(&user, "sub_1", "2027-01-01T00:00:00Z"),
        )
        .await
        .unwrap();
        activate_subscription_from_dodo_webhook(
            &state,
            &webhook(&user, "sub_1", "2027-02-01T00:00:00Z"),
        )
        .await
        .unwrap();

        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM subscription_plans_users WHERE external_subscription_id = 'sub_1'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(rows, 1, "retries and renewals must not add rows");

        let ends: String = sqlx::query_scalar("SELECT to_char(ended_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') FROM subscription_plans_users WHERE external_subscription_id = 'sub_1'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(ends, "2027-02-01", "renewal moves the end date");

        let active_free: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM subscription_plans_users spu JOIN subscription_plans sp ON sp.id = spu.subscription_plan_id
             WHERE spu.user_id = $1 AND sp.name = 'free' AND (spu.ended_at IS NULL OR spu.ended_at > now())",
        )
        .bind(&user)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(active_free, 0, "the previous plan is ended");
    }

    #[tokio::test]
    async fn payment_before_activation_still_leaves_one_active_plan() {
        let db = crate::test_db!();
        sqlx::query("INSERT INTO subscription_plans (name, max_channels, max_groups) VALUES ('Groupify Basic Monthly', 999, 99)")
            .execute(&db.pool)
            .await
            .unwrap();
        let user = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &user, "free", None).await;

        grant_subscription(
            &db.sea,
            DodoGrant {
                user_id: &user,
                dodo_plan: "Basic",
                subscription_id: "sub_2",
                customer_id: "cus_2",
                started_at: None,
                ends_at: None,
            },
        )
        .await
        .unwrap();
        activate_subscription_from_dodo_webhook(
            &db.inner_state(),
            &webhook_for(&user, "sub_2", "Basic", "2027-01-01T00:00:00Z"),
        )
        .await
        .unwrap();

        let active: Vec<String> = sqlx::query_scalar(
            "SELECT sp.name FROM subscription_plans_users spu JOIN subscription_plans sp ON sp.id = spu.subscription_plan_id
             WHERE spu.user_id = $1 AND (spu.ended_at IS NULL OR spu.ended_at > now())",
        )
        .bind(&user)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            active,
            vec!["Groupify Basic Monthly".to_string()],
            "free plan ended, one paid row"
        );
    }

    #[test]
    fn unknown_plans_are_rejected() {
        assert!(db_plan_name("Basic").is_ok());
        assert!(matches!(
            db_plan_name("Enterprise"),
            Err(AppError::BadRequest(_))
        ));
    }

    #[tokio::test]
    async fn dodo_subscriptions_with_a_billing_date_are_active() {
        let db = crate::test_db!();
        sqlx::query("INSERT INTO subscription_plans (name, max_channels, max_groups) VALUES ('Groupify Pro Monthly', 999999, 99999)")
            .execute(&db.pool)
            .await
            .unwrap();
        let user = fixtures::user(&db.pool, None).await;
        fixtures::subscribe(&db.pool, &user, "free", None).await;
        activate_subscription_from_dodo_webhook(
            &db.inner_state(),
            &webhook(&user, "sub_9", "2099-01-01T00:00:00Z"),
        )
        .await
        .unwrap();

        let active = active_paid_subscriptions(&db.sea, &user).await.unwrap();
        assert_eq!(
            active.len(),
            1,
            "the Dodo subscription ends at its next billing date, in the future"
        );
        assert_eq!(active[0].external_subscription_id.as_deref(), Some("sub_9"));
    }
}
