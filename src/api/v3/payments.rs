use axum::{Json, body::Bytes, extract::State, http::HeaderMap};
use base64::Engine as _;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::{debug, error, info};
use chrono::{Utc};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set, TransactionTrait};
use tower_cookies::Cookies;
use crate::api::common::middleware::AuthUser;
use crate::{InnerState, api::common::ApiResponse, errors::AppError, api::{v1::user::get_user_id_from_token, v3::entities::{subscription_plans, subscription_plans_users, users}}};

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
#[tracing::instrument(name = "Create Dodo checkout session", skip_all)]
pub async fn create_checkout_session(
    AuthUser { user_id, .. }: AuthUser,
    headers: HeaderMap,
    State(inner): State<InnerState>,
    Json(payload): Json<CreateCheckoutSessionRequest>,
) -> Result<Json<ApiResponse<CheckoutSessionResponse>>, AppError> {
    info!("Creating checkout session for user: {} - plan: {}", user_id, payload.plan_name);
    
    let is_mobile = headers.get("user-agent")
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
            return Err(AppError::BadRequest(format!("Unknown plan: {}", payload.plan_name)));
        }
    };

    // Create Dodo client (shared, pooled http client from app state)
    let client = inner.http_client;
    // Prepare the request to Dodo API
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
                error!("Failed to look up existing subscription for user {}: {}", user_id, e);
                AppError::BadRequest("Failed to look up subscription".to_string())
            })?;

        if let Some(sub) = existing_customer {
            if let Some(ref customer_id) = sub.external_customer_id {
                info!("Using existing Dodo customer: {}", customer_id);
                request_body["customer"] = serde_json::json!({
                    "customer_id": customer_id,
                    "email": user.email,
                });
            }
        } else {
            let name = payload.customer_name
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

    // Get Dodo API credentials from environment
    let dodo_api_key = std::env::var("DODO_API_KEY")
        .map_err(|_| AppError::BadRequest("DODO_API_KEY not set".to_string()))?;
    
    let environment = std::env::var("DODO_ENVIRONMENT")
        .unwrap_or_else(|_| "test_mode".to_string());

    let url = std::env::var("DODO_URL")
        .unwrap_or_else(|_| "test_mode".to_string());
    
    let checkout_url = std::env::var("DODO_CHECKOUT")
        .unwrap_or_else(|_| format!("{}{}", url, "/checkouts"));

    debug!("Dodo checkout session request: {:?}", request_body);

    let response = client
        .post(format!("{}{}", url, "/checkouts"))
        .header("Authorization", format!("Bearer {}", dodo_api_key))
        .header("Content-Type", "application/json")
        .header("Dodo-Environment", environment)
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
        return Err(AppError::BadRequest("Failed to create checkout session with Dodo".to_string()));
    }

    let dodo_response: HashMap<String, serde_json::Value> = response.json().await.map_err(|e| {
        error!("Failed to parse Dodo response: {}", e);
        AppError::BadRequest("Failed to parse checkout session response".to_string())
    })?;

    debug!("Dodo checkout session response: {:?}", dodo_response);

    let session_id = dodo_response.get("session_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            error!("Session ID not found in Dodo response: {:?}", dodo_response);
            AppError::BadRequest("Session ID not found in response".to_string())
        })?
        .to_string();

    let client_secret = dodo_response.get("client_secret")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let checkout_url = format!("{}/session/{}", checkout_url, session_id);

    info!("Successfully created checkout session: {} for user: {}", session_id, user_id);

    Ok(Json(ApiResponse::success(CheckoutSessionResponse {
        session_id,
        checkout_url,
        client_secret,
    })))
}

/// Helper function to activate subscription from Dodo webhook data
#[tracing::instrument(name = "Activate subscription from Dodo webhook", skip(inner, payload))]
async fn activate_subscription_from_dodo_webhook(
    inner: &InnerState,
    payload: &DodoWebhookPayload,
) -> Result<(), AppError> {
    // Extract user_id from metadata
    let user_id = payload.data.metadata.as_ref()
        .and_then(|m| m.get("user_id"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            error!("User ID not found in Dodo webhook metadata: {:?}", payload.data.metadata);
            AppError::BadRequest("User ID not found in webhook metadata".to_string())
        })?;
    
    // Extract plan_name from metadata and map to database plan names
    let dodo_plan_name = payload.data.metadata.as_ref()
        .and_then(|m| m.get("plan_name"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            error!("Plan name not found in Dodo webhook metadata: {:?}", payload.data.metadata);
            AppError::BadRequest("Plan name not found in webhook metadata".to_string())
        })?;
    
    // Map Dodo plan names to database plan names
    let db_plan_name = match dodo_plan_name {
        "Basic" => "Groupify Basic Monthly",
        "Pro" => "Groupify Pro Monthly",
        _ => {
            error!("Unknown Dodo plan name: {}", dodo_plan_name);
            return Err(AppError::BadRequest(format!("Unknown plan: {}", dodo_plan_name)));
        }
    };
    
    info!("Activating subscription for user: {} - Dodo plan: {} -> DB plan: {}", user_id, dodo_plan_name, db_plan_name);
    
    let db = &inner.sea_db;
    let txn = db.begin().await.map_err(AppError::SeaORM)?;

    // 1. Find user
    let user = match users::Entity::find()
        .filter(users::Column::Id.eq(user_id))
        .one(&txn)
        .await
        .map_err(AppError::SeaORM)?
    {
        Some(u) => u,
        None => {
            error!("User not found for user_id: {}", user_id);
            return Err(AppError::NotFound(format!(
                "User not found for user_id: {}",
                user_id
            )));
        }
    };

    // 2. Find subscription plan
    let subscription_plan = match subscription_plans::Entity::find()
        .filter(subscription_plans::Column::Name.eq(db_plan_name))
        .one(&txn)
        .await
        .map_err(AppError::SeaORM)?
    {
        Some(p) => p,
        None => {
            error!("Subscription plan not found for DB plan: {}", db_plan_name);
            return Err(AppError::NotFound(format!(
                "Subscription plan not found for plan: {}",
                db_plan_name
            )));
        }
    };

    let started_at = chrono::DateTime::parse_from_rfc3339(&payload.data.created_at)
        .map_err(|_| AppError::BadRequest("Invalid created_at timestamp".to_string()))?;
    let ends_at = chrono::DateTime::parse_from_rfc3339(&payload.data.next_billing_date)
        .map_err(|_| AppError::BadRequest("Invalid next_billing_date timestamp".to_string()))?;

    // Webhooks are retried and renewals repeat the subscription id: update the
    // row we already have instead of adding another.
    if let Some(existing) = subscription_plans_users::Entity::find()
        .filter(subscription_plans_users::Column::ExternalSubscriptionId.eq(payload.data.subscription_id.clone()))
        .one(&txn)
        .await
        .map_err(AppError::SeaORM)?
    {
        let mut row: subscription_plans_users::ActiveModel = existing.into();
        row.subscription_plan_id = Set(subscription_plan.id);
        row.ended_at = Set(Some(ends_at));
        row.updated_at = Set(Some(Utc::now().fixed_offset()));
        row.update(&txn).await.map_err(AppError::SeaORM)?;
        txn.commit().await.map_err(AppError::SeaORM)?;
        return Ok(());
    }

    // End every other subscription that is still active.
    let now = Utc::now().fixed_offset();
    let existing_subscriptions = subscription_plans_users::Entity::find()
        .filter(subscription_plans_users::Column::UserId.eq(user.id.clone()))
        .filter(
            sea_orm::Condition::any()
                .add(subscription_plans_users::Column::EndedAt.is_null())
                .add(subscription_plans_users::Column::EndedAt.gt(now)),
        )
        .all(&txn)
        .await
        .map_err(AppError::SeaORM)?;

    // End all existing active subscriptions
    for mut existing_sub in existing_subscriptions {
        info!("Ending existing subscription {} for user {}", existing_sub.id, user.id);
        
        let mut active_model: subscription_plans_users::ActiveModel = existing_sub.into();
        active_model.ended_at = Set(Some(Utc::now().fixed_offset()));
        
        active_model.update(&txn).await.map_err(AppError::SeaORM)?;
    }

    // 4. Create new subscription_plans_users entry
    info!(
        "Assigning plan {} to user {} from Dodo subscription",
        subscription_plan.name, user.email
    );
    

    let new_subscription_user = subscription_plans_users::ActiveModel {
        user_id: Set(user.id.clone()),
        subscription_plan_id: Set(subscription_plan.id),
        started_at: Set(Some(started_at)),
        ended_at: Set(Some(ends_at)),
        created_at: Set(Some(Utc::now().fixed_offset())),
        updated_at: Set(Some(Utc::now().fixed_offset())),
        external_subscription_id: Set(Some(payload.data.subscription_id.clone())),
        external_customer_id: Set(Some(payload.data.customer.customer_id.clone())),
        ..Default::default()
    };

    new_subscription_user
        .insert(&txn)
        .await
        .map_err(AppError::SeaORM)?;

    txn.commit().await.map_err(AppError::SeaORM)?;
    
    info!("Subscription successfully activated for user {} from Dodo webhook", user_id);

    Ok(())
}

const WEBHOOK_TOLERANCE_SECS: i64 = 5 * 60;

/// Verifies a Standard Webhooks signature, as sent by Dodo: an HMAC-SHA256 over
/// `{webhook-id}.{webhook-timestamp}.{body}` keyed with the base64 secret
/// (`whsec_` prefix optional), compared in constant time.
fn verify_dodo_signature(secret: &str, headers: &HeaderMap, body: &[u8], now: i64) -> Result<(), AppError> {
    let invalid = || AppError::Authentication(anyhow::anyhow!("Invalid webhook signature"));
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let (Some(id), Some(timestamp), Some(signatures)) =
        (header("webhook-id"), header("webhook-timestamp"), header("webhook-signature"))
    else {
        return Err(invalid());
    };
    let sent_at: i64 = timestamp.parse().map_err(|_| invalid())?;
    if (now - sent_at).abs() > WEBHOOK_TOLERANCE_SECS {
        return Err(invalid());
    }

    let key = base64::engine::general_purpose::STANDARD
        .decode(secret.strip_prefix("whsec_").unwrap_or(secret))
        .map_err(|_| AppError::Unexpected(anyhow::anyhow!("DODO_WEBHOOK_SECRET is not valid base64")))?;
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
    if valid { Ok(()) } else { Err(invalid()) }
}

/// Handle Dodo webhook for subscription activation
#[tracing::instrument(name = "Handle Dodo subscription webhook", skip(inner, headers, body))]
pub async fn handle_dodo_subscription_webhook(
    State(inner): State<InnerState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<ApiResponse<String>>, AppError> {
    match std::env::var("DODO_WEBHOOK_SECRET").ok().filter(|s| !s.is_empty()) {
        Some(secret) => verify_dodo_signature(&secret, &headers, &body, Utc::now().timestamp())?,
        None => tracing::warn!("DODO_WEBHOOK_SECRET is not set; accepting an unverified Dodo webhook"),
    }
    let payload: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|_| AppError::BadRequest("Invalid webhook payload".to_string()))?;
    let event_type = payload.get("type").and_then(|v| v.as_str()).unwrap_or("").to_string();
    info!("Received Dodo webhook event: {}", event_type);

    match event_type.as_str() {
        "subscription.active" | "subscription.renewed" => {
            let dodo_payload: DodoWebhookPayload = serde_json::from_value(payload)
                .map_err(|e| {
                    error!("Failed to deserialize {} payload: {}", event_type, e);
                    AppError::BadRequest("Invalid webhook payload".to_string())
                })?;
            activate_subscription_from_dodo_webhook(&inner, &dodo_payload).await?;
            Ok(Json(ApiResponse::success("Subscription processed successfully".to_string())))
        }
        "payment.succeeded" => {
            let data = payload.get("data").ok_or_else(|| {
                AppError::BadRequest("Missing data field in payment webhook".to_string())
            })?;

            let subscription_id = data.get("subscription_id").and_then(|v| v.as_str());
            let customer_id = data.get("customer").and_then(|c| c.get("customer_id")).and_then(|v| v.as_str());

            if let Some(sub_id) = subscription_id {
                if let Some(cus_id) = customer_id {
                    let db = &inner.sea_db;

                    if let Some(existing_sub) = subscription_plans_users::Entity::find()
                        .filter(subscription_plans_users::Column::ExternalSubscriptionId.eq(sub_id))
                        .one(db)
                        .await
                        .map_err(AppError::SeaORM)?
                    {
                        if existing_sub.external_customer_id.is_none() {
                            let mut active_model: subscription_plans_users::ActiveModel = existing_sub.into();
                            active_model.external_customer_id = Set(Some(cus_id.to_string()));
                            active_model.update(db).await.map_err(AppError::SeaORM)?;
                            info!("Updated external_customer_id for subscription {}", sub_id);
                        }
                    } else {
                        let user_id = data.get("metadata").and_then(|m| m.get("user_id")).and_then(|v| v.as_str());
                        let plan_name = data.get("metadata").and_then(|m| m.get("plan_name")).and_then(|v| v.as_str());

                        if let (Some(uid), Some(pname)) = (user_id, plan_name) {
                            let db_plan_name = match pname {
                                "Basic" => "Groupify Basic Monthly",
                                "Pro" => "Groupify Pro Monthly",
                                _ => {
                                    error!("Unknown plan name from payment webhook: {}", pname);
                                    return Err(AppError::BadRequest(format!("Unknown plan: {}", pname)));
                                }
                            };

                            let user = crate::api::v3::entities::users::Entity::find()
                                .filter(crate::api::v3::entities::users::Column::Id.eq(uid))
                                .one(db)
                                .await
                                .map_err(AppError::SeaORM)?
                                .ok_or_else(|| AppError::NotFound("User not found".to_string()))?;

                            let plan = crate::api::v3::entities::subscription_plans::Entity::find()
                                .filter(crate::api::v3::entities::subscription_plans::Column::Name.eq(db_plan_name))
                                .one(db)
                                .await
                                .map_err(AppError::SeaORM)?
                                .ok_or_else(|| AppError::NotFound("Plan not found".to_string()))?;

                            let created_at_str = data.get("created_at").and_then(|v| v.as_str()).unwrap_or("");
                            let created_at = chrono::DateTime::parse_from_rfc3339(created_at_str).ok();

                            let new_sub = subscription_plans_users::ActiveModel {
                                user_id: Set(user.id.clone()),
                                subscription_plan_id: Set(plan.id),
                                started_at: Set(created_at.map(|dt| dt.fixed_offset())),
                                ended_at: Set(None),
                                created_at: Set(Some(Utc::now().fixed_offset())),
                                updated_at: Set(Some(Utc::now().fixed_offset())),
                                external_subscription_id: Set(Some(sub_id.to_string())),
                                external_customer_id: Set(Some(cus_id.to_string())),
                                ..Default::default()
                            };

                            new_sub.insert(db).await.map_err(AppError::SeaORM)?;
                            info!("Created subscription from payment.succeeded webhook for user {}", uid);
                        }
                    }
                }
            }

            Ok(Json(ApiResponse::success("Payment processed".to_string())))
        }
        _ => {
            info!("Ignoring Dodo event type: {}", event_type);
            Ok(Json(ApiResponse::success("Event ignored".to_string())))
        }
    }
}

/// Cancel the user's subscription
#[tracing::instrument(name = "Cancel user subscription", skip(inner, cookies))]
pub async fn cancel_subscription(
    cookies: Cookies,
    State(inner): State<InnerState>,
) -> Result<Json<ApiResponse<String>>, AppError> {
    let db = &inner.sea_db;
    
    let auth_token = cookies
        .get("auth-token")
        .map(|c| c.value().to_string())
        .ok_or_else(|| {
            tracing::warn!("cancel_subscription: Missing authentication token");
            AppError::Authentication(anyhow::anyhow!("Missing auth token"))
        })?;

    let user_id = get_user_id_from_token(auth_token).await?;
    
    info!("Canceling subscription for user: {}", user_id);
    
    // Find active subscription
    let active_subscriptions = subscription_plans_users::Entity::find()
        .filter(subscription_plans_users::Column::UserId.eq(user_id.clone()))
        .filter(subscription_plans_users::Column::EndedAt.is_null())
        .all(db)
        .await
        .map_err(AppError::SeaORM)?;
    
    if active_subscriptions.is_empty() {
        return Ok(Json(ApiResponse::success("No active subscription to cancel".to_string())));
    }
    
    // Get the external subscription ID from the first active subscription
    let external_subscription_id = active_subscriptions
        .first()
        .and_then(|s| s.external_subscription_id.clone())
        .ok_or_else(|| {
            error!("No external subscription ID found for user: {}", user_id);
            AppError::BadRequest("No external subscription ID found".to_string())
        })?;
    
    info!("Calling Dodo API to cancel subscription: {}", external_subscription_id);
    
    // Call Dodo API to cancel subscription
    let client = inner.http_client;
    let dodo_api_key = std::env::var("DODO_API_KEY")
        .map_err(|_| AppError::BadRequest("DODO_API_KEY not set".to_string()))?;
    
    let environment = std::env::var("DODO_ENVIRONMENT")
        .unwrap_or_else(|_| "test_mode".to_string());
    let environment_for_get = environment.clone();
    
    let url = std::env::var("DODO_URL")
        .unwrap_or_else(|_| "test_mode".to_string());

    let dodo_cancel_url = format!("{}/subscriptions/{}", url, external_subscription_id);
    
    let request_body = serde_json::json!({
        "cancel_at_next_billing_date": true
    });
    
    let response = client
        .patch(&dodo_cancel_url)
        .header("Authorization", format!("Bearer {}", dodo_api_key))
        .header("Content-Type", "application/json")
        .header("Dodo-Environment", environment)
        .json(&request_body)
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
    
    info!("Dodo API subscription canceled successfully");
    
    // Fetch subscription details from Dodo to get the expiration date
    let dodo_get_url = format!("{}/subscriptions/{}", url, external_subscription_id);
    
    let get_response = client
        .get(&dodo_get_url)
        .header("Authorization", format!("Bearer {}", dodo_api_key))
        .header("Content-Type", "application/json")
        .header("Dodo-Environment", environment_for_get)
        .send()
        .await
        .map_err(|e| {
            error!("Failed to call Dodo get subscription API: {}", e);
            AppError::ExternalService(anyhow::anyhow!("Failed to get subscription details from Dodo"))
        })?;
    
    let subscription_details: serde_json::Value = get_response.json().await.map_err(|e| {
        error!("Failed to parse Dodo get subscription response: {}", e);
        AppError::ExternalService(anyhow::anyhow!("Failed to parse subscription details"))
    })?;

    info!("Dodo get subscription response: {:?}", subscription_details);
    
    let expires_at = subscription_details
        .get("next_billing_date")
        .and_then(|v: &serde_json::Value| v.as_str())
        .ok_or_else(|| {
            error!("expires_at not found in Dodo response: {:?}", subscription_details);
            AppError::BadRequest("expires_at not found in Dodo response".to_string())
        })?;
    
    let expires_at_date = chrono::DateTime::parse_from_rfc3339(expires_at)
        .map_err(|e| {
            error!("Failed to parse expires_at: {}", e);
            AppError::BadRequest("Invalid expires_at format".to_string())
        })?;
    
    // End all active subscriptions in local database with the expiration date
    for mut subscription in active_subscriptions {
        info!("Ending local subscription {} for user {} at {}", subscription.id, user_id, expires_at);
        
        let mut active_model: subscription_plans_users::ActiveModel = subscription.into();
        active_model.ended_at = Set(Some(expires_at_date));
        active_model.update(db).await.map_err(AppError::SeaORM)?;
    }
    
    info!("Successfully canceled subscription for user: {}", user_id);
    
    Ok(Json(ApiResponse::success("Subscription canceled successfully".to_string())))
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::fixtures;
    use axum::http::HeaderValue;

    const SECRET: &str = "whsec_dGVzdC13ZWJob29rLXNlY3JldA=="; // base64("test-webhook-secret")

    fn signed_headers(id: &str, ts: i64, body: &[u8], secret: &str) -> HeaderMap {
        let key = base64::engine::general_purpose::STANDARD.decode(secret.trim_start_matches("whsec_")).unwrap();
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        mac.update(format!("{id}.{ts}.").as_bytes());
        mac.update(body);
        let sig = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
        let mut h = HeaderMap::new();
        h.insert("webhook-id", HeaderValue::from_str(id).unwrap());
        h.insert("webhook-timestamp", HeaderValue::from_str(&ts.to_string()).unwrap());
        h.insert("webhook-signature", HeaderValue::from_str(&format!("v1,bogus v1,{sig}")).unwrap());
        h
    }

    #[test]
    fn accepts_valid_signature() {
        let body = br#"{"type":"subscription.active"}"#;
        let now = 1_800_000_000;
        assert!(verify_dodo_signature(SECRET, &signed_headers("msg_1", now, body, SECRET), body, now).is_ok());
    }

    #[test]
    fn rejects_forged_tampered_stale_or_unsigned() {
        let body = br#"{"type":"subscription.active"}"#;
        let now = 1_800_000_000;
        let other = "whsec_b3RoZXItc2VjcmV0";
        assert!(verify_dodo_signature(SECRET, &signed_headers("m", now, body, other), body, now).is_err(), "wrong key");
        assert!(verify_dodo_signature(SECRET, &signed_headers("m", now, body, SECRET), b"{}", now).is_err(), "tampered body");
        assert!(verify_dodo_signature(SECRET, &signed_headers("m", now - 3600, body, SECRET), body, now).is_err(), "replayed");
        assert!(verify_dodo_signature(SECRET, &HeaderMap::new(), body, now).is_err(), "no headers");
    }

    fn webhook(user_id: &str, sub_id: &str, next_billing: &str) -> DodoWebhookPayload {
        serde_json::from_value(serde_json::json!({
            "type": "subscription.active",
            "timestamp": "2026-12-01T00:00:00Z",
            "data": {
                "subscription_id": sub_id, "status": "active",
                "created_at": "2026-12-01T00:00:00Z", "next_billing_date": next_billing,
                "product_id": "p", "quantity": 1,
                "customer": {"customer_id": "cus_1", "email": "x@test.local", "name": "X"},
                "metadata": {"user_id": user_id, "plan_name": "Pro"}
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

        activate_subscription_from_dodo_webhook(&state, &webhook(&user, "sub_1", "2027-01-01T00:00:00Z")).await.unwrap();
        activate_subscription_from_dodo_webhook(&state, &webhook(&user, "sub_1", "2027-01-01T00:00:00Z")).await.unwrap();
        activate_subscription_from_dodo_webhook(&state, &webhook(&user, "sub_1", "2027-02-01T00:00:00Z")).await.unwrap();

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
}
