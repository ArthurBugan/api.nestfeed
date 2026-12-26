use reqwest::Client;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use std::collections::HashMap;

#[derive(Clone)]
pub struct EmailClient {
    http_client: Client,
    pub(crate) base_url: String,
    authorization_token: String,
}

#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
#[serde(rename_all = "camelCase")]
pub struct SendEmailRequest {
    pub to: Vec<HashMap<String, String>>,
    pub template_id: i32,
    pub params: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, FromRow, Clone)]
#[serde(rename_all = "camelCase")]
pub struct CreateContactRequest {
    email: String,
    list_ids: Vec<i32>,
}

// Hand-written so the API key can never end up in logs or traces.
impl std::fmt::Debug for EmailClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmailClient")
            .field("base_url", &self.base_url)
            .field("authorization_token", &"[REDACTED]")
            .finish()
    }
}

impl EmailClient {
    pub fn new(base_url: String, authorization_token: String) -> Self {
        Self {
            http_client: Client::new(),
            base_url,
            authorization_token,
        }
    }

    /// Adds `recipient` to the contact list, then sends template `template_id`.
    /// Requests are never logged: they carry the API key and, for password
    /// resets, a secret link.
    #[tracing::instrument(name = "send_email", skip(self, params), fields(template_id = template_id))]
    pub async fn send_email(
        &self,
        recipient: &str,
        params: HashMap<String, String>,
        template_id: i32,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let contact = CreateContactRequest {
            list_ids: vec![2],
            email: recipient.to_string(),
        };
        self.post("/v3/contacts", &contact).await?;

        let to = HashMap::from([
            ("name".to_owned(), "No name".to_owned()),
            ("email".to_owned(), recipient.to_owned()),
        ]);
        let email = SendEmailRequest {
            to: vec![to],
            template_id,
            params,
        };
        self.post("/v3/smtp/email", &email).await
    }

    async fn post<T: Serialize>(
        &self,
        path: &str,
        body: &T,
    ) -> Result<reqwest::Response, reqwest::Error> {
        self.http_client
            .post(format!("{}{}", self.base_url, path))
            .header("api-key", &self.authorization_token)
            .header("Accept", "application/json")
            .json(body)
            .send()
            .await
            .inspect_err(|e| tracing::error!(error = %e, path, "Brevo request failed"))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn debug_output_hides_the_api_key() {
        let client =
            super::EmailClient::new("https://api.brevo.com".into(), "xkeysib-secret".into());
        let shown = format!("{:?}", client);
        assert!(!shown.contains("xkeysib-secret"), "{shown}");
    }
}
