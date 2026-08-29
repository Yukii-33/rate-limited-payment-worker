use reqwest::{header::RETRY_AFTER, Client, StatusCode};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::{fmt, time::Duration};

const BASE_URL: &str = "https://api.infrai.cc";
const MAX_ATTEMPTS: usize = 5;
const QUEUE: &str = "payment-events";

#[derive(Debug)]
pub enum InfraiError {
    Transport(reqwest::Error),
    InvalidEnvelope(reqwest::Error),
    Api {
        status: StatusCode,
        code: String,
        detail: Value,
    },
    RetryLimit,
}

impl fmt::Display for InfraiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(error) => write!(f, "queue transport error: {error}"),
            Self::InvalidEnvelope(error) => write!(f, "invalid queue response envelope: {error}"),
            Self::Api { status, code, .. } => write!(f, "queue request rejected ({status}): {code}"),
            Self::RetryLimit => write!(f, "queue retry limit reached"),
        }
    }
}

impl std::error::Error for InfraiError {}

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    ok: bool,
    data: Option<T>,
    error: Option<ApiError>,
    #[allow(dead_code)]
    metadata: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    code: Option<String>,
    #[serde(flatten)]
    detail: serde_json::Map<String, Value>,
}

#[derive(Debug, Deserialize)]
pub struct QueueMessage {
    pub message_id: String,
    pub payload: Value,
}

#[derive(Clone)]
pub struct InfraiQueue {
    http: Client,
    api_key: String,
}

impl InfraiQueue {
    pub fn new(api_key: String) -> Self {
        Self {
            http: Client::new(),
            api_key,
        }
    }

    pub async fn consume(
        &self,
        max_messages: usize,
        visibility_timeout: u64,
    ) -> Result<Vec<QueueMessage>, InfraiError> {
        #[derive(Serialize)]
        struct ConsumeRequest<'a> {
            queue: &'a str,
            max_messages: usize,
            visibility_timeout: u64,
        }

        let data: Value = self
            .post(
                "/v1/queue/consume",
                &ConsumeRequest {
                    queue: QUEUE,
                    max_messages,
                    visibility_timeout,
                },
                None,
            )
            .await?;
        Ok(find_messages(&data))
    }

    pub async fn ack(&self, message_id: &str, idempotency_key: &str) -> Result<(), InfraiError> {
        #[derive(Serialize)]
        struct AckRequest<'a> {
            queue: &'a str,
            message_id: &'a str,
        }

        let _: Value = self
            .post(
                "/v1/queue/ack",
                &AckRequest {
                    queue: QUEUE,
                    message_id,
                },
                Some(idempotency_key),
            )
            .await?;
        Ok(())
    }

    async fn post<B, T>(
        &self,
        path: &str,
        body: &B,
        idempotency_key: Option<&str>,
    ) -> Result<T, InfraiError>
    where
        B: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        for attempt in 0..MAX_ATTEMPTS {
            let mut request = self
                .http
                .request(reqwest::Method::POST, format!("{BASE_URL}{path}"))
                .bearer_auth(&self.api_key)
                .json(body);
            if let Some(key) = idempotency_key {
                request = request.header("Idempotency-Key", key);
            }

            let response = request.send().await.map_err(InfraiError::Transport)?;
            let status = response.status();
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            let envelope: Envelope<T> = response
                .json()
                .await
                .map_err(InfraiError::InvalidEnvelope)?;

            if status == StatusCode::TOO_MANY_REQUESTS {
                let seconds = retry_after.unwrap_or(1_u64 << attempt.min(5));
                tokio::time::sleep(Duration::from_secs(seconds)).await;
                continue;
            }
            if !envelope.ok {
                let error = envelope.error.unwrap_or(ApiError {
                    code: None,
                    detail: serde_json::Map::new(),
                });
                return Err(InfraiError::Api {
                    status,
                    code: error.code.unwrap_or_else(|| "queue request rejected".into()),
                    detail: Value::Object(error.detail),
                });
            }
            return envelope.data.ok_or_else(|| {
                InfraiError::Api {
                    status,
                    code: "response data missing".into(),
                    detail: Value::Null,
                }
            });
        }
        Err(InfraiError::RetryLimit)
    }
}

fn find_messages(value: &Value) -> Vec<QueueMessage> {
    match value {
        Value::Array(items) => items.iter().flat_map(find_messages).collect(),
        Value::Object(map) => {
            if map.contains_key("message_id") && map.contains_key("payload") {
                serde_json::from_value(value.clone()).into_iter().collect()
            } else {
                map.values().flat_map(find_messages).collect()
            }
        }
        _ => Vec::new(),
    }
}
