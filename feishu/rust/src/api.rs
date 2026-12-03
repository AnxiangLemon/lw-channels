use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::STANDARD, Engine};
use reqwest::{multipart, Client, RequestBuilder, Response, StatusCode};
use serde_json::{json, Value};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{config::BotConfig, messages::encode_outbound};

const TOKEN_PATH: &str = "/open-apis/auth/v3/tenant_access_token/internal";
const MESSAGE_PATH: &str = "/open-apis/im/v1/messages";
const MAX_JSON: usize = 1024 * 1024;
const MAX_IMAGE: usize = 10 * 1024 * 1024;
const MAX_FILE: usize = 20 * 1024 * 1024;

pub struct FeishuApi {
    pub(crate) http: Client,
    pub(crate) config: BotConfig,
    token: Mutex<Option<CachedToken>>,
}

struct CachedToken {
    value: String,
    refresh_at: Instant,
}

pub struct Sent {
    pub message_id: String,
    pub chat_type: &'static str,
    pub timestamp: i64,
}

#[derive(Debug)]
pub struct ApiError {
    message: String,
    pub retryable: bool,
    pub retry_after_ms: Option<u64>,
    rejected_token: bool,
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

impl ApiError {
    fn rejected(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
            retry_after_ms: None,
            rejected_token: false,
        }
    }

    fn provider(
        status: StatusCode,
        code: Option<i64>,
        headers: &reqwest::header::HeaderMap,
    ) -> Self {
        let retryable =
            status == StatusCode::TOO_MANY_REQUESTS || matches!(code, Some(99_991_400 | 230_020));
        let retry_after_ms = retryable.then(|| {
            ["x-ogw-ratelimit-reset", "retry-after"]
                .iter()
                .find_map(|header| headers.get(*header)?.to_str().ok()?.parse::<u64>().ok())
                .unwrap_or(2)
                .clamp(1, 60)
                * 1000
        });
        let message = match code {
            Some(code) => format!("Feishu OpenAPI HTTP {status}, code {code}"),
            None => format!("Feishu OpenAPI HTTP {status}"),
        };
        Self {
            message,
            retryable,
            retry_after_ms,
            rejected_token: status == StatusCode::UNAUTHORIZED
                || matches!(code, Some(99_991_663 | 99_991_665)),
        }
    }

    fn transport(error: reqwest::Error, before_send: bool) -> Self {
        let definitely_unsent = error.is_connect() || before_send;
        let message = if error.is_timeout() {
            "Feishu OpenAPI request timed out"
        } else {
            "Feishu OpenAPI transport error"
        };
        Self {
            message: if definitely_unsent {
                message.to_owned()
            } else {
                format!("{message}; delivery outcome may be unknown")
            },
            retryable: definitely_unsent,
            retry_after_ms: None,
            rejected_token: false,
        }
    }
}

impl FeishuApi {
    pub fn new(http: Client, config: BotConfig) -> Self {
        Self {
            http,
            config,
            token: Mutex::new(None),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.config.domain)
    }

    async fn token(&self, rejected: Option<&str>) -> Result<String, ApiError> {
        let mut cache = self.token.lock().await;
        if let Some(current) = cache.as_ref().filter(|cached| {
            cached.refresh_at > Instant::now() && rejected != Some(cached.value.as_str())
        }) {
            return Ok(current.value.clone());
        }
        let response = self
            .http
            .post(self.url(TOKEN_PATH))
            .json(&json!({
                "app_id": self.config.app_id,
                "app_secret": self.config.app_secret,
            }))
            .send()
            .await
            .map_err(|error| ApiError::transport(error, true))?;
        let body = json_response(response).await?;
        let value = body["tenant_access_token"]
            .as_str()
            .filter(|token| !token.is_empty())
            .ok_or_else(|| ApiError::rejected("Feishu did not return a tenant_access_token"))?
            .to_owned();
        let lifetime = body["expire"]
            .as_u64()
            .filter(|&seconds| seconds > 0)
            .ok_or_else(|| ApiError::rejected("Feishu did not return a valid token expiry"))?
            .min(86_400);
        let refresh_at = Instant::now()
            + Duration::from_secs(lifetime.saturating_sub((lifetime / 10).clamp(1, 60)));
        *cache = Some(CachedToken {
            value: value.clone(),
            refresh_at,
        });
        Ok(value)
    }

    async fn authenticated<T, Read, ReadFuture>(
        &self,
        request: impl Fn(&str) -> RequestBuilder,
        read: Read,
        before_send: bool,
    ) -> Result<T, ApiError>
    where
        Read: Fn(Response) -> ReadFuture,
        ReadFuture: std::future::Future<Output = Result<T, ApiError>>,
    {
        let token = self.token(None).await?;
        let response = request(&token)
            .send()
            .await
            .map_err(|error| ApiError::transport(error, before_send))?;
        match read(response).await {
            Err(error) if error.rejected_token => {
                let token = self.token(Some(&token)).await?;
                let response = request(&token)
                    .send()
                    .await
                    .map_err(|error| ApiError::transport(error, before_send))?;
                read(response).await
            }
            result => result,
        }
    }

    pub async fn send(
        &self,
        to: &str,
        segments: &[Value],
        delivery_id: &str,
    ) -> Result<Sent, ApiError> {
        let (id_type, chat_type) = if valid_id(to, "oc_") {
            ("chat_id", "group")
        } else if valid_id(to, "ou_") {
            ("open_id", "private")
        } else if valid_id(to, "on_") {
            ("union_id", "private")
        } else {
            return Err(ApiError::rejected(
                "Feishu target must be an oc_ chat_id, ou_ open_id or on_ union_id",
            ));
        };
        let mut prepared = segments.to_vec();
        for segment in &mut prepared {
            self.prepare_segment(segment).await?;
        }
        let outbound =
            encode_outbound(&prepared).map_err(|error| ApiError::rejected(error.to_string()))?;
        let uuid = Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            format!("lw-channel-feishu/{}/{delivery_id}", self.config.app_id).as_bytes(),
        );
        let mut body = json!({
            "msg_type": outbound.message_type,
            "content": outbound.content.to_string(),
            "uuid": uuid.to_string(),
        });
        let path = if let Some(reply_to) = outbound.reply_to {
            if !valid_id(&reply_to, "om_") {
                return Err(ApiError::rejected(
                    "Feishu quote requires an om_ message_id",
                ));
            }
            format!("{MESSAGE_PATH}/{reply_to}/reply")
        } else {
            body["receive_id"] = json!(to);
            format!("{MESSAGE_PATH}?receive_id_type={id_type}")
        };
        let response = self
            .authenticated(
                |token| {
                    self.http
                        .post(self.url(&path))
                        .bearer_auth(token)
                        .json(&body)
                },
                json_response,
                false,
            )
            .await?;
        let data = &response["data"];
        let message_id = data["message_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| {
                ApiError::rejected("Feishu send response did not contain a message_id")
            })?;
        let timestamp = data["create_time"]
            .as_i64()
            .or_else(|| data["create_time"].as_str()?.parse().ok())
            .map_or_else(now_seconds, |time| time.div_euclid(1000));
        let chat_type = match data["chat_type"].as_str() {
            Some("p2p") => "private",
            Some("group" | "topic") => "group",
            _ => chat_type,
        };
        Ok(Sent {
            message_id: message_id.to_owned(),
            chat_type,
            timestamp,
        })
    }

    async fn prepare_segment(&self, segment: &mut Value) -> Result<(), ApiError> {
        let media = match segment["type"].as_str() {
            Some("image") => Some(("image", "image_key", "image.png", MAX_IMAGE)),
            Some("voice" | "audio") => Some(("opus", "file_key", "audio.opus", MAX_FILE)),
            Some("video" | "media") => Some(("mp4", "file_key", "video.mp4", MAX_FILE)),
            Some("file") => Some(("stream", "file_key", "attachment", MAX_FILE)),
            Some("at") => {
                let data = segment_data_mut(segment);
                if data["target_id"].as_str() == Some(self.config.app_id.as_str()) {
                    let open_id = self.config.bot_open_id.as_deref().ok_or_else(|| {
                        ApiError::rejected("set bots.bot_open_id to mention the bot by its App ID")
                    })?;
                    data["target_id"] = json!(open_id);
                }
                None
            }
            _ => None,
        };
        let Some((upload_type, field, default_name, limit)) = media else {
            return Ok(());
        };
        let data = segment_data_mut(segment);
        let inline = ["base64", "url", "file_id"].iter().find_map(|key| {
            let value = data[*key].as_str()?;
            if *key == "base64" {
                Some(value)
            } else {
                value.strip_prefix("base64://").or_else(|| {
                    let (prefix, bytes) = value.split_once(',')?;
                    (prefix.starts_with("data:") && prefix.ends_with(";base64")).then_some(bytes)
                })
            }
        });
        let Some(inline) = inline else {
            if data["url"].as_str().is_some_and(|url| !url.is_empty())
                && data[field]
                    .as_str()
                    .or_else(|| data["file_id"].as_str())
                    .is_none_or(str::is_empty)
            {
                return Err(ApiError::rejected(
                    "Feishu media requires a Feishu resource key or inline base64",
                ));
            }
            return Ok(());
        };
        if inline.len() > limit.div_ceil(3) * 4 {
            return Err(ApiError::rejected(
                "Feishu media exceeds the driver upload size limit",
            ));
        }
        let bytes = STANDARD
            .decode(inline)
            .map_err(|_| ApiError::rejected("invalid Feishu media base64"))?;
        if bytes.is_empty() || bytes.len() > limit {
            return Err(ApiError::rejected(
                "Feishu media is empty or exceeds the driver upload size limit",
            ));
        }
        let name = data["name"]
            .as_str()
            .filter(|name| {
                !name.is_empty()
                    && name.len() <= 255
                    && !name
                        .chars()
                        .any(|c| c.is_control() || matches!(c, '/' | '\\'))
            })
            .unwrap_or(default_name);
        let key = self.upload(upload_type, field, name, bytes).await?;
        data[field] = json!(&key);
        data["file_id"] = json!(key);
        Ok(())
    }

    async fn upload(
        &self,
        upload_type: &str,
        key_field: &str,
        name: &str,
        bytes: Vec<u8>,
    ) -> Result<String, ApiError> {
        let response = self
            .authenticated(
                |token| {
                    let part = multipart::Part::bytes(bytes.clone()).file_name(name.to_owned());
                    let (path, form) = if upload_type == "image" {
                        (
                            "/open-apis/im/v1/images",
                            multipart::Form::new()
                                .text("image_type", "message")
                                .part("image", part),
                        )
                    } else {
                        (
                            "/open-apis/im/v1/files",
                            multipart::Form::new()
                                .text("file_type", upload_type.to_owned())
                                .text("file_name", name.to_owned())
                                .part("file", part),
                        )
                    };
                    self.http
                        .post(self.url(path))
                        .bearer_auth(token)
                        .multipart(form)
                },
                json_response,
                true,
            )
            .await?;
        response["data"][key_field]
            .as_str()
            .filter(|key| !key.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                ApiError::rejected("Feishu upload response did not contain a resource key")
            })
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value, ApiError> {
        match method {
            "delete_msg" | "recall" => {
                let message_id = call_message_id(&params)?;
                let path = format!("{MESSAGE_PATH}/{message_id}");
                self.authenticated(
                    |token| self.http.delete(self.url(&path)).bearer_auth(token),
                    json_response,
                    false,
                )
                .await?;
                Ok(json!({ "message_id": message_id }))
            }
            "get_file" | "get_image" => {
                let message_id = call_message_id(&params)?;
                let file_id = ["file_id", "file_key", "image_key"]
                    .iter()
                    .find_map(|field| params[*field].as_str())
                    .filter(|id| valid_id(id, "img_") || valid_id(id, "file_"))
                    .ok_or_else(|| {
                        ApiError::rejected("get_file requires a Feishu image or file key")
                    })?;
                let inferred = if method == "get_image" || file_id.starts_with("img_") {
                    "image"
                } else {
                    "file"
                };
                let kind = match params["type"].as_str().unwrap_or(inferred) {
                    "image" => "image",
                    "file" | "video" | "media" | "voice" | "audio" => "file",
                    _ => return Err(ApiError::rejected("get_file type must be image or file")),
                };
                let path = format!("{MESSAGE_PATH}/{message_id}/resources/{file_id}?type={kind}");
                let (bytes, content_type) = self
                    .authenticated(
                        |token| self.http.get(self.url(&path)).bearer_auth(token),
                        read_resource,
                        true,
                    )
                    .await?;
                Ok(json!({
                    "file_id": file_id,
                    "size": bytes.len(),
                    "content_type": content_type,
                    "base64": STANDARD.encode(bytes),
                }))
            }
            "get_bot_info" => {
                let response = self
                    .authenticated(
                        |token| {
                            self.http
                                .get(self.url("/open-apis/bot/v3/info"))
                                .bearer_auth(token)
                        },
                        json_response,
                        true,
                    )
                    .await?;
                Ok(response
                    .get("bot")
                    .or_else(|| response.get("data"))
                    .cloned()
                    .unwrap_or(Value::Null))
            }
            _ => Err(ApiError::rejected("unsupported Feishu platform method")),
        }
    }
}

pub(crate) fn valid_id(id: &str, prefix: &str) -> bool {
    id.len() <= 200
        && id
            .strip_prefix(prefix)
            .is_some_and(|value| !value.is_empty())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn segment_data_mut(segment: &mut Value) -> &mut Value {
    if segment.get("data").is_some_and(Value::is_object) {
        &mut segment["data"]
    } else {
        segment
    }
}

fn call_message_id(params: &Value) -> Result<&str, ApiError> {
    params["message_id"]
        .as_str()
        .filter(|id| valid_id(id, "om_"))
        .ok_or_else(|| ApiError::rejected("operation requires an om_ message_id"))
}

fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

async fn json_response(response: Response) -> Result<Value, ApiError> {
    let status = response.status();
    let headers = response.headers().clone();
    if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::UNAUTHORIZED {
        return Err(ApiError::provider(status, None, &headers));
    }
    let bytes = response_bytes(response, MAX_JSON, false).await?;
    let body: Option<Value> = serde_json::from_slice(&bytes).ok();
    let code = body.as_ref().and_then(|value| value["code"].as_i64());
    if let Some(body) = body.filter(|_| status.is_success() && code == Some(0)) {
        return Ok(body);
    }
    if status.is_success() && code.is_none() {
        return Err(ApiError::rejected("invalid Feishu OpenAPI JSON response"));
    }
    Err(ApiError::provider(status, code, &headers))
}

async fn read_resource(response: Response) -> Result<(Vec<u8>, String), ApiError> {
    use reqwest::header::{CONTENT_DISPOSITION, CONTENT_TYPE};

    let headers = response.headers();
    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_owned();
    if !response.status().is_success()
        || (content_type.starts_with("application/json")
            && !headers.contains_key(CONTENT_DISPOSITION))
    {
        json_response(response).await?;
        return Err(ApiError::rejected("Feishu did not return resource data"));
    }
    Ok((
        response_bytes(response, MAX_FILE, true).await?,
        content_type,
    ))
}

async fn response_bytes(
    mut response: Response,
    limit: usize,
    before_send: bool,
) -> Result<Vec<u8>, ApiError> {
    let size_error = || ApiError::rejected("Feishu response exceeds the driver size limit");
    let size = response.content_length().unwrap_or_default();
    if size > limit as u64 {
        return Err(size_error());
    }
    let mut bytes = Vec::with_capacity(size as usize);
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| ApiError::transport(error, before_send))?
    {
        if chunk.len() > limit - bytes.len() {
            return Err(size_error());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
