use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use reqwest::Url;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::{sleep, sleep_until, timeout, Instant};
use tokio_tungstenite::tungstenite::{protocol::WebSocketConfig, Message as WsMessage};
use tokio_tungstenite::{connect_async_with_config, MaybeTlsStream, WebSocketStream};

use crate::api::FeishuApi;
use crate::host::Inbound;
use crate::messages::map_event;

const CONTROL: i32 = 0;
const DATA: i32 = 1;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const WRITE_TIMEOUT: Duration = Duration::from_secs(2);
const FRAGMENT_TTL: Duration = Duration::from_secs(5);
const MAX_PENDING_EVENTS: usize = 32;
const MAX_EVENT_PARTS: usize = 64;
const MAX_EVENT_BYTES: usize = 4 * 1024 * 1024;
const RECENT_MESSAGES: usize = 4096;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

// Wire fields and presence match the official pbbp2.proto (proto2).
#[derive(Clone, PartialEq, Message)]
struct Frame {
    #[prost(uint64, required, tag = "1")]
    seq_id: u64,
    #[prost(uint64, required, tag = "2")]
    log_id: u64,
    #[prost(int32, required, tag = "3")]
    service: i32,
    #[prost(int32, required, tag = "4")]
    method: i32,
    #[prost(message, repeated, tag = "5")]
    headers: Vec<Header>,
    #[prost(string, optional, tag = "6")]
    payload_encoding: Option<String>,
    #[prost(string, optional, tag = "7")]
    payload_type: Option<String>,
    #[prost(bytes = "vec", optional, tag = "8")]
    payload: Option<Vec<u8>>,
    #[prost(string, optional, tag = "9")]
    log_id_new: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct Header {
    #[prost(string, required, tag = "1")]
    key: String,
    #[prost(string, required, tag = "2")]
    value: String,
}

impl Frame {
    fn ping(service: i32) -> Self {
        Self {
            service,
            method: CONTROL,
            headers: vec![Header {
                key: "type".into(),
                value: "ping".into(),
            }],
            ..Self::default()
        }
    }

    fn header(&self, key: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|header| header.key == key)
            .map(|header| header.value.as_str())
    }

    fn acknowledge(mut self, code: u16, started: Instant) -> Self {
        self.headers.push(Header {
            key: "biz_rt".into(),
            value: started.elapsed().as_millis().to_string(),
        });
        self.payload = Some(json!({ "code": code }).to_string().into_bytes());
        self
    }
}

#[derive(Deserialize)]
struct EndpointResponse {
    code: i64,
    data: Option<Endpoint>,
}

#[derive(Deserialize)]
struct Endpoint {
    #[serde(rename = "URL")]
    url: String,
    #[serde(rename = "ClientConfig")]
    config: Option<ClientConfig>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ClientConfig {
    ping_interval: Option<u64>,
    reconnect_interval: Option<u64>,
}

struct Timing {
    ping_interval: Duration,
    reconnect_interval: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            ping_interval: Duration::from_secs(120),
            reconnect_interval: Duration::from_secs(5),
        }
    }
}

impl Timing {
    fn update(&mut self, config: ClientConfig) {
        if let Some(interval) = config.ping_interval {
            self.ping_interval = Duration::from_secs(interval.clamp(1, 3600));
        }
        if let Some(interval) = config.reconnect_interval {
            self.reconnect_interval = Duration::from_secs(interval.clamp(1, 3600));
        }
    }
}

#[derive(Default)]
struct Fragments(HashMap<String, FragmentedEvent>);

struct FragmentedEvent {
    started: Instant,
    bytes: usize,
    received: usize,
    parts: Vec<Option<Vec<u8>>>,
}

impl Fragments {
    fn collect(&mut self, frame: &mut Frame, now: Instant) -> Result<Option<Vec<u8>>> {
        let count = frame.header("sum").unwrap_or("1").parse::<usize>()?;
        let index = frame.header("seq").unwrap_or("0").parse::<usize>()?;
        ensure!(
            count <= MAX_EVENT_PARTS && index < count,
            "invalid Feishu fragment index"
        );
        let payload = frame
            .payload
            .take()
            .context("missing Feishu event payload")?;
        ensure!(
            payload.len() <= MAX_EVENT_BYTES,
            "Feishu event payload is too large"
        );
        if count == 1 {
            return Ok(Some(payload));
        }
        let id = frame
            .header("message_id")
            .filter(|id| !id.is_empty())
            .context("missing Feishu fragment message ID")?;
        self.0
            .retain(|_, parts| now.duration_since(parts.started) <= FRAGMENT_TTL);
        ensure!(
            self.0.len() < MAX_PENDING_EVENTS || self.0.contains_key(id),
            "too many fragmented Feishu events"
        );
        let event = self
            .0
            .entry(id.to_owned())
            .or_insert_with(|| FragmentedEvent {
                started: now,
                bytes: 0,
                received: 0,
                parts: vec![None; count],
            });
        ensure!(event.parts.len() == count, "Feishu fragment count changed");
        if event.parts[index].is_some() {
            return Ok(None);
        }
        event.bytes += payload.len();
        if event.bytes > MAX_EVENT_BYTES {
            self.0.remove(id);
            bail!("fragmented Feishu event is too large");
        }
        event.parts[index] = Some(payload);
        event.received += 1;
        if event.received != count {
            return Ok(None);
        }
        let event = self
            .0
            .remove(id)
            .context("missing assembled Feishu event")?;
        let mut merged = Vec::with_capacity(event.bytes);
        for bytes in event.parts.into_iter().flatten() {
            merged.extend(bytes);
        }
        Ok(Some(merged))
    }
}

#[derive(Default)]
struct Delivered {
    order: VecDeque<String>,
    ids: HashSet<String>,
}

impl Delivered {
    fn submit(
        &mut self,
        bytes: &[u8],
        app_id: &str,
        bot_open_id: Option<&str>,
        tx: &mpsc::Sender<Inbound>,
    ) -> Result<()> {
        let payload: Value = serde_json::from_slice(bytes).context("invalid Feishu event JSON")?;
        let Some(mut inbound) = map_event(app_id, &payload)? else {
            return Ok(());
        };
        if self.ids.contains(&inbound.msg_id) {
            return Ok(());
        }
        if let Some(bot_open_id) = bot_open_id {
            for segment in &mut inbound.segments {
                if segment["type"] == "at" && segment["data"]["target_id"] == bot_open_id {
                    segment["data"]["target_id"] = json!(app_id);
                }
            }
        }
        let permit = tx.try_reserve().map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => anyhow::anyhow!("LW Tools event queue is full"),
            mpsc::error::TrySendError::Closed(_) => {
                anyhow::anyhow!("LW Tools event queue is closed")
            }
        })?;
        let id = inbound.msg_id.clone();
        tracing::info!(
            %app_id,
            msg_id = ?crate::message_log::id(&id),
            chat_type = inbound.chat_type,
            sender_id = ?crate::message_log::id(&inbound.from),
            chat_id = ?crate::message_log::id(inbound.raw["chat_id"].as_str().unwrap_or_default()),
            segments = %crate::message_log::preview(&inbound.segments),
            "Feishu message received"
        );
        permit.send(inbound);
        self.ids.insert(id.clone());
        self.order.push_back(id);
        if self.order.len() > RECENT_MESSAGES {
            let oldest = self.order.pop_front().expect("recent messages is nonempty");
            self.ids.remove(&oldest);
        }
        Ok(())
    }
}

pub async fn run(bot: Arc<FeishuApi>, tx: mpsc::Sender<Inbound>, online: watch::Sender<bool>) {
    let mut timing = Timing::default();
    let mut delivered = Delivered::default();
    while !tx.is_closed() {
        tokio::select! {
            _ = tx.closed() => break,
            result = listen(&bot, &tx, &online, &mut timing, &mut delivered) => {
                online.send_replace(false);
                if let Err(error) = result {
                    tracing::warn!(app_id = %bot.config.app_id, %error, "Feishu gateway disconnected");
                }
            }
        }
        tokio::select! {
            _ = tx.closed() => break,
            _ = sleep(timing.reconnect_interval) => {}
        }
    }
    online.send_replace(false);
}

async fn listen(
    bot: &FeishuApi,
    tx: &mpsc::Sender<Inbound>,
    online: &watch::Sender<bool>,
    timing: &mut Timing,
    delivered: &mut Delivered,
) -> Result<()> {
    let (url, service, config) = get_endpoint(bot).await?;
    if let Some(config) = config {
        timing.update(config);
    }
    let max_frame_bytes = MAX_EVENT_BYTES + 16 * 1024;
    let socket_config = WebSocketConfig::default()
        .max_message_size(Some(max_frame_bytes))
        .max_frame_size(Some(max_frame_bytes));
    let (mut socket, _) = timeout(
        CONNECT_TIMEOUT,
        connect_async_with_config(url.as_str(), Some(socket_config), false),
    )
    .await
    .context("Feishu WebSocket handshake timed out")?
    .map_err(|error| match error {
        tokio_tungstenite::tungstenite::Error::Http(response) => {
            let status = response.status();
            anyhow::anyhow!("Feishu WebSocket handshake returned HTTP {status}")
        }
        _ => anyhow::anyhow!("Feishu WebSocket handshake failed"),
    })?;
    online.send_replace(true);
    tracing::info!(app_id = %bot.config.app_id, "Feishu gateway connected");
    let mut fragments = Fragments::default();
    let mut last_received = Instant::now();
    let mut next_ping = last_received;

    loop {
        tokio::select! {
            _ = sleep_until(next_ping) => {
                ensure!(last_received.elapsed() <= timing.ping_interval * 3, "Feishu gateway heartbeat timed out");
                send_frame(&mut socket, Frame::ping(service)).await?;
                next_ping = Instant::now() + timing.ping_interval;
            }
            message = socket.next() => {
                let message = message.context("Feishu WebSocket closed")?
                    .map_err(|_| anyhow::anyhow!("reading from Feishu WebSocket failed"))?;
                last_received = Instant::now();
                match message {
                    WsMessage::Binary(bytes) => {
                        let Ok(mut frame) = Frame::decode(bytes) else {
                            tracing::warn!(app_id = %bot.config.app_id, "invalid Feishu gateway frame");
                            continue;
                        };
                        match (frame.method, frame.header("type")) {
                            (CONTROL, Some("pong")) => {
                                let config = frame.payload.as_deref()
                                    .and_then(|payload| serde_json::from_slice(payload).ok());
                                if let Some(config) = config {
                                    let previous = timing.ping_interval;
                                    timing.update(config);
                                    if timing.ping_interval != previous {
                                        next_ping = Instant::now() + timing.ping_interval;
                                    }
                                }
                            }
                            (DATA, Some("event")) => {
                                let started = Instant::now();
                                let result = match fragments.collect(&mut frame, started) {
                                    Ok(None) => continue,
                                    Ok(Some(payload)) => delivered.submit(
                                        &payload,
                                        &bot.config.app_id,
                                        bot.config.bot_open_id.as_deref(),
                                        tx,
                                    ),
                                    Err(error) => Err(error),
                                };
                                let code = if result.is_ok() { 200 } else {
                                    tracing::warn!(app_id = %bot.config.app_id, "Feishu event dispatch failed; requesting retry");
                                    500
                                };
                                send_frame(&mut socket, frame.acknowledge(code, started)).await?;
                            }
                            _ => {}
                        }
                    }
                    WsMessage::Ping(_) => {
                        timeout(WRITE_TIMEOUT, socket.flush()).await
                            .context("Feishu WebSocket control reply timed out")?
                            .map_err(|_| anyhow::anyhow!("writing Feishu WebSocket control reply failed"))?;
                    }
                    WsMessage::Close(_) => bail!("Feishu WebSocket closed"),
                    _ => {}
                }
            }
        }
    }
}

async fn get_endpoint(bot: &FeishuApi) -> Result<(Url, i32, Option<ClientConfig>)> {
    let response = bot
        .http
        .post(format!("{}/callback/ws/endpoint", bot.config.domain))
        .header("locale", "zh")
        .json(&json!({ "AppID": &bot.config.app_id, "AppSecret": &bot.config.app_secret }))
        .timeout(CONNECT_TIMEOUT)
        .send()
        .await
        .map_err(reqwest::Error::without_url)
        .context("requesting Feishu gateway endpoint failed")?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "Feishu gateway discovery returned HTTP {status}"
    );
    let response = response
        .json::<EndpointResponse>()
        .await
        .map_err(|_| anyhow::anyhow!("invalid Feishu gateway discovery response"))?;
    ensure!(
        response.code == 0,
        "Feishu gateway discovery returned code {}",
        response.code
    );
    let endpoint = response.data.context("missing Feishu gateway endpoint")?;
    let domain = Url::parse(&bot.config.domain).context("invalid Feishu OpenAPI domain")?;
    let url =
        Url::parse(&endpoint.url).map_err(|_| anyhow::anyhow!("invalid Feishu WebSocket URL"))?;
    let local_mock = domain.scheme() == "http" && is_loopback(&domain) && is_loopback(&url);
    ensure!(
        url.scheme() == "wss" || (url.scheme() == "ws" && local_mock),
        "insecure Feishu WebSocket URL"
    );
    let service = url
        .query_pairs()
        .find(|(key, _)| key == "service_id")
        .and_then(|(_, id)| id.parse::<i32>().ok())
        .context("missing Feishu gateway service ID")?;
    Ok((url, service, endpoint.config))
}

fn is_loopback(url: &Url) -> bool {
    url.host_str().is_some_and(|host| {
        host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    })
}

async fn send_frame(socket: &mut Socket, frame: Frame) -> Result<()> {
    timeout(
        WRITE_TIMEOUT,
        socket.send(WsMessage::Binary(frame.encode_to_vec().into())),
    )
    .await
    .context("Feishu WebSocket write timed out")?
    .map_err(|_| anyhow::anyhow!("writing to Feishu WebSocket failed"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_encodes_required_zero_fields() {
        // pbbp2.Frame(SeqID=0, LogID=0, service=7, method=0, headers=[type=ping]).
        let expected = b"\x08\x00\x10\x00\x18\x07\x20\x00\x2a\x0c\x0a\x04type\x12\x04ping";
        assert_eq!(Frame::ping(7).encode_to_vec(), expected);
    }

    #[test]
    fn assembles_out_of_order_fragments_and_preserves_ack_metadata() {
        let start = Instant::now();
        let mut fragments = Fragments::default();
        let mut second = event_part("1", b"lo");
        assert_eq!(fragments.collect(&mut second, start).unwrap(), None);
        let mut duplicate = event_part("1", b"xx");
        assert_eq!(fragments.collect(&mut duplicate, start).unwrap(), None);

        let mut first = event_part("0", b"hel");
        assert_eq!(
            fragments.collect(&mut first, start).unwrap(),
            Some(b"hello".to_vec())
        );
        let ack = first.acknowledge(200, start);
        assert_eq!(
            (ack.seq_id, ack.log_id, ack.service, ack.method),
            (13, 21, 7, DATA)
        );
        assert_eq!(ack.header("message_id"), Some("parts"));
        assert!(ack.header("biz_rt").is_some());
        assert_eq!(ack.payload.as_deref(), Some(b"{\"code\":200}".as_slice()));
        assert!(fragments.0.is_empty());
    }

    #[test]
    fn rejects_invalid_fragment_indices() {
        let mut frame = event_part("2", b"outside of a two-part event");
        assert!(Fragments::default()
            .collect(&mut frame, Instant::now())
            .is_err());
    }

    #[test]
    fn retries_a_full_queue_without_replaying_delivered_messages() {
        let (tx, mut rx) = mpsc::channel(1);
        let event = |message_id| {
            json!({
                "header": { "event_type": "im.message.receive_v1" },
                "event": {
                    "sender": { "sender_type": "user", "sender_id": { "open_id": "ou_sender" } },
                    "message": {
                        "chat_type": "group", "chat_id": "oc_chat", "message_id": message_id,
                        "message_type": "text", "content": r#"{"text":"@_user_1 hello"}"#,
                        "mentions": [{ "key": "@_user_1", "id": { "open_id": "ou_bot" } }],
                    }
                }
            })
            .to_string()
        };
        let first = event("om_first");
        let second = event("om_second");
        let mut delivered = Delivered::default();
        let mut submit =
            |event: &str| delivered.submit(event.as_bytes(), "cli_bot", Some("ou_bot"), &tx);

        submit(&first).unwrap();
        submit(&first).unwrap();
        assert!(submit(&second).is_err());
        let first = rx.try_recv().unwrap();
        assert_eq!(first.msg_id, "om_first");
        assert_eq!(first.segments[0]["data"]["target_id"], "cli_bot");
        submit(&second).unwrap();
        assert_eq!(rx.try_recv().unwrap().msg_id, "om_second");
        assert!(rx.try_recv().is_err());
    }

    fn event_part(index: &str, payload: &[u8]) -> Frame {
        Frame {
            seq_id: 13,
            log_id: 21,
            service: 7,
            method: DATA,
            headers: [
                ("type", "event"),
                ("message_id", "parts"),
                ("sum", "2"),
                ("seq", index),
            ]
            .into_iter()
            .map(|(key, value)| Header {
                key: key.into(),
                value: value.into(),
            })
            .collect(),
            payload: Some(payload.to_vec()),
            ..Frame::default()
        }
    }
}
