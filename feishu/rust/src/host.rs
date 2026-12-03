use std::{future::pending, sync::Arc, time::Duration};

use anyhow::{bail, ensure, Context, Result};
use futures_util::{stream::FuturesUnordered, SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinSet,
    time::{sleep, sleep_until, timeout, Instant},
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        client::IntoClientRequest, http::HeaderValue, protocol::WebSocketConfig, Message,
    },
    MaybeTlsStream, WebSocketStream,
};
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::{api::FeishuApi, config::HostConfig};

const PLATFORM: &str = "feishu";
const PLUGIN_ID: &str = "lw.channel.feishu";
const SNAPSHOT_ID: &str = "accounts";
const ACK_TIMEOUT: Duration = Duration::from_secs(10);
const IDLE_TIMEOUT: Duration = Duration::from_secs(75);
const WRITE_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_OUTBOUND: usize = 16;
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Bot = (Arc<FeishuApi>, watch::Receiver<bool>);

pub struct Inbound {
    pub account_id: String,
    pub msg_id: String,
    pub chat_type: &'static str,
    pub from: String,
    pub to: String,
    pub timestamp: Option<i64>,
    pub segments: Vec<Value>,
    pub raw: Value,
}

impl Inbound {
    fn frame(&self, req_id: &str) -> Value {
        json!({
            "type": "channel.message",
            "req_id": req_id,
            "account_id": self.account_id,
            "msg_id": self.msg_id,
            "chat_type": self.chat_type,
            "from": { "id": self.from },
            "to": { "id": self.to },
            "timestamp": self.timestamp,
            "segments": self.segments,
            "raw": self.raw,
        })
    }
}

pub async fn run(config: HostConfig, bots: Vec<Bot>, mut rx: mpsc::Receiver<Inbound>) {
    let mut unacknowledged = None;
    let mut backoff = Duration::from_secs(1);
    while !(rx.is_closed() && rx.is_empty() && unacknowledged.is_none()) {
        let started = Instant::now();
        match connect(&config).await {
            Ok(socket) => match session(socket, &bots, &mut rx, &mut unacknowledged).await {
                Ok(()) => return,
                Err(error) => warn!(error = %format_args!("{error:#}"), "LW Tools session ended"),
            },
            Err(error) => warn!(error = %format_args!("{error:#}"), "LW Tools connection failed"),
        }
        if started.elapsed() >= Duration::from_secs(30) {
            backoff = Duration::from_secs(1);
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

async fn connect(config: &HostConfig) -> Result<Socket> {
    let (address, token) = config.resolve().await?;
    let mut request = address
        .into_client_request()
        .context("invalid LW Tools WebSocket address")?;
    let mut authorization =
        HeaderValue::from_str(&format!("Bearer {token}")).context("invalid LW Tools token")?;
    authorization.set_sensitive(true);
    request.headers_mut().insert("Authorization", authorization);
    let socket_config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME_BYTES))
        .max_frame_size(Some(MAX_FRAME_BYTES));
    let (socket, _) = timeout(
        ACK_TIMEOUT,
        connect_async_with_config(request, Some(socket_config), false),
    )
    .await
    .context("LW Tools connection timed out")?
    .context("could not open LW Tools WebSocket")?;
    Ok(socket)
}

async fn session(
    mut socket: Socket,
    bots: &[Bot],
    rx: &mut mpsc::Receiver<Inbound>,
    unacknowledged: &mut Option<Inbound>,
) -> Result<()> {
    handshake(&mut socket).await?;

    let mut watchers = FuturesUnordered::new();
    let mut accounts = Vec::with_capacity(bots.len());
    for (index, (api, online)) in bots.iter().enumerate() {
        let mut online = online.clone();
        let open = online.has_changed().is_ok();
        let connected = *online.borrow_and_update() && open;
        accounts.push(account_frame(api, connected));
        if open {
            watchers.push(watch_status(index, online));
        }
    }
    send_json(
        &mut socket,
        json!({ "type": "channel.accounts", "req_id": SNAPSHOT_ID, "accounts": accounts }),
    )
    .await?;

    let mut snapshot_deadline = Some(Instant::now() + ACK_TIMEOUT);
    let mut inbound_ack = None::<(String, Instant)>;
    let mut retry_at = None;
    let mut retry_delay = Duration::from_secs(1);
    let mut idle_deadline = Instant::now() + IDLE_TIMEOUT;
    let mut sequence = 0_u64;
    let mut requests = JoinSet::new();

    loop {
        if snapshot_deadline.is_none() && inbound_ack.is_none() && retry_at.is_none() {
            if let Some(message) = unacknowledged.as_ref() {
                sequence += 1;
                let req_id = format!("in-{sequence}");
                send_json(&mut socket, message.frame(&req_id)).await?;
                inbound_ack = Some((req_id, Instant::now() + ACK_TIMEOUT));
            }
        }

        tokio::select! {
            frame = socket.next() => {
                idle_deadline = Instant::now() + IDLE_TIMEOUT;
                match frame.context("LW Tools closed the WebSocket")?? {
                    Message::Text(text) => {
                        let frame: Value = serde_json::from_str(&text)
                            .context("invalid LW Tools JSON frame")?;
                        match frame["type"].as_str() {
                            Some("channel.ack") => {
                                let req_id = frame["req_id"].as_str();
                                let ok = frame["ok"].as_bool() == Some(true);
                                if req_id == Some(SNAPSHOT_ID) {
                                    ensure!(ok, "LW Tools rejected account snapshot: {}", frame_message(&frame));
                                    if snapshot_deadline.take().is_some() {
                                        info!(count = accounts.len(), "LW Tools account snapshot accepted");
                                    }
                                } else if inbound_ack.as_ref().is_some_and(|(id, _)| req_id == Some(id.as_str())) {
                                    inbound_ack = None;
                                    if matches!(frame["code"].as_str(), Some("rate_limited" | "internal")) && !ok {
                                        retry_at = Some(Instant::now() + retry_delay);
                                        retry_delay = (retry_delay * 2).min(Duration::from_secs(15));
                                    } else {
                                        if ok {
                                            if let Some(message) = unacknowledged.as_ref() {
                                                info!(app_id = %message.account_id, msg_id = ?crate::message_log::id(&message.msg_id), "LW Tools accepted Feishu message");
                                            }
                                        } else {
                                            let msg_id = unacknowledged.as_ref().map(|message| message.msg_id.as_str());
                                            warn!(?msg_id, error = frame_message(&frame), "LW Tools rejected inbound message");
                                        }
                                        *unacknowledged = None;
                                        retry_delay = Duration::from_secs(1);
                                    }
                                } else if !ok {
                                    bail!("LW Tools rejected channel update: {}", frame_message(&frame));
                                }
                            }
                            Some("channel.send" | "channel.call") => {
                                let Some(req_id) = frame["req_id"].as_str().filter(|id| !id.is_empty()) else {
                                    warn!("LW Tools request omitted req_id");
                                    continue;
                                };
                                let bot = bots.iter().find(|(api, _)| {
                                    frame["account_id"].as_str() == Some(api.config.app_id.as_str())
                                });
                                if requests.len() >= MAX_OUTBOUND {
                                    let may_retry = frame["type"] == "channel.send";
                                    send_json(&mut socket, reject(req_id, "Feishu request queue is full", may_retry, Some(1000))).await?;
                                } else if let Some((api, _)) = bot {
                                    requests.spawn(handle_request(Arc::clone(api), frame));
                                } else {
                                    send_json(&mut socket, reject(req_id, "unknown Feishu account", false, None)).await?;
                                }
                            }
                            Some("bye" | "error") => bail!("LW Tools closed the channel: {}", frame_message(&frame)),
                            other => debug!(?other, "ignoring unrecognized LW Tools frame"),
                        }
                    }
                    Message::Ping(data) => send(&mut socket, Message::Pong(data)).await?,
                    Message::Close(_) => bail!("LW Tools closed the WebSocket"),
                    _ => {}
                }
            }
            status = watchers.next(), if !watchers.is_empty() => {
                if let Some((index, connected, watcher)) = status {
                    sequence += 1;
                    let mut frame = account_frame(&bots[index].0, connected);
                    frame["type"] = json!("channel.account_status");
                    frame["req_id"] = json!(format!("status-{sequence}"));
                    if !connected {
                        frame["reason"] = json!("Feishu event connection disconnected");
                    }
                    send_json(&mut socket, frame).await?;
                    if let Some(watcher) = watcher {
                        watchers.push(watch_status(index, watcher));
                    }
                }
            }
            message = rx.recv(), if snapshot_deadline.is_none() && unacknowledged.is_none() => {
                match message {
                    Some(message) => *unacknowledged = Some(message),
                    None => {
                        let _ = send(&mut socket, Message::Close(None)).await;
                        return Ok(());
                    }
                }
            }
            completed = requests.join_next(), if !requests.is_empty() => {
                if let Some(completed) = completed {
                    send_json(&mut socket, completed.context("Feishu request task failed")?).await?;
                }
            }
            _ = wait_for(snapshot_deadline.or(inbound_ack.as_ref().map(|(_, deadline)| *deadline))) => {
                bail!("LW Tools channel acknowledgement timed out");
            }
            _ = wait_for(retry_at) => retry_at = None,
            _ = sleep_until(idle_deadline) => bail!("LW Tools heartbeat timed out"),
        }
    }
}

async fn handshake(socket: &mut Socket) -> Result<()> {
    send_json(
        socket,
        json!({
            "v": 2,
            "type": "hello",
            "role": "channel",
            "plugin_id": PLUGIN_ID,
            "platform": PLATFORM,
            "display_name": "飞书",
            "title": "飞书平台驱动",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": ["send_text", "send_media", "reply", "recall", "get_file"],
        }),
    )
    .await?;

    timeout(ACK_TIMEOUT, async {
        loop {
            match socket
                .next()
                .await
                .context("LW Tools closed during handshake")??
            {
                Message::Text(text) => {
                    let frame: Value = serde_json::from_str(&text)?;
                    ensure!(
                        frame["type"] == "hello.ok",
                        "LW Tools handshake rejected: {}",
                        frame_message(&frame),
                    );
                    ensure!(
                        frame["v"] == 2
                            && frame["role"] == "channel"
                            && frame["platform"] == PLATFORM
                            && frame["plugin_id"] == PLUGIN_ID,
                        "unexpected LW Tools hello.ok",
                    );
                    return Ok(());
                }
                Message::Ping(data) => send(socket, Message::Pong(data)).await?,
                Message::Close(_) => bail!("LW Tools closed during handshake"),
                _ => {}
            }
        }
    })
    .await
    .context("LW Tools handshake timed out")?
}

fn account_frame(api: &FeishuApi, online: bool) -> Value {
    json!({
        "account_id": api.config.app_id,
        "display_name": api.config.display_name,
        "online": online,
    })
}

async fn watch_status(
    index: usize,
    mut watcher: watch::Receiver<bool>,
) -> (usize, bool, Option<watch::Receiver<bool>>) {
    if watcher.changed().await.is_err() {
        return (index, false, None);
    }
    let online = *watcher.borrow_and_update();
    (index, online, Some(watcher))
}

async fn handle_request(api: Arc<FeishuApi>, mut frame: Value) -> Value {
    let req_id = frame["req_id"].take();
    let req_id = req_id.as_str().expect("req_id checked before spawning");
    let sending = frame["type"] == "channel.send";
    let limit = Duration::from_secs(if sending { 35 } else { 50 });
    let result = timeout(limit, async {
        if sending {
            let Some(to) = frame["to"].as_str().filter(|to| !to.is_empty()) else {
                return Ok(reject(req_id, "channel.send requires to", false, None));
            };
            let Some(segments) = frame["segments"]
                .as_array()
                .filter(|segments| !segments.is_empty())
            else {
                return Ok(reject(
                    req_id,
                    "channel.send requires segments",
                    false,
                    None,
                ));
            };
            let send_key = match (frame["call_id"].as_str(), frame["part"].as_i64()) {
                (Some(call_id), Some(part)) => json!([call_id, part]).to_string(),
                _ => Uuid::new_v4().to_string(),
            };
            let sent = api.send(to, segments, &send_key).await?;
            info!(
                app_id = %api.config.app_id,
                msg_id = ?crate::message_log::id(&sent.message_id),
                chat_type = sent.chat_type,
                target_id = ?crate::message_log::id(to),
                segments = %crate::message_log::preview(segments),
                "Feishu message sent"
            );
            Ok(json!({
                "type": "channel.response",
                "req_id": req_id,
                "ok": true,
                "message_id": sent.message_id,
                "data": { "chat_type": sent.chat_type, "timestamp": sent.timestamp },
            }))
        } else {
            let params = frame["params"].take();
            let Some(method) = frame["method"].as_str().filter(|method| !method.is_empty()) else {
                return Ok(reject(req_id, "channel.call requires method", false, None));
            };
            let data = api.call(method, params).await?;
            Ok(json!({ "type": "channel.response", "req_id": req_id, "ok": true, "data": data }))
        }
    })
    .await;
    let response = match result {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            let error: crate::api::ApiError = error;
            reject(
                req_id,
                &error.to_string(),
                error.retryable,
                error.retry_after_ms,
            )
        }
        Err(_) if sending => reject(
            req_id,
            "Feishu send timed out; delivery outcome unknown",
            false,
            None,
        ),
        Err(_) => reject(req_id, "Feishu call timed out", false, None),
    };
    if sending && response["ok"] == false {
        warn!(
            app_id = %api.config.app_id,
            req_id,
            error = response["error"].as_str().unwrap_or("no error details"),
            "Feishu send failed"
        );
    }
    response
}

fn reject(req_id: &str, error: &str, retryable: bool, retry_after_ms: Option<u64>) -> Value {
    json!({
        "type": "channel.response",
        "req_id": req_id,
        "ok": false,
        "error": error,
        "retryable": retryable,
        "retry_after_ms": retry_after_ms.and_then(|delay| i64::try_from(delay).ok()),
    })
}

fn frame_message(frame: &Value) -> &str {
    frame["message"]
        .as_str()
        .or_else(|| frame["reason"].as_str())
        .or_else(|| frame["code"].as_str())
        .unwrap_or("no error details")
}

async fn wait_for(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }
}

async fn send_json(socket: &mut Socket, frame: Value) -> Result<()> {
    send(socket, Message::Text(frame.to_string().into())).await
}

async fn send(socket: &mut Socket, frame: Message) -> Result<()> {
    timeout(WRITE_TIMEOUT, socket.send(frame))
        .await
        .context("LW Tools WebSocket write timed out")?
        .context("LW Tools WebSocket write failed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, connect_async};

    #[tokio::test]
    async fn replays_unacknowledged_inbound_after_reconnect() -> Result<()> {
        timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("ws://{}", listener.local_addr()?);
            let host = tokio::spawn(async move {
                let mut first = accept_channel(&listener).await;
                let first_message = receive_json(&mut first).await;
                assert_eq!(first_message["msg_id"], "om_test");
                first.close(None).await.unwrap();

                let mut second = accept_channel(&listener).await;
                let replay = receive_json(&mut second).await;
                assert_eq!(replay["type"], "channel.message");
                assert_eq!(replay["msg_id"], first_message["msg_id"]);
                assert_eq!(replay["from"]["id"], "ou_test");
                assert_eq!(replay["to"]["id"], "oc_test");
                second
                    .send(Message::Text(
                        json!({ "type": "channel.ack", "req_id": replay["req_id"], "ok": true })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                assert!(matches!(
                    second.next().await.unwrap().unwrap(),
                    Message::Close(_)
                ));
            });
            let (tx, mut rx) = mpsc::channel(1);
            tx.send(Inbound {
                account_id: "cli_test".into(),
                msg_id: "om_test".into(),
                chat_type: "group",
                from: "ou_test".into(),
                to: "oc_test".into(),
                timestamp: Some(1),
                segments: vec![json!({ "type": "text", "data": { "text": "hello" } })],
                raw: Value::Null,
            })
            .await
            .ok()
            .context("queue closed")?;
            drop(tx);

            let (socket, _) = connect_async(&url).await?;
            let mut unacknowledged = None;
            assert!(session(socket, &[], &mut rx, &mut unacknowledged)
                .await
                .is_err());
            assert_eq!(
                unacknowledged
                    .as_ref()
                    .map(|message| message.msg_id.as_str()),
                Some("om_test")
            );
            let (socket, _) = connect_async(&url).await?;
            session(socket, &[], &mut rx, &mut unacknowledged).await?;
            assert!(unacknowledged.is_none());
            host.await?;
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    async fn accept_channel(listener: &TcpListener) -> WebSocketStream<TcpStream> {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(tcp).await.unwrap();
        let hello = receive_json(&mut socket).await;
        assert_eq!(hello["role"], "channel");
        assert_eq!(hello["platform"], PLATFORM);
        socket.send(Message::Ping(vec![42].into())).await.unwrap();
        assert!(matches!(
            socket.next().await.unwrap().unwrap(),
            Message::Pong(data) if data.as_ref() == [42]
        ));
        socket
            .send(Message::Text(
                json!({
                    "v": 2,
                    "type": "hello.ok",
                    "role": "channel",
                    "platform": PLATFORM,
                    "plugin_id": PLUGIN_ID,
                })
                .to_string()
                .into(),
            ))
            .await
            .unwrap();
        let accounts = receive_json(&mut socket).await;
        assert_eq!(accounts["type"], "channel.accounts");
        socket
            .send(Message::Text(
                json!({ "type": "channel.ack", "req_id": accounts["req_id"], "ok": true })
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        socket
    }

    async fn receive_json(socket: &mut WebSocketStream<TcpStream>) -> Value {
        let frame = socket.next().await.unwrap().unwrap();
        serde_json::from_str(frame.to_text().unwrap()).unwrap()
    }
}
