use std::{
    io::Read,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    extract::{
        ws::{Message as Ws, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use prost::Message;
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::{watch, Notify},
    time::timeout,
};

#[derive(PartialEq, Message)]
struct Envelope {
    #[prost(uint64, required, tag = "1")]
    seq_id: u64,
    #[prost(uint64, required, tag = "2")]
    log_id: u64,
    #[prost(int32, required, tag = "3")]
    service: i32,
    #[prost(int32, required, tag = "4")]
    method: i32,
    #[prost(message, repeated, tag = "5")]
    headers: Vec<WireHeader>,
    #[prost(bytes, optional, tag = "8")]
    payload: Option<Vec<u8>>,
}

#[derive(PartialEq, Message)]
struct WireHeader {
    #[prost(string, required, tag = "1")]
    key: String,
    #[prost(string, required, tag = "2")]
    value: String,
}

#[derive(Clone)]
struct Mock {
    addr: std::net::SocketAddr,
    online: watch::Sender<bool>,
    upstream_acked: Arc<Notify>,
    host_finished: Arc<Notify>,
    token_count: Arc<AtomicUsize>,
}

struct Driver(Child);

impl Drop for Driver {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn binary_bridges_a_feishu_group_event_and_an_lw_tools_reply() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock = Mock {
        addr: listener.local_addr().unwrap(),
        online: watch::channel(false).0,
        upstream_acked: Arc::new(Notify::new()),
        host_finished: Arc::new(Notify::new()),
        token_count: Arc::new(AtomicUsize::new(0)),
    };
    let app = Router::new()
        .route("/callback/ws/endpoint", post(event_endpoint))
        .route("/feishu", get(feishu_socket))
        .route("/", get(lw_socket))
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(token),
        )
        .route("/open-apis/im/v1/messages/om_incoming/reply", post(reply))
        .route(
            "/open-apis/im/v1/messages/om_incoming/resources/img_test",
            get(resource),
        )
        .route("/open-apis/im/v1/images", post(upload_image))
        .route("/open-apis/im/v1/messages", post(send_image))
        .with_state(mock.clone());
    let serve = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("plugin-endpoint.json"),
        json!({
            "protocol_version": 2,
            "host": mock.addr.ip().to_string(),
            "port": mock.addr.port(),
            "token": "lw-test-token"
        })
        .to_string(),
    )
    .unwrap();
    let cfg = directory.path().join("feishu.toml");
    std::fs::write(
        &cfg,
        format!(
            "[host]\nendpoint_file = 'plugin-endpoint.json'\n\
         [[bots]]\napp_id = 'cli_test'\napp_secret = 'feishu-test-secret'\n\
         display_name = '测试机器人'\nbot_open_id = 'ou_bot'\ndomain = 'http://{0}'\n",
            mock.addr,
        ),
    )
    .unwrap();
    let mut driver = Driver(
        Command::new(env!("CARGO_BIN_EXE_lw-channel-feishu"))
            .arg(&cfg)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stdin(Stdio::null())
            .spawn()
            .unwrap(),
    );

    timeout(Duration::from_secs(15), async {
        tokio::join!(
            mock.upstream_acked.notified(),
            mock.host_finished.notified()
        );
    })
    .await
    .expect("mock Feishu or LW Tools exchange did not complete");
    assert_eq!(mock.token_count.load(Ordering::Relaxed), 2);
    let mut output = driver.0.stdout.take().unwrap();
    drop(driver);
    let mut logs = String::new();
    output.read_to_string(&mut logs).unwrap();
    assert!(logs.contains("Feishu message received"));
    assert!(logs.contains("LW Tools accepted Feishu message"));
    assert!(logs.contains("Feishu message sent"));
    for detail in [
        r#"sender_id="ou_sender""#,
        r#"chat_id="oc_group""#,
        r#"at("cli_test")"#,
        r#"text(" hello")"#,
        r#"target_id="oc_group""#,
        r#"text("收到")"#,
        "image(inline)",
    ] {
        assert!(logs.contains(detail), "missing {detail:?} in {logs}");
    }
    for omitted in ["feishu-test-secret", "lw-test-token", "base64://", "AQID"] {
        assert!(!logs.contains(omitted));
    }
    serve.abort();
}

async fn event_endpoint(
    State(mock): State<Mock>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(headers["locale"], "zh");
    assert_eq!(
        body,
        json!({"AppID": "cli_test", "AppSecret": "feishu-test-secret"})
    );
    Json(json!({"code": 0, "data": {
        "URL": format!("ws://{}/feishu?service_id=7", mock.addr),
        "ClientConfig": {"PingInterval": 30, "ReconnectInterval": 1}
    }}))
}

async fn feishu_socket(State(mock): State<Mock>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(move |mut socket| async move {
        let ping = receive_binary(&mut socket).await;
        assert_eq!(ping.service, 7);
        assert_eq!(ping.method, 0);
        mock.online
            .subscribe()
            .wait_for(|online| *online)
            .await
            .unwrap();
        let event = json!({
            "schema": "2.0",
            "header": {"event_type": "im.message.receive_v1", "event_id": "event_1"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_sender"}},
                "message": {
                    "message_id": "om_incoming", "chat_id": "oc_group", "chat_type": "group",
                    "create_time": "1732450000123", "message_type": "text",
                    "content": json!({"text": "@_user_1 hello"}).to_string(),
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot"}}]
                }
            }
        });
        let headers = [
            ("type", "event"),
            ("message_id", "wire_1"),
            ("sum", "1"),
            ("seq", "0"),
        ];
        let frame = Envelope {
            seq_id: 1,
            log_id: 2,
            service: 7,
            method: 1,
            headers: headers
                .into_iter()
                .map(|(key, value)| WireHeader {
                    key: key.into(),
                    value: value.into(),
                })
                .collect(),
            payload: Some(event.to_string().into_bytes()),
        };
        socket
            .send(Ws::Binary(frame.encode_to_vec().into()))
            .await
            .unwrap();
        let ack = receive_binary(&mut socket).await;
        assert_eq!(ack.seq_id, 1);
        assert_eq!(ack.method, 1);
        assert!(ack.headers.iter().any(|header| header.key == "biz_rt"));
        assert_eq!(
            serde_json::from_slice::<Value>(&ack.payload.unwrap()).unwrap()["code"],
            200
        );
        mock.upstream_acked.notify_one();
        while socket.recv().await.is_some() {}
    })
}

async fn receive_binary(socket: &mut WebSocket) -> Envelope {
    loop {
        match socket.recv().await.unwrap().unwrap() {
            Ws::Binary(bytes) => return Envelope::decode(bytes).unwrap(),
            Ws::Close(_) => panic!("Feishu WebSocket closed"),
            _ => {}
        }
    }
}

async fn lw_socket(
    State(mock): State<Mock>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    assert_eq!(headers["authorization"], "Bearer lw-test-token");
    assert!(!headers.contains_key("origin"));
    ws.on_upgrade(move |mut socket| async move {
        let hello = receive_json(&mut socket).await;
        assert_eq!(hello["type"], "hello");
        assert_eq!(hello["role"], "channel");
        assert_eq!(hello["platform"], "feishu");
        send_json(
            &mut socket,
            json!({
                "v": 2, "type": "hello.ok", "role": "channel", "platform": "feishu",
                "plugin_id": "lw.channel.feishu"
            }),
        )
        .await;
        let snapshot = receive_json(&mut socket).await;
        assert_eq!(snapshot["type"], "channel.accounts");
        assert_eq!(snapshot["accounts"][0]["account_id"], "cli_test");
        assert_eq!(snapshot["accounts"][0]["display_name"], "测试机器人");
        ack(&mut socket, &snapshot).await;
        let mut online = snapshot["accounts"][0]["online"] == true;
        while !online {
            let status = receive_json(&mut socket).await;
            assert_eq!(status["type"], "channel.account_status");
            online = status["online"] == true;
            ack(&mut socket, &status).await;
        }
        mock.online.send_replace(true);

        let inbound = receive_json(&mut socket).await;
        assert_eq!(inbound["type"], "channel.message");
        assert_eq!(inbound["msg_id"], "om_incoming");
        assert_eq!(inbound["to"]["id"], "oc_group");
        assert_eq!(inbound["from"]["id"], "ou_sender");
        assert_eq!(inbound["timestamp"], 1_732_450_000);
        assert_eq!(
            inbound["segments"][0],
            json!({"type":"at","data":{"target_id":"cli_test"}})
        );
        assert_eq!(
            inbound["segments"][1],
            json!({"type":"text","data":{"text":" hello"}})
        );
        ack(&mut socket, &inbound).await;
        send_json(
            &mut socket,
            json!({
                "v": 2, "type": "channel.send", "req_id": "reply-1", "account_id": "cli_test",
                "to": "oc_group", "call_id": "test-call", "part": 0,
                "segments": [
                    {"type": "quote", "data": {"origin_msg_id": "om_incoming"}},
                    {"type": "text", "data": {"text": "收到"}}
                ]
            }),
        )
        .await;
        let sent = receive_json(&mut socket).await;
        assert_eq!(sent["type"], "channel.response");
        assert_eq!(sent["req_id"], "reply-1");
        assert_eq!(sent["ok"], true, "{sent}");
        assert_eq!(sent["message_id"], "om_outgoing");
        assert_eq!(
            sent["data"],
            json!({"chat_type": "group", "timestamp": 1732450001})
        );

        send_json(
            &mut socket,
            json!({
                "v": 2, "type": "channel.call", "req_id": "file-1", "account_id": "cli_test",
                "method": "get_file", "params": {"message_id": "om_incoming", "file_id": "img_test"}
            }),
        )
        .await;
        let downloaded = receive_json(&mut socket).await;
        assert_eq!(downloaded["req_id"], "file-1");
        assert_eq!(downloaded["ok"], true, "{downloaded}");
        assert_eq!(downloaded["data"]["base64"], "AQID");

        send_json(
            &mut socket,
            json!({
                "v": 2, "type": "channel.send", "req_id": "image-1",
                "account_id": "cli_test", "to": "ou_sender",
                "segments": [{"type": "image", "data": {"url": "base64://AQID"}}]
            }),
        )
        .await;
        let sent = receive_json(&mut socket).await;
        assert_eq!(sent["req_id"], "image-1");
        assert_eq!(sent["ok"], true, "{sent}");
        assert_eq!(sent["message_id"], "om_image");
        assert_eq!(sent["data"]["chat_type"], "private");
        mock.host_finished.notify_one();
        while socket.recv().await.is_some() {}
    })
}

async fn receive_json(socket: &mut WebSocket) -> Value {
    loop {
        match socket.recv().await.unwrap().unwrap() {
            Ws::Text(text) => return serde_json::from_str(&text).unwrap(),
            Ws::Close(_) => panic!("LW Tools WebSocket closed"),
            _ => {}
        }
    }
}

async fn send_json(socket: &mut WebSocket, body: Value) {
    socket
        .send(Ws::Text(body.to_string().into()))
        .await
        .unwrap();
}

async fn ack(socket: &mut WebSocket, request: &Value) {
    send_json(
        socket,
        json!({
            "v": 2, "type": "channel.ack", "req_id": request["req_id"], "ok": true
        }),
    )
    .await;
}

async fn token(State(mock): State<Mock>, Json(body): Json<Value>) -> Json<Value> {
    assert_eq!(
        body,
        json!({"app_id": "cli_test", "app_secret": "feishu-test-secret"})
    );
    let count = mock.token_count.fetch_add(1, Ordering::Relaxed) + 1;
    Json(json!({"code": 0, "tenant_access_token": format!("token-{count}"), "expire": 7200}))
}

async fn reply(headers: HeaderMap, Json(body): Json<Value>) -> impl IntoResponse {
    let uuid = body["uuid"].as_str().unwrap();
    assert_eq!(uuid::Uuid::parse_str(uuid).unwrap().get_version_num(), 5);
    assert_eq!(body["msg_type"], "text");
    assert_eq!(
        serde_json::from_str::<Value>(body["content"].as_str().unwrap()).unwrap(),
        json!({"text": "收到"})
    );
    assert!(body.get("receive_id").is_none());
    if headers["authorization"] == "Bearer token-1" {
        return (StatusCode::BAD_REQUEST, Json(json!({"code": 99991663})));
    }
    assert_eq!(headers["authorization"], "Bearer token-2");
    (
        StatusCode::OK,
        Json(json!({"code": 0, "data": {
            "message_id": "om_outgoing", "create_time": "1732450001000"
        }})),
    )
}

async fn resource(headers: HeaderMap, uri: axum::http::Uri) -> impl IntoResponse {
    assert_eq!(headers["authorization"], "Bearer token-2");
    assert_eq!(uri.query(), Some("type=image"));
    ([("content-type", "image/png")], [1_u8, 2, 3])
}

async fn upload_image(headers: HeaderMap, body: axum::body::Bytes) -> Json<Value> {
    assert_eq!(headers["authorization"], "Bearer token-2");
    assert!(headers["content-type"]
        .to_str()
        .unwrap()
        .starts_with("multipart/form-data;"));
    assert!(body.windows(3).any(|bytes| bytes == [1, 2, 3]));
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("name=\"image_type\""));
    assert!(body.contains("name=\"image\""));
    Json(json!({"code": 0, "data": {"image_key": "img_uploaded"}}))
}

async fn send_image(
    headers: HeaderMap,
    uri: axum::http::Uri,
    Json(body): Json<Value>,
) -> Json<Value> {
    assert_eq!(headers["authorization"], "Bearer token-2");
    assert_eq!(uri.query(), Some("receive_id_type=open_id"));
    assert_eq!(body["receive_id"], "ou_sender");
    assert_eq!(body["msg_type"], "image");
    assert_eq!(
        serde_json::from_str::<Value>(body["content"].as_str().unwrap()).unwrap(),
        json!({"image_key": "img_uploaded"})
    );
    Json(json!({"code": 0, "data": {"message_id": "om_image", "create_time": "1732450002000"}}))
}
