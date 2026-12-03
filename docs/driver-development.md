# 外部平台驱动开发

[仓库首页](../README.md) · [飞书 Rust 实现](../feishu/rust/README.md) · [业务插件开发](https://github.com/AnxiangLemon/lw-plugins)

外部平台驱动独立运行，负责登录上游平台、接收事件、调用发送接口和转换消息段。LW Tools 负责账号路由、消息存储和事件分发，业务插件使用统一的消息和发送接口。一个驱动连接可以管理同一平台的多个账号。

新实现按 `<platform>/<language>/` 组织，例如 `feishu/rust/`。平台目录记录共同的上游配置，语言目录提供构建、配置模板和本地联调说明。下文用 QQ 消息演示协议，可运行的参考实现是本仓库的飞书 Rust 驱动。

## 连接与握手

在 LW Tools 的「插件管理 → 平台驱动」或「插件管理 → WS 插件」开启共用的 WebSocket 服务。宿主在自身数据目录生成 `config/plugin-endpoint.json`。

```json
{
  "protocol_version": 2,
  "host": "127.0.0.1",
  "port": 26810,
  "token": "your-ws-token",
  "host_version": "0.2.0"
}
```

从文件中的 `host` 和 `port` 拼出连接地址，例如 `ws://127.0.0.1:26810`。IPv6 地址用方括号包围。宿主监听通配地址时，文件会写入回环地址。同机驱动可直接读取该文件，远端驱动应显式配置可达地址与令牌。握手使用 `Authorization: Bearer <token>`，省略 `Origin` 请求头。业务插件与驱动各自建立连接。

连接后 10 秒内发送下面的 JSON 文本帧。

```json
{
  "v": 2,
  "type": "hello",
  "role": "channel",
  "plugin_id": "example.channel.qq",
  "platform": "qq",
  "display_name": "QQ",
  "version": "0.1.0",
  "capabilities": ["send_text"],
  "events": ["qq.group_increase"]
}
```

- `plugin_id` 用于宿主登记和控制接入权限，使用固定标识，长度 1–64 字节，允许 `[A-Za-z0-9._-]`。
- `platform` 长度 1–32 字节，使用小写字母、数字、下划线和连字符。保留名包括 `wechat`、`telegram`、`all`、`platform`、`message`、`account`、`system`、`other`。同一个平台同时只能有一个活动驱动连接。
- `display_name`、`title`、`version`、`description`、`capabilities` 和 `events` 可选。仅声明已实现的能力和会发送的事件。事件名使用 `<platform>.<event>`，例如 `qq.group_increase`。
- 确认返回 `hello.ok`，且 `role`、`platform` 与请求相符，再开始同步账号。已停用的驱动需要在「插件管理 → 平台驱动」允许接入后重连。

## 同步账号和上报消息

收到 `hello.ok` 后发送完整账号快照。重连时重新发送，快照中缺少的旧账号会从本连接的账号清单中移除。

```json
{
  "type": "channel.accounts",
  "req_id": "sync-1",
  "accounts": [
    {"account_id": "100001", "display_name": "测试机器人", "online": true}
  ]
}
```

单个账号变化时发送 `channel.account_status`，包含 `account_id` 和 `online`。可附带 `display_name`、`avatar_url`、`meta` 和 `reason`。账号资料和消息中的平台 ID 统一使用字符串，保留上游大整数 ID 的精度。

上游收到消息后发送 `channel.message`。群聊或频道的 `to.id` 应填写会话标识，宿主会用它作为回复目标。私聊的 `from.id` 为上游发送者，`to.id` 为该接入账号。

```json
{
  "type": "channel.message",
  "req_id": "in-1",
  "account_id": "100001",
  "msg_id": "qq-msg-1",
  "chat_type": "group",
  "from": {"id": "u:20001"},
  "to": {"id": "g:888888"},
  "timestamp": 1732450000,
  "segments": [{"type": "text", "data": {"text": "hello from QQ"}}]
}
```

- `chat_type` 支持 `private`、`group`、`channel`，默认 `private`。`timestamp` 使用 Unix 秒，省略时宿主取当前时间。
- `msg_id` 使用稳定的上游消息 ID。重复投递同一条消息时保持该 ID 一致。纯文本可直接发送 `text`，混合消息使用 `segments`。例如提及段使用 `{"type":"at","data":{"target_id":"u:20001"}}`，引用段使用 `{"type":"quote","data":{"origin_msg_id":"qq-msg-1"}}`。
- 平台事件经 `channel.event` 上报，例如 `{"type":"channel.event","req_id":"event-1","account_id":"100001","event":"qq.group_increase","data":{"group_id":"888888"}}`。在 `hello.events` 中声明具体事件名，业务插件可以订阅该事件或 `qq.*`。
- 给上行请求附带唯一 `req_id`，以便关联 `channel.ack`。检查 `ok`，失败时读取 `code` 和 `message`。消息接入成功的回执可以带 `event_id`，重复入站消息可能收到没有 `event_id` 的成功回执。

## 执行宿主请求

业务插件订阅 `message.received` 后可用 SDK 的通用回复接口回复。宿主把回复转成下行 `channel.send`，原样下发一组标准消息段。

```json
{
  "v": 2,
  "type": "channel.send",
  "req_id": "send-qq-1",
  "account_id": "100001",
  "to": "g:888888",
  "segments": [{"type": "text", "data": {"text": "pong"}}]
}
```

驱动执行上游调用后，在同一连接中用相同 `req_id` 回复。若下行带有 `call_id` 和 `part`，可以将两者合成稳定的上游幂等键。`req_id` 用于匹配本次回执。

```json
{
  "type": "channel.response",
  "req_id": "send-qq-1",
  "ok": true,
  "message_id": "qq-out-1",
  "data": {"chat_type": "group", "timestamp": 1732450001}
}
```

`message_id` 填上游返回的消息 ID。成功回执用于宿主记录发送结果并发布 `message.sent`。失败返回 `ok: false` 与 `error`。仅在明确未发送且允许重试时设置 `retryable: true`，可附带毫秒单位的 `retry_after_ms`。宿主等待发送结果 40 秒，超时或等待期间断连会将送达结果标为未知。驱动应保留上游回执供核对。

业务插件可通过 `platform.call` 调用驱动约定的专用方法，参数包含 `platform`、`account_id`、`method` 和 `params`。驱动收到 `channel.call` 时，按 `account_id`、`method`、`params` 调用上游。在 55 秒内用原 `req_id` 回复 `channel.response`，成功时将结果放在 `data`。各平台的方法名和参数由驱动定义。

## 保活、重连和联调

驱动应持续读帧并回复 WebSocket Ping。处理 `channel.send`、`channel.call` 和等待 `channel.ack` 时，保持接收循环可继续处理其他帧。例如，驱动上报消息后，业务插件可能立即回复。让平台请求在独立任务中完成，回包通过同一个连接写出。

连接断开时宿主卸载该驱动的在线账号。重连时重新读取端点文件，发送 `hello` 和完整账号快照。上游未确认的发送动作需要先核对，再决定是否重试。上行遇到 `rate_limited` 时降低并发或退避，重报同一条消息时保留原 `msg_id`。

| 现象 | 检查项 |
| --- | --- |
| 握手返回 HTTP 401 或 403 | 检查令牌是否已轮换、请求是否带了 `Origin` |
| 能握手但收不到 `hello.ok` | 检查宿主授权、驱动启用状态、`role` 和 `platform` 是否已被占用 |
| 驱动在线但账号未出现 | 检查 `channel.accounts` 的 `channel.ack`、`account_id` 和 `online` |
| 宿主有账号但插件收不到消息 | 检查 `channel.message` 的回执、消息 ID 是否重复，以及插件的事件订阅和过滤条件 |
| 接收正常但回复不成功 | 检查群聊 `to.id` 与上游映射，确认仍在读取下行并返回匹配的 `req_id` |

可参考飞书 Rust 驱动的 [宿主会话实现](../feishu/rust/src/host.rs) 和 [模拟收发测试](../feishu/rust/tests/roundtrip.rs)。从 `feishu/rust` 运行 `cargo test --locked` 可在本地验证握手、账号同步、事件接收、消息发送和回执。

联调顺序为登记一个测试账号、上报一条入站消息、触发一次插件回复、核对 `channel.response` 与宿主消息记录，再断开并检查账号状态。宿主侧的协议回归测试在 `lw-sdk` 根目录运行 `cargo test --locked --test external_channel`。 [宿主协议参考](https://github.com/AnxiangLemon/lw-sdk/blob/main/docs/external-channel-protocol.md)
