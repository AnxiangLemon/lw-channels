# LW Tools 飞书平台驱动

`lw-channel-feishu` 是一个独立 Rust 进程。它用飞书长连接接收事件，通过 LW Tools 的 WebSocket v2 外部平台协议注册 `feishu`。账号、消息记录和业务插件由 LW Tools 管理。一个进程可以连接多个飞书或 Lark 应用，LW Tools 按 `app_id` 路由每个账号。

## 接入飞书

1. 在飞书开放平台创建**企业自建应用**，添加「机器人」能力，取得 `App ID` 和 `App Secret`。发送消息开通 `im:message:send_as_bot`，收私聊开通 `im:message.p2p_msg:readonly`，收群内 @ 开通 `im:message.group_at_msg:readonly`。群内全量消息使用 `im:message.group_msg`。如需撤回或读取消息附件，在对应 API 的权限页开通消息权限，上传资源需要 `im:resource`。 [飞书消息权限](https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/reference/im-v1)
2. 在 LW Tools 打开「插件 → 平台驱动」并启动 WebSocket 服务。取该实例数据目录下的 `config/plugin-endpoint.json`。同机用端点文件，远端用 `host.url` 和 `host.token_env`。
3. 将 [feishu.example.toml](feishu.example.toml) 复制成 `feishu.toml`，修改端点文件路径及 `app_id`。国内飞书使用默认的 `https://open.feishu.cn`，国际版 Lark 使用 `https://open.larksuite.com`。可以重复添加 `[[bots]]`，每项指定独立的凭据环境变量。`app_secret_env` 填环境变量名，例如 `FEISHU_APP_SECRET`。如果直接把 App Secret 写入本地配置，改用 `app_secret`，两个字段只填其中一个。
4. 在 PowerShell 7 启动驱动。首次保存飞书长连接订阅前，保持驱动运行并等待日志出现 `Feishu gateway connected`。

```powershell
Set-Location -LiteralPath '.\feishu\rust'
Copy-Item feishu.example.toml feishu.toml  # 只在首次配置时运行
# 修改 feishu.toml 后设置此环境变量，再启动
$env:FEISHU_APP_SECRET = Read-Host 'Feishu App Secret' -MaskInput
cargo run --release --locked -- .\feishu.toml
```

5. 在飞书「事件与回调 → 事件配置」选择「使用长连接接收事件」，订阅「接收消息」`im.message.receive_v1`，创建并发布应用版本。群聊测试时把机器人添加到群里。 [长连接配置](https://open.feishu.cn/document/ukTMukTMukTM/uYDNxYjL2QTM24iN0EjN/event-subscription-configure-) · [AstrBot 飞书配置](https://docs.astrbot.app/platform/lark.html)
6. 在 LW Tools 的「平台驱动」确认 `lw.channel.feishu` 已连接，在「机器人 → 飞书」确认账号在线。启用账号的插件路由后发一条私聊消息，或在群里 @ 机器人。订阅 `message.received` 的插件可以调用通用 `send` / `reply` 回消息。

编译好的程序可用 `.\target\release\lw-channel-feishu.exe .\feishu.toml` 直接启动。同一个 LW Tools 实例同时只允许一个 `feishu` 驱动连接。相对 `host.endpoint_file` 路径按配置文件目录解析。若省略整个 `[host]`，优先从 `LWCLI_DATA_DIR` 查找 `config/plugin-endpoint.json`，否则从配置文件目录查找。

## LW Tools 插件接口

| 项目 | 值 |
| --- | --- |
| 平台 / 驱动 | `feishu` / `lw.channel.feishu` |
| `account_id` | 飞书应用的 `cli_…` |
| 私聊目标 | `ou_…`（`open_id`）或 `on_…`（`union_id`） |
| 群聊目标 | `oc_…`（`chat_id`） |
| 原生引用回复 | 发送段包含 `quote`，其中 `origin_msg_id` 为原消息的 `om_…` ID |

- 支持私聊、群聊、文本、@、链接、引用、图片、语音、视频和文件。富文本可混排文本、@、链接、图片和视频。语音和文件单独成条。 [飞书消息结构](https://open.feishu.cn/document/server-docs/im-v1/message-content-description/create_json)
- 出站媒体可使用当前飞书应用可访问的 `file_id`，或在 `url` / `file_id` 中传入 `base64://…`。语音使用 Opus，视频使用 MP4。跨平台转发先由插件取得资源字节，再传入 base64；大文件可以预先上传并传资源 key。LW Tools 自身的动作大小限制也适用。
- 如需把入站 `@` 自身的目标统一为 LW Tools 的账号 ID，设置 `bot_open_id`。通过 `platform.call` 的 `get_bot_info` 可读取 `open_id`。群聊中哪些消息进入驱动由飞书应用的订阅权限决定，响应条件由 LW Tools 插件控制。
- 飞书事件收到后先进入内存队列，LW Tools 连接恢复时继续提交，宿主回执关联原消息 ID。重启驱动会清空尚未提交的队列。部署方式为飞书 WebSocket 长连接。

`platform.call` 可使用下列方法，外层参数传 `platform = "feishu"` 和对应的 `account_id`。

| 方法 | `params` | 返回 |
| --- | --- | --- |
| `get_bot_info` | `{}` | 飞书机器人资料 |
| `recall` / `delete_msg` | `{"message_id":"om_…"}` | 消息 ID |
| `get_file` / `get_image` | `{"message_id":"om_…","file_id":"img_…"}` | `file_id`、`content_type`、`size`、`base64`，驱动下载上限 20 MiB |

## 终端与消息聚合

驱动默认在 INFO 级别输出收发进度。`Feishu message received` 记录发送人、飞书会话 ID，以及文本、@、引用和附件 key 等消息摘要。`LW Tools accepted Feishu message` 表示宿主已回执。`Feishu message sent` 记录发送目标和相同格式的消息摘要。摘要最多显示 12 个消息段，每个文本段最多显示 240 个字符，附件内联数据只显示 `inline`。可设 `$env:RUST_LOG = 'warn'` 后启动驱动以关闭 INFO 日志。

从飞书客户端私聊机器人发送一条测试消息，或在群里使用客户端的 @ 功能选中机器人后发消息。到 LW Tools「消息聚合」在「全部账号」下拉菜单选择飞书账号查看。若没有 `Feishu message received`，检查飞书后台的长连接订阅、已发布应用版本和相应的私聊或群聊权限。

回复由 LW Tools 的业务插件或 MCP 发起。账号启用插件路由后，可以用订阅 `message.received` 的插件回复。发起发送后，在「插件管理 → 调用记录」检查结果。

## 本地验证

`cargo test --locked` 用本地模拟服务验证驱动程序握手、账号同步、飞书事件回执、消息转换、插件下发、飞书引用回复、Token 失效后刷新、附件下载与私聊图片上传。验证真实租户时，发布飞书应用后同时核对 LW Tools 的消息记录和客户端回复。

协议与接入参考见 [LW Tools 外部平台驱动](https://github.com/AnxiangLemon/lw-sdk/blob/main/docs/external-channel-protocol.md)、[飞书 Echo Bot](https://github.com/larksuite/lark-samples/tree/main/echo_bot)、[飞书长连接 SDK](https://github.com/larksuite/oapi-sdk-python/blob/v2_main/lark_oapi/ws/client.py) 和 [AstrBot Lark 适配器](https://github.com/AstrBotDevs/AstrBot/blob/master/astrbot/core/platform/sources/lark/lark_adapter.py)。
