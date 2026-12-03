# 飞书 / Lark

驱动使用飞书 WebSocket 长连接收取消息，通过 OpenAPI 发送消息和读写附件。

1. 在飞书开放平台创建企业自建应用并启用机器人。记录 `App ID` 和 `App Secret`。
2. 按需开通私聊、群聊 @、机器人发消息和资源权限。
3. 启动驱动后，在飞书「事件与回调」选择长连接，添加 `im.message.receive_v1`，并发布应用版本。群聊测试时将机器人加入测试群。

现有实现为 [Rust](rust/)，构建、LW Tools 配置和测试命令见其 README。 [飞书长连接文档](https://open.feishu.cn/document/ukTMukTMukTM/uYDNxYjL2QTM24iN0EjN/event-subscription-configure-)
