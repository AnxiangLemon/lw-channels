# LW Channels

LW Tools 的外部平台驱动集合。每个驱动作为独立进程运行，通过 WebSocket v2 的 `channel` 角色接入 LW Tools。LW Tools 管理账号、消息记录和插件路由。

## 驱动

| 平台 | 实现 | 接入指南 |
| --- | --- | --- |
| 飞书 / Lark | Rust | [feishu/rust](feishu/rust/) |

目录按平台和语言组织。平台目录记录上游配置，各实现目录包含源码和运行说明。 [LW Tools 外部平台驱动协议](https://github.com/AnxiangLemon/lw-sdk/blob/main/docs/external-channel-protocol.md)
