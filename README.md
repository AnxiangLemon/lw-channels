# LW Channels

LW Tools 的外部平台驱动集合。每个驱动作为独立进程运行，通过 WebSocket v2 的 `channel` 角色接入 LW Tools。LW Tools 管理账号、消息记录和插件路由。

## 驱动

| 平台 | 实现 | 接入指南 |
| --- | --- | --- |
| 飞书 / Lark | Rust | [feishu/rust](feishu/rust/) |

## 开发驱动

按 `<platform>/<language>/` 组织实现。平台目录记录上游配置，各实现目录包含源码和运行说明。

- 按握手、账号同步、消息收发和回执的顺序实现并联调驱动。 [驱动开发指南与 WS v2 示例](docs/driver-development.md)
- 查询协议字段约束与宿主行为。 [LW Tools 宿主协议规范](https://github.com/AnxiangLemon/lw-sdk/blob/main/docs/external-channel-protocol.md)
