# Pi 扩展

Pi 扩展在此目录独立开发和安装，不需要 `bili-rs` 提供安装命令。目前仅建立目录，尚无可安装的扩展。

TypeScript 负责读取 Pi 会话 ID、同步新增消息、注册工具并将活动上下文交回 Pi。压缩、恢复、搜索和存储由共享的 Rust 进程负责。

[架构决策：Pi 优先的本地 Rust 上下文引擎](../../docs/adr/0001-pi-local-context-engine.md)
