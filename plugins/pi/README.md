# bili-rs · Pi 扩展

Pi 负责模型请求和原始会话，Rust 负责引用、压缩、恢复、搜索及用量统计。扩展不代理模型流量，不修改 Pi 源码。

## 安装

适用于 macOS / Linux。已在 macOS、Pi 1.10.0、Node.js 24 上验证。先在仓库根目录构建：

```sh
cargo build --release --locked -p billion-context-proxy
```

如果已安装原版 `billion-context`，**先停用原版**，避免两个扩展同时改写上下文或注册同名工具。安装本地包：

```sh
pi install ./plugins/pi
```

重启 Pi，发一条消息，输入 `/acp` 查看当前会话的上下文、折叠和 Token 统计。无需手动启动服务、配置上游或执行 `npm install`。Pi 引用本地目录，移动仓库后需重新安装。卸载用 `pi remove ./plugins/pi`，不会删除 Rust 会话数据。

只想试用、不改现有包配置，可在仓库根目录执行 `pi --no-extensions -e ./plugins/pi/index.ts`，这次启动只显式加载该扩展。

## 工作方式

- 首次使用自动启动 `billion-context-proxy pi`。优先使用 `BILI_RS_BIN` 指定的可执行文件，然后查找仓库的 `target/release/billion-context-proxy`，最后查找 `PATH`。多个 Pi 共享一个进程，按 Pi 原生 Session ID 隔离，不按项目目录分组。所有连接断开 5 分钟后服务退出。
- `context` 回调首次同步当前分支；同一进程内正常追加只发新增内容。切换分支、编辑、原生压缩、重开 Pi 或游标失效时重新核对。Rust 提交后返回可见消息的引用、标签和替换内容。Pi 原始会话不写入这些标签。Pi 自己仍会在回调前复制消息，增量同步不等于整个 Pi 只处理增量。
- 模型通过 `compress` 提交范围和摘要。`search_context` 搜索活动摘要，`decompress` 从下一轮起展开指定块；只读归档原文用 `retrieve_raw`。大工具输出可用 `artifact_info`、`artifact_read`、`artifact_search` 查询。`acp_status` 和 `acp_cache` 分别查看压缩状态和模型报告的累计用量。
- Socket 断开时，扩展尝试重连并重发同一操作。若仍失败，Pi 会报告扩展错误，可能继续使用未折叠的上下文。可在终端直接运行 `target/release/billion-context-proxy pi` 查看启动错误。

默认 Socket 为 `~/.local/state/bili-rs/pi.sock`，数据在 `~/.local/share/bili-rs/sessions/pi/`，配置在 `~/.config/bili-rs/config.json`。支持 XDG 目录；`BILI_SESSIONS_DIR` 指定会话父目录，`BILI_CONFIG_FILE` 指定配置文件。修改配置后需重启 Rust 服务。不会导入原版数据库。

## 本地验证

构建后运行 `node --test plugins/pi/smoke.test.mjs`。测试用临时目录启动真实 Pi CLI 和 Rust 服务，用本机模拟模型验证折叠与恢复，不使用个人密钥。

[架构决策](../../docs/adr/0001-pi-local-context-engine.md)
