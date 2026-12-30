# bili-rs · Pi 扩展

Pi 负责模型请求和原始会话，Rust 负责引用、压缩、恢复、搜索及用量统计。扩展不代理模型流量，不修改 Pi 源码。

## 安装

需要已安装 Pi。如果使用原版 `billion-context`，**先停用原版**，避免重复注册工具。

1. 从 [GitHub Releases](https://github.com/tlsneo/bili-rs/releases) 下载对应的 `.tar.gz`，不要选 Source code。Apple Silicon 选 `macos-arm64`，Linux 根据 `uname -m` 选 `linux-x86_64` 或 `linux-arm64`（`aarch64`）。Linux 包基于 Ubuntu 24.04 的 glibc 构建。
2. 解压到准备长期保留的位置，在包含 `bili-rs-pi` 的目录执行：

   ```sh
   pi install ./bili-rs-pi
   ```

3. 重启 Pi，发一条消息，输入 `/acp` 查看当前会话状态。

无需安装 Rust、执行 `npm install` 或手动启动服务。**安装后不要删除或移动 `bili-rs-pi`**，Pi 直接引用该目录。卸载用 `pi remove ./bili-rs-pi`，不会删除 Rust 会话数据。

macOS 版本未做 Apple 公证。若系统拦截首次启动，先核对发布页的 `SHA256SUMS`，确认来源后在「系统设置 → 隐私与安全性」中批准该程序。

## 底栏

```text
📦 ACP C2 D0 R1 │ T1:2 T2:0 T3:0 │ ↓60.5k
```

`C` 是累计压缩成功的区间数，一次调用可以压缩多个区间。`D` 是成功展开摘要的次数，`R` 是成功读取归档原文的次数（`retrieve_raw`，不含普通 `read`）。`T1`～`T3` 是各层当前活动的摘要数。`↓` 是累计折叠的估算 Token 量，不是净节省量，也不是当前窗口占用。

## 从源码安装

新机器请看[源码安装指南](https://github.com/tlsneo/bili-rs/blob/main/docs/install.md)。如果已克隆仓库，在仓库根目录执行：

```sh
cargo build --release --locked -p billion-context-proxy
pi install ./plugins/pi
```

只想试用、不改现有包配置，可在仓库根目录执行 `pi --no-extensions -e ./plugins/pi/index.ts`，这次启动只显式加载该扩展。

## 工作方式

- 首次使用自动启动 `billion-context-proxy pi`。优先使用 `BILI_RS_BIN` 指定的可执行文件，然后依次查找安装包的 `bin/billion-context-proxy`、源码仓库的 `target/release/billion-context-proxy` 和 `PATH`。多个 Pi 共享一个进程，按 Pi 原生 Session ID 隔离，不按项目目录分组。所有连接断开 5 分钟后服务退出。
- `context` 回调首次同步当前分支；同一进程内正常追加只发新增内容。切换分支、编辑、原生压缩、重开 Pi 或游标失效时重新核对。Rust 提交后返回可见消息的引用、标签和替换内容。Pi 原始会话不写入这些标签。Pi 自己仍会在回调前复制消息，增量同步不等于整个 Pi 只处理增量。
- Pi 可能在 `context` 回调前按完整历史触发自动压缩。只有当前会话已成功同步或 Rust 确认接管时，扩展才取消 Pi 的阈值和溢出自动压缩。手动 `/compact` 不受影响。非 HTTP(S) 模型默认保留原生压缩，除非其提供商列在 `BILI_NON_HTTP_PROVIDERS`（逗号分隔）中且会话已接管。
- `/acp` 的 `Last prompt` 是最近一次请求上报的输入量，包含缓存，不含这次生成的回答。没有本轮用量时显示 `Estimated`，只估算折叠、过滤和恢复截断预览后的可见内容及系统和工具开销。`Session totals` 是会话累计值，缓存已计入输入。
- 压缩提醒优先使用模型上报的输入量，成功折叠的部分只扣一次，不改累计用量。没有可用报告时，默认连续两轮只估算、不触发高压提醒，第三轮起按估算判断。可在 `compress` 中设置 `requireUsageSampleForPressure`（默认 `true`）和 `maxEstimateHoldRounds`（默认 `2`）。这不影响常规增长提醒或发送前的超窗保护。
- 模型通过 `compress` 提交范围和摘要。`search_context` 搜索活动摘要，`decompress` 从下一轮起展开指定块；只读归档原文用 `retrieve_raw`。大工具输出可用 `artifact_info`、`artifact_read`、`artifact_search` 查询。`acp_status` 和 `acp_cache` 分别查看压缩状态和模型报告的累计用量。
- Socket 断开时，扩展尝试重连并重发同一操作。若仍失败，Pi 会报告扩展错误，可能继续使用未折叠的上下文。可在安装目录运行 `./bin/billion-context-proxy pi` 查看启动错误。

默认 Socket 为 `~/.local/state/bili-rs/pi.sock`，数据在 `~/.local/share/bili-rs/sessions/pi/`，配置在 `~/.config/bili-rs/config.json`。支持 XDG 目录；`BILI_SESSIONS_DIR` 指定会话父目录，`BILI_CONFIG_FILE` 指定配置文件。修改配置后需重启 Rust 服务。不会自动导入原版数据库。需要保留旧摘要时，请使用源码仓库的[离线迁移脚本](https://github.com/tlsneo/bili-rs/blob/main/docs/migrate.md)。

## 本地验证

在源码仓库构建后运行 `node --test plugins/pi/smoke.test.mjs`。发布流程使用 Node.js 24 和 Pi 1.10.0，在临时目录安装插件、启动真实 Pi CLI 和 Rust 服务，用本机模拟模型验证折叠与恢复，不使用个人密钥。

[架构决策](https://github.com/tlsneo/bili-rs/blob/main/docs/adr/0001-pi-local-context-engine.md)
