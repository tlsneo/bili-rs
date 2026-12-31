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
- `context_with_system` 回调首次同步当前分支；同一进程内正常追加只发新增内容。切换分支、编辑、原生压缩、重开 Pi 或游标失效时重新核对。Rust 提交后返回可见消息的引用、标签和替换内容。Pi 原始会话不写入这些标签。Pi 自己仍会在回调前复制消息，增量同步不等于整个 Pi 只处理增量。
- Pi 可能在 `context_with_system` 回调前按完整历史触发自动压缩。只有当前会话已成功同步或 Rust 确认接管时，扩展才取消 Pi 的阈值和溢出自动压缩。手动 `/compact` 不受影响。非 HTTP(S) 模型默认保留原生压缩，除非其提供商列在 `BILI_NON_HTTP_PROVIDERS`（逗号分隔）中且会话已接管。
- `/acp` 的 `Last prompt` 是最近一次请求上报的输入量，包含缓存，不含这次生成的回答。没有本轮用量时显示 `Estimated`，只估算折叠、过滤和恢复截断预览后的可见内容及系统和工具开销。`Session totals` 是会话累计值，缓存已计入输入。
- 压缩提醒优先使用模型上报的输入量，成功折叠的部分只扣一次，不改累计用量。没有可用报告时，默认连续两轮只估算、不触发高压提醒，第三轮起按估算判断。可在 `compress` 中设置 `requireUsageSampleForPressure`（默认 `true`）和 `maxEstimateHoldRounds`（默认 `2`）。这不影响常规增长提醒或发送前的超窗保护。
- 模型通过 `compress` 提交范围和摘要。`search_context` 搜索活动摘要，`decompress` 从下一轮起展开指定块；只读归档原文用 `retrieve_raw`。大工具输出可用 `artifact_info`、`artifact_read`、`artifact_search` 查询。`acp_status` 和 `acp_cache` 分别查看压缩状态和模型报告的累计用量。
- Socket 断开时，扩展尝试重连并重发同一操作。已接管会话的投影失败时，扩展中止本次请求，避免 Pi 退回完整历史。升级时请同时更新扩展和 Rust 服务；旧服务仍在运行时，应先退出所有 Pi，等服务退出后再重开。

## 发送前预检与费用

已接管的请求会在本地估算最终可见内容、系统提示、工具声明和图片的用量。输入和输出共用窗口时，按模型的 `maxTokens` 预留输出空间，最多预留窗口的 25%。`anthropic-messages` 仅在直连 `api.anthropic.com` 或模型 ID 为 `claude-*` 时免预留。

- **预检本身不调用模型**。预计装不下时，即使主模型没有调用 `compress`，扩展也可通过 Pi 单独调用当前模型生成摘要，**按当前提供商计费**，Pi 记录为 `bili-rs-preflight`。每次预检最多 16 次摘要请求，其中合并旧摘要最多 6 次。
- Rust 优先折叠旧消息，必要时放宽近期保护，但保留开场和最新用户消息、不可恢复的媒体及工具配对。原文不足时可合并 T1 或 T2 摘要。提交前重新核对会话版本和原文范围，摘要必须缩小所选内容。
- 仅估算超限、又没有安全范围时，让提供商判断一次。若 Pi 识别到上游超限、已移除失败响应并允许继续，扩展会尝试缩小上下文，最多重试一次。摘要失败、会话变化或确认超限后仍无安全范围时，本次请求可能中止；可缩短最新输入或换用更大窗口的模型。已有会话和原文仍在。

默认 Socket 为 `~/.local/state/bili-rs/pi.sock`，数据在 `~/.local/share/bili-rs/sessions/pi/`，配置在 `~/.config/bili-rs/config.json`。支持 XDG 目录；`BILI_SESSIONS_DIR` 指定会话父目录，`BILI_CONFIG_FILE` 指定配置文件。修改配置后需重启 Rust 服务。不会自动导入原版数据库。需要保留旧摘要时，请使用源码仓库的[离线迁移脚本](https://github.com/tlsneo/bili-rs/blob/main/docs/migrate.md)。

## 近期消息与工具保护

以下是 `config.json` 示例，其中 `protectedTools` 和 `protectedLatestTools` 默认都为空。

```json
{
  "compress": {
    "preserveRecentMessages": 3,
    "preserveRecentTokens": 5000,
    "protectedTools": ["project_rules"],
    "protectedLatestTools": ["todo_list", "skill/*"]
  }
}
```

- 普通折叠默认保留最近 3 条消息和最近 5,000 Token，两者取并集，同时保留最后的用户请求。某项设为 `0` 可关闭该项；消息条数设为 `0` 也会关闭普通折叠的最后用户保护。工具调用和结果成对保留。
- 默认 `read`、`bash`、`decompress`、`search_context` 的调用和结果不占近期消息条数或 Token 额度，仍然可见，满足条件时可立即折叠。这按工具名判断，不限输出大小。
- 在 `compress` 中设置 `"preserveRecentTools": ["read"]` 可让刚读的文件也受近期保护。`neverPreserveRecentTools` 替换整个默认例外列表，设为 `[]` 可关闭全部例外。若同时设置两项，先替换列表，再按 `preserveRecentTools` 的规则从列表中移除匹配项。
- 近期例外不能绕过 `protectedTools` 和 `protectedLatestTools`。前者保留所有匹配的工具交互；后者按调用顺序只保留每条规则匹配的最新一次，不受结果返回顺序影响。旧结果按普通近期规则处理。
- 工具名不区分大小写，末尾 `*` 匹配前缀。带 `/` 的规则按路径分别保留，例如 `skill/*` 保留每个技能的最新加载，Pi 读取 `目录名/SKILL.md` 也算。单写 `skill` 则只保留所有技能中最新的一次。
- 发送前预检可以放宽近期限制，但不会解除指定工具的保护。保护过多大型结果会减少可压缩空间。修改配置后重启 Rust 服务生效，不会自动展开已折叠的历史。

## 本地验证

在源码仓库构建后运行 `node --test plugins/pi/smoke.test.mjs`。发布流程使用 Node.js 24 和 Pi 1.10.0，在临时目录安装插件、启动真实 Pi CLI 和 Rust 服务，用本机模拟模型验证折叠、恢复、预检和超限重试，不使用个人密钥。

[架构决策](https://github.com/tlsneo/bili-rs/blob/main/docs/adr/0001-pi-local-context-engine.md)
