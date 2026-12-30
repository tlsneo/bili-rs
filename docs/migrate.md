# 迁移原版 Pi 会话到 bili-rs

适用于原版 `billion-context` 的 **SQLite schema 12（已用 v0.1.219 验证）** 和同一台机器上的 **Pi JSONL v3**。目标是继续原会话，不是备份整座 SQLite 数据库。迁移不调用模型，不修改原会话，也不切换正在使用的 Rust 库。

## 1. 先检查

先退出使用旧库的 Pi 和代理，保留并备份整个旧会话目录（包括 SQLite 的 WAL 文件）和 Pi 的 `sessions` 目录。不要单独复制一个仍在写入的 `index.db`。不必删除旧插件或数据。

在 bili-rs **源码仓库根目录**执行。需要 Python 3.9+（仅标准库）、Node.js 22.19+（推荐 24）、Pi CLI 和支持 `pi-import` 的 Rust 引擎。已验证 Pi 1.10.0 和 1.11.0。

```sh
cargo build --release --locked -p billion-context-proxy
python3 migrate.py --dry-run
```

默认读 `~/.local/share/billion-context/sessions/index.db` 和 `~/.pi/agent/sessions/`，支持 `XDG_DATA_HOME`、`BILI_SESSIONS_DIR`（旧库父目录，即包含 `index.db` 的目录）及 `PI_CODING_AGENT_DIR`。若已把 `BILI_SESSIONS_DIR` 指向 Rust 库，请显式指定旧库：

```sh
python3 migrate.py --dry-run --details --db /path/to/index.db --pi-dir /path/to/pi/sessions
```

`--details` 列出跳过的 Session ID 和原因。找不到原文件、同一 ID 有多个副本、当前分支的消息对不上、摘要缺少原文时，跳过整个会话，不猜测对应关系。退出码 `0` 表示全部通过，`2` 表示有跳过，`1` 表示中止。发现不同的 egress 存储结构时会停止。

只检查指定的一个或多个会话时，用 `/session` 中的完整 Pi ID：

```sh
python3 migrate.py --dry-run --session ID1 ID2
```

这会读取会话索引和 JSONL 文件头以检查重复 ID，只转换所选会话。输出逐个列出结果；遇到消息不匹配时，按原因报告数量和首个引用，不打印聊天正文。任一 ID 在旧库中不存在时，写入前中止。

旧账本缺少映射时，仅在有效消息仍有原编号、没有其他记录争用、正文校验一致且能唯一对应 Pi 当前分支时补回。旧版明确标记过重新编号的会话，以稳定消息 ID 对应的现行账本为准，按验证过的覆盖范围更新受影响的摘要边界。摘要正文原样保留，其中手写的旧编号不会自动替换。

脚本核对每个活跃摘要及其子块的覆盖清单与旧库 `covered_hash`。折叠范围以活跃摘要的 `effectiveMessageIds` 为准，子块保留自己的历史原文供查询，不会扩大父块的折叠范围。多个活跃摘要引用同一条原文时，无法确认唯一归属就跳过该会话。

有些已被合并的子块，边界仍指向已退役、且不在最终覆盖清单里的消息。仅当旧记录与账本编号一致、编号未被标记失效且子块覆盖的原文都能核对到现行编号时，才用子块自身的最小或最大编号替换该边界。原编号保留为空位，不改变活跃摘要或折叠范围。

如果活跃摘要或其子块引用了已退役或未写编号的消息，脚本会按原消息 ID 查旧库。逐一校验历史版本的正文和消息 ID。只有匹配的版本都对应同一编号、同一条 Pi 原文且账本有效时，才恢复对应关系。不会把旧分支内容追加到 Pi。找不到原文时，`--session` 会区分缺行、缺编号、正文不匹配和覆盖关系异常。

旧库的入库顺序不一定是对话顺序。优先用未折叠的 `tailSeqs` 和内核记录的 `lastPassIds` 核对 Pi 顺序。单独核对从活跃摘要找回的退役或未编号原文，不要求它们还出现在最后一次输入里。只有完整覆盖现行消息的记录才生效；两份完整记录冲突时跳过会话。没有完整记录时仍按入库顺序核对。

若工具结果被补录，或 Pi 跨模型重放时改写了调用 ID，只有调用和结果能唯一配对、工具名、参数和结果内容全部匹配时，才按 Pi 原位置恢复。旧版 Responses 把图片另存在原始工具结果中时，会同时核对文字和图片。其余消息仍要求顺序一致、对应唯一。

若同一次工具调用在旧库中有两个结果编号，且现行和归档记录都能唯一核对到同一条 Pi 结果，脚本会保留两个编号供 `retrieve` 和 `retrieve_raw` 查询，原文只折叠一次。无法确定归属时跳过会话。此功能需要重新编译 Rust 引擎；不要用旧引擎打开含别名的迁移库。

旧版的 `restoredInline` 只表示曾通过工具返回原文，不会取消折叠。迁移保留摘要的活动状态，不把它算作 Rust 的展开操作。标为 `retired` 的隐藏摘要仍会拦截迁移，避免意外把它发送给模型。

预检查通过不代表已切换数据库，也不保证实际请求适合模型窗口。

## 2. 写入独立目录

确认检查结果后去掉 `--dry-run`，其他参数（包括 `--session`）保持一致。以下示例迁移全部会话：

```sh
python3 migrate.py
```

默认写到 `~/.local/share/bili-rs/migrated-sessions/pi/`，可用 `--output /path/to/empty-directory` 指定 `pi/` 的父目录。不要指向正在使用的 Rust 数据目录。逐会话提交、回读核对，每 100 个会话报告进度。中断后可用相同参数重跑：已导入的相同会话会复核，已变化或已继续对话的目标不会覆盖。若迁移期间源数据发生变化，请停止写入源库，换空目录重试。

- 保留原 Session ID、当前分支、消息引用、活动 T1–T3 摘要和其依赖块、累计请求和 Token 计数。用 `retrieve_raw` 读取折叠的文字，用 `decompress` 展开。图片原件仍依赖 Pi JSONL，不要删除原文件。
- 不导入无关的退役块、其他分支的压缩状态、旧插件归档文件或逐请求计费日志。旧的命中率、节省量、历史展开次数不能完整重建。首次同步前窗口大小是估计值。

## 3. 用副本试一次

先停用原版扩展，按[源码安装指南](install.md)安装新版插件。下面以默认数据目录为例，**复制**一个已通过检查、带活动摘要的 JSONL 到 Pi 会话目录之外，避免试聊追加到原会话。用独立 Socket，防止连上已运行的引擎：

```sh
trial=$(mktemp -d)
cp /path/to/original.jsonl "$trial/test.jsonl" &&
BILI_SESSIONS_DIR="$HOME/.local/share/bili-rs/migrated-sessions" \
XDG_STATE_HOME="$trial" pi --session "$trial/test.jsonl"
```

输入 `/acp` 核对活动摘要，不需要发消息。试聊会正常调用模型，也会改变迁移库；如果只想试验，可在第 2 步用单独的 `--output` 创建测试库。退出后等该引擎空闲 5 分钟自动关闭。

## 4. 确认后切换

退出所有使用 bili-rs 的 Pi，等引擎停止。将以下设置加入平时启动 Pi 的 shell 环境（自定义 `--output` 时使用相同的绝对路径，**不要再加 `/pi`**）：

```sh
export BILI_SESSIONS_DIR="$HOME/.local/share/bili-rs/migrated-sessions"
```

回原项目执行 `pi --session 原会话ID`，或直接指定原 JSONL 的绝对路径。也可以 `pi -r` 选择旧会话。**不要 Fork**，它会创建新 ID。

切换目录不是合并两个 Rust 库。要切回先前的 Rust 库，退出 Pi、等引擎停止，撤销上述环境设置后重启。如果改回原版，先停用 bili-rs 并恢复原版使用的环境变量。切换不会同步两边后来新增的压缩记录。
