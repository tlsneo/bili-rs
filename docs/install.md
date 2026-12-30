# 在新机器上从源码安装 bili-rs

适用于 macOS 和 Linux。**安装一次，以后在任意项目里运行 `pi` 即可。** Pi 插件按需启动本机 Rust 引擎，不需要手动启动服务，也不需要单独安装 redb。

## 1. 准备环境

确认这台机器上的 Pi 能正常对话，并已安装 Git、[Rust 稳定版](https://rustup.rs/) 和系统编译工具（macOS 用 Xcode Command Line Tools，Ubuntu / Debian 用 `build-essential`）。

```sh
pi --version
git --version
cargo --version
```

如果正在使用原版 `billion-context`，请先用 `pi config` 停用原版扩展，避免两个插件同时注册 `compress`。如果是通过 `pi install npm:billion-context` 安装的，也可以执行 `pi remove npm:billion-context`。**不用删除旧数据库**，新版不会自动导入或覆盖它。如需保留原版的压缩状态，请在继续旧会话前阅读[离线迁移指南](migrate.md)。

## 2. 首次安装

用平时运行 Pi 的用户执行下面整段命令。已经安装过的机器请直接看[更新](#更新)。

```sh
git clone --depth 1 https://github.com/tlsneo/bili-rs.git "$HOME/.local/opt/bili-rs" &&
cd "$HOME/.local/opt/bili-rs" &&
cargo build --release --locked -p billion-context-proxy &&
pi install ./plugins/pi
```

`pi install` 将本地插件路径登记到当前用户的 Pi 配置中，不会复制源码。**请保留 `~/.local/opt/bili-rs/` 和其中的 `target/release/`。**

## 3. 验证

回到自己的项目目录，启动一个新的 `pi` 会话。支持扩展状态的底栏会显示：

```text
📦 ACP C0 D0 R0 │ T1:0 T2:0 T3:0 │ ↓0
```

发一条消息，等模型回复后，在 Pi 中输入 `/acp`。能看到 `Context`、`Folded` 和 `Saved` 就说明插件已连上引擎。新会话还没有压缩过，计数为 0 是正常的。

## 谁启动 Rust 引擎？

Pi 开始会话时，插件先通过 `~/.local/state/bili-rs/pi.sock` 请求工具列表。已有引擎就直接复用；如果服务未运行，插件会在后台启动 `~/.local/opt/bili-rs/target/release/billion-context-proxy pi`，等它就绪后重试。多个 Pi 会话共享引擎，数据按 Session ID 隔离。所有客户端断开且连续 5 分钟没有新连接后，引擎自动退出。

如果 `/acp` 不可用，先用 `pi list` 确认插件已注册。若插件报告找不到引擎，检查 `~/.local/opt/bili-rs/target/release/billion-context-proxy --version`。如果 Cargo 使用了自定义构建目录，可将 `BILI_RS_BIN` 设为该可执行文件的绝对路径，再启动 Pi。

## 更新

**从 0.2.2 升级到 0.2.3：** 新版能读旧 Rust 数据，但旧版不能读新写入的压缩索引和归档。如需保留回退能力，请先退出所有 Pi 会话，等引擎停止，再备份整个会话目录（默认 `~/.local/share/bili-rs/sessions/pi/`），不要只复制 `sessions.redb`。升级不会自动重写旧数据或缩小已有库文件。

退出所有使用该引擎的 Pi 会话后，在实际安装目录执行（以下沿用首次安装示例）：

```sh
cd "$HOME/.local/opt/bili-rs" &&
git pull --ff-only &&
cargo build --release --locked -p billion-context-proxy
```

不需要再次执行 `pi install`。重新编译不会替换正在运行的进程，等旧引擎自动退出后再启动 Pi，插件就会加载新版。

## 卸载

```sh
cd "$HOME/.local/opt/bili-rs" && pi remove ./plugins/pi
```

卸载只取消插件注册，不删除 Pi 原始对话或 `~/.local/share/bili-rs/sessions/pi/` 下的数据库和归档。要切回原版，可在 `pi config` 中重新启用它；如果之前已移除，执行 `pi install npm:billion-context`。

更多信息：[底栏、数据目录与配置](../plugins/pi/README.md)。
