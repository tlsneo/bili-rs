# bili-rs · Pi 长会话上下文管理

[English](README.md) · **简体中文** · [下载](https://github.com/tlsneo/bili-rs/releases) · [Pi 使用指南](plugins/pi/README.md) · [性能实测](docs/rust-session-performance-results.md) · [MIT](LICENSE)

**bili-rs 帮助 Pi 编程助手减少每轮重复发送的历史消息，需要时还能找回原文。** 它由一个 Pi 扩展和一个本地 Rust 引擎组成。Pi 仍然负责调用模型、保存原始对话，扩展只调整每轮发给模型的上下文。

比如，排查一次构建失败读了几千行日志。修好后，模型可以把这段排查过程折叠成「失败原因、改了什么、如何验证」。接下来写功能时，不必每轮再发整份日志。后来要核对某条报错，可以只展开那一段，继续在同一个会话里工作。

## 解决了什么问题？

| 使用 Pi 时遇到的问题 | bili-rs 的做法 |
| --- | --- |
| 文件、日志和工具输出挤占上下文窗口 | Rust 提醒哪些范围适合折叠，当前模型决定是否折叠并撰写摘要。引擎校验后，用摘要替代已完成的部分，给当前任务留出空间。 |
| 模型没有主动压缩，上下文快装不下了 | [发送前预检](plugins/pi/README.md#发送前预检与费用)可自动调用当前模型生成摘要，会额外消耗 Token。上游报超限且 Pi 允许继续时，扩展可缩小上下文后重试一次。 |
| 摘要漏掉了关键细节 | 模型可用 `search_context` 搜索活动摘要，再用 `decompress` 让指定段落的原文从下一轮起重新出现。折叠不会改写 Pi 的原始记录。 |
| 发给模型的内容变短了，本地仍在反复处理整段历史 | 首次同步后，正常追加时扩展只向 Rust 发送新增消息。引擎单独保存每条消息，更新用量时不重写整个会话。 |
| 旧会话越积越多，占用内存和磁盘 | 引擎将相同正文去重、压缩后保存在本地。缓存超出预算时，优先释放空闲会话占用的内存，需要时再从磁盘读取。 |
| 同一项目同时跑多个 Agent，担心串会话或互相阻塞 | 多个 Pi 共享一个本地 Rust 进程，按 Pi 的 Session ID 隔离上下文。同一会话按序处理，不同会话可以并行；目录相同也不会合并历史。 |

## 安装到 Pi

**新机器上直接编译安装：** 见[源码安装指南](docs/install.md)，包含可复制的安装命令、自动启动原理、验证和更新步骤。

**使用预编译包：** 安装好 Pi，停用原版 `billion-context`（如已启用）。从 [GitHub Releases](https://github.com/tlsneo/bili-rs/releases) 下载 macOS ARM64、Linux x86_64 或 Linux ARM64 对应的 `.tar.gz`，解压后在上级目录执行：

```sh
pi install ./bili-rs-pi
```

保留解压目录，重启 Pi，发一条消息后输入 `/acp` 查看上下文、折叠和用量。发行包内置 Rust 引擎，首次使用自动启动。无需编译，也无需更换模型服务。见[底栏与配置说明](plugins/pi/README.md)。

## 长会话的本地开销

在 Apple M2 Max 上使用合成数据复测，保持活动窗口规模相同：

- **增量写入**：已折叠 200 条和 10 万条历史时，Rust 追加一条消息并落盘的 P95 分别为 **5.06 ms** 和 **6.16 ms**。64 个会话并发追加时，大小两组的 P95 均低于 **24 ms**。
- **空闲内存**：另一次 HTTP 压测中，320 个会话用相同正文完整重发 12 轮，优化前后 Rust 代理的空闲 RSS 从 **1,085.6 MiB 降至 84.6 MiB**。

这些是 Rust 端的测量，不是 Pi 的端到端延迟或内存上限。Pi 在调用扩展前仍可能复制历史；重开会话、编辑历史或切换分支时也需要重新核对。详见[测试方法与边界](docs/rust-session-performance-results.md)。

## 给 Rust 开发者

本仓库基于 [`MoRanYue/billion-context-rs`](https://github.com/MoRanYue/billion-context-rs)，沿用 [`ranxianglei/billion-context`](https://github.com/ranxianglei/billion-context) 的消息引用、分层折叠和压缩提醒机制。这里重点改进了 Pi 接入、增量存储和多会话并发。下文介绍可单独嵌入的 Rust 内核，工具接口与 Pi 扩展有所不同。

```
billion-context/               纯引擎：消息 → 引用 → 折叠 → 恢复，零 IO、零异步、零 unsafe
billion-context-wire/          协议层：Anthropic / OpenAI 的请求与响应类型
billion-context-tool/          工具层：把折叠/恢复包装成模型可直接调用的 tool
billion-context-proxy/         可选 axum 宿主：/bili 转发、插件 API、管理端点、Pi 本地服务
plugins/pi/                    单独安装的 Pi 扩展，通过 Unix Domain Socket 同步上下文
```

只有 [`billion-context` 内核](billion-context/README.md) 的默认构建是零依赖、同步且禁止 `unsafe` 的。`serde` 与分词器是可选功能。

[架构决策](docs/adr/0001-pi-local-context-engine.md) · [实施方案](docs/rust-session-performance-plan.md) · [发布流程](RELEASING.md)

---

## 一、七条设计判断

这几条决定了 API 的形状，不是风格问题。

### 1. `Config` 是纯数据，代码走 `Policy`

TS 的 `Config` 里塞着闭包（`shouldCompress`、`isToolFoldable`…），于是它既不能序列化，也不能跨进程传。这里拆成两半：

```rust
let config = Config::new(200_000);          // 纯数据，serde 往返
let session = Session::new(config).with_policy(MyPolicy); // 代码
```

`Policy` 的每个方法都有默认实现，宿主只覆盖真正需要的钩子。

### 2. `&mut self`，没有 `Arc<Mutex<Session>>`

会话状态是排他的。Rust 里把它做成 `Send` 的值，由持有者独占，而不是内部加锁——需要并发就 `fork()`（拷贝开销是几个 map + 一个短 vector）。

```rust
let snapshot = session.fork();   // 之后互不影响
```

### 3. 引擎不跑循环，宿主驱动

TS 版是 `while (round < 10) { call model; apply }`——引擎自己发请求。Rust 版把循环翻出来：

```rust
let mut step = engine.begin(input);
loop {
    let reply = llm.call(&step.messages).await?;      // 你的异步
    match engine.resume(input, &reply.requests) {
        Next::Send(next) => step = next,
        Next::Done(turn) => break turn,
        Next::Exhausted(turn) => break turn,
    }
}
```

引擎不知道有异步、不知道有网络，也就没有 `async fn` 污染和 `dyn Future` 装箱。

### 4. 失败是值，不是异常

批量折叠里一条 ref 过期，不能丢掉另外九条。所以返回 `Applied`，逐条报结果：

```rust
pub struct Applied {
    pub blocks: Vec<BlockId>,          // 成功的
    pub errors: Vec<RangeError>,       // 失败的，逐条带 kind + detail
    pub tokens_compressed: u32,
    pub partial: bool,
}
```

`RangeErrorKind` 的每个变体都带 `hint()`，直接喂回模型——这是自愈回路的一部分，不是给人看的日志。

### 5. 引用是 newtype，不是 `u32`

```rust
MsgRef::new(1)          // Some(m00001)
BlockId::new(1)         // Some(b1)
MsgRef::parse("m00003") // 模型的输出也能解析
```

`MsgRef` 和 `BlockId` 都是 `1..=9_999_999` 的非零值，`m00001` / `b1` 是它们唯一的 wire 形态。编号永不复用——模型引用一个已经死掉的编号是合法的，它会得到 `UnknownRef` 提示，而不是被静默忽略。

### 6. 内核不碰内容存储

摘要存在 `Block` 里，但**原始消息**不存——那是宿主的事（TS 版是 `ContentStore`，Rust 版是 `Retrieval` 回调给宿主）。内核只保证"摘要 → 原文"的映射能重建，怎么存由你决定：文件、SQLite、对象存储都行。

### 7. 渲染与逻辑分离

`process_turn` 只做投影和计数；`<acp tokens="…">m00001</acp>` 这层包装由 `render` 策略控制，也可以完全关掉自己渲染。内核给出的 `Turn` 里，消息的 id 和 token 快照是权威的，字符串格式不是。

---

## 二、一次完整调用

```rust
use billion_context::{Boundary, CharsAsTokens, CompressRequest, Config, MsgRef,
               RenderStrategy, RequestedRange, Session, TurnInput};

let mut session = Session::new(Config::new(200_000)).with_estimator(CharsAsTokens);

// 1. 投影：分配引用、算出可折叠区间、判断是否该提醒
let turn = session.process_turn(TurnInput {
    messages: &history,
    token_count: estimate(&history),
    render: RenderStrategy::All,
    now: now(),
});

// 2. 模型看到了 turn.messages，可能收到 turn.nudge
//    它回答"把 m00012-m00030 折掉，摘要如下"
let applied = session.apply_compression(CompressRequest {
    ranges: vec![RequestedRange {
        start: Boundary::Message(MsgRef::new(12).unwrap()),
        end:   Boundary::Message(MsgRef::new(30).unwrap()),
        topic: Some("build setup".into()),
        summary: "…".into(),
    }],
    now: now(),
});

// 3. 下一回合：模型看到摘要，原消息仍在 history 中，编号保持不变
let turn = session.process_turn(TurnInput { messages: &history, .. });

// 4. 按消息编号查找覆盖它的摘要和范围，不返回原消息
let hits = session.retrieve(&[MsgRef::new(12).unwrap()]);

// 5. 需要原文时，撤销对应的折叠，下一轮再从 history 投影
if let Some(hit) = hits.first() {
    session.decompress(&[hit.block]);
}
```

### 谁来改写消息数组：`ViewMode`

一次折叠意味着「m00001–m00004 现在是块 b1」，但块不是消息——总得有人把这句话变成一个消息数组。两种做法都合法，产出却不同，所以它是个显式开关而不是隐含行为：

```rust
// 默认：内核交付可直接发送的视图——覆盖的消息被丢弃，换成一条持有摘要的 carrier
let session = Session::new(cfg);

// 或者：内核不动数组，只通过 blocks 报告覆盖关系，改写交给宿主
let session = Session::new(cfg).with_view_mode(ViewMode::Host);
```

`ViewMode::Host` 是上游 TS 内核的模型，此时 `turn.messages` 仍包含被折叠的原文（只是打上了 `<acp …>` 标签）。

### 无状态宿主的坑

宿主每回合重发整段 transcript 时，已折叠的原文会带着**新的 message id** 回来。内核靠内容指纹认领它们（`reconcile` 节点），把它们映射回原来的 id 再 prune 掉——否则压缩等于没做。这一条在 `lib.rs` 的 `resent_originals_are_reconciled_not_double_counted` 里锁死。

指纹只在**折叠那一刻**登记（`apply_one`），因为那时"哪些内容进了块"是确定的；对活消息建索引会把两条内容相同的活消息搞混。

反过来，**从不重发折叠原件**的宿主（自己做了 surface 替换的那种）应该关掉它：

```rust
let session = Session::new(cfg).with_reconcile(false);
```

它本来就没有东西可归一，而按内容归一反而有把两条内容相同的活消息并成一条的风险。`ViewMode::Host` 下这一项自动失效。

---

## 三、API 一览

| 类型 | 方法 | 说明 |
|---|---|---|
| `Session` | `new(Config)` / `try_new` | `try_new` 做配置校验，失败给 `Vec<ConfigError>` |
| | `with_policy` / `with_estimator` / `with_pipeline` | 覆盖钩子、分词器、节点序列 |
| | `process_turn(TurnInput)` | 唯一的热路径，同步、纯 |
| | `apply_compression(CompressRequest)` | 逐条成败 |
| | `retrieve(&[MsgRef])` / `search(&str, n)` | 摘要查询 |
| | `decompress(&[BlockId])` | 撤销折叠，原文回到视图 |
| | `status()` / `state()` / `fork()` | 观测与快照 |
| `Engine` | `begin` / `resume` / `round` / `with_max_rounds` | 宿主驱动循环 |
| `pipeline` | `default_pipeline()` / `Node` | 13 个节点，可替换 |
| `persist` | `to_json` / `from_json` / `save` / `load` | 版本化快照，引用按 wire 形态存 |
| `billion_context_wire` | `Message` / `Block` / `Usage` / `OpenAiUsage` | 未知字段保留、thinking 不解析、tool 参数不重序列化 |
| `billion_context_tool` | `definitions` / `parse_compress` / `render_compress` | 模型可调用的 `acp_compress` + `acp_retrieve` |

### 节点顺序（`pipeline_order_is_pinned` 锁死）

```
reconcile-live-ids → assign-refs → sync-blocks → prune → ccr-store
  → absorb-hide → crush → absorb-prompt → filter → hide-compress-calls
  → recommend → nudge-inject → emergency-truncate
```

前三个是"记账"，中间是各种吸收/折叠，最后三个是"决策 + 注入 + 兜底"。

`absorb-*`、`crush`、`ccr-store` 在这个移植里是**有意的空实现**：它们需要模型调用或内容存储，纯内核给不了。参考配置里它们本来就 `enabled: false`，所以默认行为与上游一致；宿主实现了对应钩子再打开。

### 默认配置（与 TS 版逐值一致）

| 项 | 值 |
|---|---|
| tier2 / tier3 触发 | 1000 / 2000 tokens |
| nudge 区间 | 45% ~ 75%，每 5 轮一次，第 15 轮起强制 |
| 折叠门槛 | 区间 ≥ 5000 字符，摘要 50 ~ 20000 字符 |
| 保留近期 | 3 条消息 / 5000 tokens |
| 紧急截断 | 95% 水位，连续 3 次无效则硬截 |
| 引用上限 | `m00001` ~ `m9999999`，`b1` ~ `b9999999` |

---

## 四、接进 agent 循环（`billion-context-tool`）

模型看不到你的 `Session`。独立的 `billion-context-tool` 提供五个工具定义，宿主负责执行。

```rust
use billion_context_tool::{definitions, parse_compress, parse_retrieve, render_compress, render_retrieval};

// 1. 注册工具（把 JSON schema 交给 provider）
let tools = definitions();

// 2. 模型调了 acp_compress
if call.name == billion_context_tool::COMPRESS {
    match parse_compress(&call.input) {
        Ok(ranges) => {
            let applied = session.apply_compression(CompressRequest {
                ranges, now: now(),
            });
            // 成败一起回给模型：成功的别重折，失败的按 hint 重试
            tool_result(render_compress(&applied.blocks, &applied.errors))
        }
        // 形状错误（ref 打错、start 在 end 后面）在本地就挡掉
        Err(error) => tool_result(error.to_string()),
    }
}
```

两个刻意的设计：

- **schema 本身就是 prompt。** 折叠规则、ref 格式、摘要长度全写在 `description` 里，因为模型对工具描述的注意力远高于 4 万 token 之外的 system prompt。
- **拒绝是指导，不是 400。** 失败区间回的是「m00099 不在当前视图里，换一个」，模型下一轮会自己改；回 HTTP 错误就是死一回合。

## 五、精确 token 计量（可选）

内核自己不做分词 —— `TokenEstimator` 是宿主必须注入的那一项能力，默认实现
`CharsPerToken4` 只是启发式。它的误差不小，而且**误差符号随内容翻转**：

| 内容 | 真实 tokens | 启发式 | 误差 |
| --- | ---: | ---: | ---: |
| 英文散文 241 字 | 45 | 61 | +35.6% |
| 中文散文 90 字 | 58 | 85 | +46.6% |
| 中英技术混排 140 字 | 65 | 59 | −9.2% |
| Rust 代码 273 字 | 101 | 69 | −31.7% |
| JSON 168 字 | 67 | 42 | −37.3% |
| 工具日志 182 字 | 60 | 46 | −23.3% |

中文实际约 **0.64 token/字**（不是 1.0），代码约 **2.7 字/token**（不是 4.0）。
两个方向的偏差抵消不了，任何单一缩放系数都修不好。

需要精确值就打开 `hf-tokenizer` feature —— 它把 `deepseek-recipe-encoding`
（DeepSeek 官方的 prompt 编码库）接到同一个 trait 上，内核一行不改：

```toml
[dependencies]
billion-context = { path = "../billion-context", features = ["hf-tokenizer"] }
```

```rust
use billion_context::tokenizer::HfTokenizer;

// 词表不随 crate 发布（6 MB、归模型所有），按部署的模型取对应的那份
let tokenizer = HfTokenizer::from_file("assets/tokenizer.json")?;
let session = Session::new(Config::new(1_000_000)).with_estimator(tokenizer);
```

**词表由你选，不写死。** `tokenizer.json` 是 HuggingFace `tokenizers` 的格式，
主流模型家族都会发布，所以 `HfTokenizer` 对任何一份词表都成立 —— DeepSeek 只是
它实测过的那份。DeepSeek 自己按模型家族发布、MIT 授权，在
[`deepseek-recipe`](https://github.com/deepseek-ai/deepseek-recipe) 的
`static/tokenizers/` 下：`v4/` 对应 DeepSeek-V4-Pro，`v41/` 对应
DeepSeek-V4-Flash-Vision-Exp。

四点要注意：

- **词表必须匹配实际服务的模型。** 拿错词表对某些内容比启发式还差，所以这是
  部署决策，不该做进内核默认值。
- **它只让「文本 → token」精确，不让「消息 → prompt」精确。** 内核逐条计数再
  求和，而模板的 role 标记、工具定义 schema、渲染出来的 `<acp …>` 标签都不属于
  任何一条消息的正文。这部分是几百到几千 token 的固定开销：在 1M 窗口里是噪声，
  在 128k 窗口里是几个百分点。
- **代价**：`tokenizers` 会带进 `hf-hub`/`ureq`/`rustls`/`esaxx-rs`，冷编译约
  22 s，二进制增加数 MB。所以它是 `billion-context` 的一个**可选 feature**：默认构建
  一个依赖都不加，`cargo test` 也不碰它。
- **有一个全局副作用**：`deepseek-recipe-encoding` 打开了
  `serde_json/preserve_order`，而 Cargo feature 是全局相加的 —— 开这个 feature
  会把你整个依赖图里 `serde_json::Value` 的 map 从 `BTreeMap` 换成 `IndexMap`。
  通常无害，但如果有代码依赖 `Value` 会重排键（或依赖那个更小的 map），行为会变。
  这也是 `billion-context-wire` 那条 `value_round_trip_reorders_keys_and_changes_bytes`
  用例在开 feature 后会打印 skip 而不是通过的原因：重排风险消失了，不是被修好了。
  介意这点就跳过这个 feature，直接基于 `tokenizers` 自己实现 `TokenEstimator`
  —— 计数文本时两条路结果一致，而 `tokenizers` 不动 `serde_json`。

计数本身有缓存：每条消息在**第一次分到 ref 时**计一次，写进
`state.token_snapshot` 后不再重算（重算会让渲染出来的标签字节变化，把上游前缀
缓存打掉）。所以精确分词器每轮只为**新消息**付钱 —— 实测 865 ns/token，
一条 4k token 的新消息约 3.5 ms。

这个缓存也意味着**换分词器是一次迁移**：`token_snapshot` 随状态一起持久化，
老消息的旧计数不会因为换了 estimator 而重算。真要中途切换，得清空已存的
`token_snapshot`（或整体重算一遍），否则同一份状态里会混着两种口径。

### 自己实现 TokenEstimator

`TokenEstimator` 是一个方法的 trait，十几行就能实现。用别的技术栈计数
（`tiktoken-rs`、sentencepiece 绑定、你为了别的目的已经持有的分词器）就直接实现
它，完全不碰 `hf-tokenizer`：

```rust
use billion_context::{Config, Session, TokenEstimator};

struct TiktokenEstimator { bpe: tiktoken_rs::CoreBPE }

impl TokenEstimator for TiktokenEstimator {
    fn count(&self, text: &str) -> u32 {
        self.bpe.encode_ordinary(text).len() as u32
    }
}

let session = Session::new(Config::new(128_000))
    .with_estimator(TiktokenEstimator { bpe });
```

`with_estimator` 收 `impl TokenEstimator`，而下面几种形状内核已经替你实现了，
不用自己包一层：

| 你手里有 | 直接传 |
| --- | --- |
| 具体类型 | `with_estimator(MyEstimator)` |
| `Arc<dyn TokenEstimator>` | 同上（已 `impl TokenEstimator for Arc<T>`） |
| `Box<dyn TokenEstimator>` | 同上 |
| 一个闭包 | `with_estimator(FnEstimator(\|t: &str\| ...))` |

闭包要 `FnEstimator` 包一层、而不是裸 `impl Fn` blanket impl，是因为 `Arc<F>` 和
`Box<F>` 自己也实现了 `Fn` —— 裸 blanket impl 会和上面两个实现重叠，直接过不了
coherence。

## 六、验证

```
cargo test                                        # 52：31 + 4 + 10 + 5 + 2 doctest
cargo test --features hf-tokenizer                # 59：再加 5 个分词用例与 2 个 doctest
cargo run --example basic                         # 完整走一遍
cargo clippy --all-targets                        # 无警告（两种配置都跑）
```

精确分词的那 5 个用例需要词表，缺了就自动跳过并打印一行提示：

```
cd billion-context && ..\assets\fetch-tokenizer.ps1      # 拉 6 MB 词表到 assets/
```


测试覆盖的是机制本身，不是覆盖率：编号不复用、折叠后原文消失而编号存活、重发的原文被认领而不是重复计入、reasoning 块逐字节不变、部分失败保住成功的部分、轮数上限能终止固执的模型、工具参数里打错的 ref 能被指到具体字段。

### 差分测试

自测只能证明「自己和自己一致」。真正的正确性基准是上游 TS 内核，所以有一套
差分测试（`diff/`）：同一份 scenario 喂给两边，各输出同形 canonical JSON，逐字段
diff。

```
cd D:\GITHUB\billion-context
node --import tsx D:\GITHUB\billion-context-rs\diff\run-ts.mts \
     D:\GITHUB\billion-context-rs\diff\scenario-a.json D:\GITHUB\billion-context-rs\diff\out-ts.json

cd D:\GITHUB\billion-context-rs
cargo run --offline -q --example diff_harness -- diff\scenario-a.json diff\out-rust.json
cd diff && node compare.mjs out-ts.json out-rust.json 500
```

当前 **0 处差异**（5 轮 `processTurn` + 2 次 `applyCompression` + `decompress` + `status`，
含 `view` / `refs` / `blocks` / `nudge` 全部字段）。这套测试抓出了 9 个自测发现不了的
缺陷，其中「块吸收根本没实现」「折叠后丢首条 user 消息」是纯逻辑错误。细节见
[`diff/REPORT.md`](diff/REPORT.md)。

分词器单独有一套，因为它引入的是**数字来源**而不是新逻辑——分歧不会崩，只会让每个
阈值悄悄挪位：

```
node diff/tok-ts.mts diff/tok-ts.json                 # 语料 + TS 参考值
cargo run --example tok_diff -- diff/tok-ts.json diff/tok-rust.json
node diff/compare-tok.mjs diff/tok-ts.json diff/tok-rust.json
```

73 条语料（含 CJK 每个区间的边界、非 BMP 的 emoji 与 U+20000、组合字符、纯空白）
**逐值 0 处不一致**。再往上一层，两边注入同一个合成计数器重跑整个 scenario：注入
本身会改变 60 个字段，而两边的结果仍然 **0 处差异**——证明计数器不是只在某一处生效。
其中一条容易踩的坑：JS 的 `text.length` 是 UTF-16 单元数，Rust 侧必须用
`ch.len_utf16()` 累加，用 `chars().count()` 在含 emoji 的文本上直接差一倍。

---

## 七、工具调用（包括并行调用）

一条 `Message` 只装一个 `Content`。所以 provider 的一条约含有 **N 个 `tool_use` 块**的消息
（一次发起三个 grep），在核心里就是 N 条消息：

```rust,ignore
// Anthropic：一条 assistant 消息，三个 tool_use 块。
// 核心：三条消息，每块一条。身份是 call id，不是数组位置。
let mut history = vec![Message::text("u1", Role::User, question)];
for call in calls {
    history.push(Message::tool_call(call.id.clone(), call.name, call.call_id, call.arguments));
}
```

拆开之后有两件事仍然成立，而它们才是要紧的：

- **配对**。结果靠 `call_id` 找自己的调用，不靠数组位置。`turn_groups` 会把整个 burst
  （reasoning run + 连续所有 assistant 动作 + 这些 call 指向的全部结果）收进**同一组**，
  所以并行的一批要么一起折、要么都不折。结果的顺序无关紧要。
- **可折叠**。范围可以跨过这些调用和它们的结果：它们是普通的可折叠内容，
  `apply_compression` 会为这一轮生成一条摘要。

拆开不是免费的——宿主把投影还给 provider 时，得把这 N 条重新合并成一条 assistant 消息，
否则 Anthropic 直接拒绝、OpenAI 丢掉批次形状。`billion-context-wire` 直接建模了线格式
（`Content::Blocks(Vec<Block>)`，含 `Block::ToolUse`），而它**不依赖**核心 crate，
所以这个拆分/合并适配器属于宿主，跟"当前对接的是哪家 provider"这个知识放在一起。

两个值得知道的细节：

- **调用不是散文**。它的 arguments 是宿主将要执行的用户意图，所以折叠从不改写它们
  （`Content::foldable_text` 对 `ToolCall` 返回 `None`）。但它照样参与计量——
  `Content::tool_arguments` 是池子、范围、消息指纹所度量的东西，因为那才是 provider 计费的字节。
- **调用是可折叠内容**。它可以被*摘掉*，尽管不可以被*改写*。早先一版把它当成 hole——
  结果配对不变式把每一对都读成"被拆开"，于是撤掉每一个工具结果，
  工具密集的对话最后只剩调用之间那些散文可折，而那恰恰是最需要折的对话。

和媒体保护一样，配对保护是**建议而非否决**：推荐器绝不建议一条会拆散配对的范围，
但 `apply_compression` 不会拒绝调用方自己点名的范围。如果你的模型自己写范围，请自行检查：

```rust,ignore
use std::collections::HashSet;

let calls: HashSet<&str> = span
    .iter()
    .filter(|m| m.role == Role::Assistant)
    .filter_map(|m| m.content.tool_call_id())
    .collect();
let results: HashSet<&str> = span
    .iter()
    .filter(|m| m.role == Role::Tool)
    .filter_map(|m| m.content.tool_call_id())
    .collect();
assert_eq!(calls, results, "a range must take a call and its result together");
```

宿主一旦开始拆分消息，还会碰到两件事：

- **渲染标签会压在 arguments 上。** `RenderStrategy::All` 把标签盖在消息所携带的载荷上——
  arguments 也不例外，这与 TypeScript 内核逐字节一致——于是载荷变成
  `<acp tokens="4" type="grep">m00002</acp>\n{"q":"alpha"}`。如果你要把它解析成
  provider 的 `tool_use` input，先调 `strip_ref_tag`；如果你希望内核根本不碰结构化内容，
  改用 `RenderStrategy::TextOnly` 渲染。
- **id 可能指代的是"投影"而不是"消息"。** 把一条 provider 消息拆成内容块的宿主，
  会把碎片命名为 `base#c0`、`base#r0`（即 TypeScript 内核的 `baseIdOf` 约定）。
  覆盖判定、内容索引、块存活、截断预算四处都按 `MessageId::base` 比较，
  所以折掉其中一片，下一轮该原件其余碎片也会一起消失。怎么命名随你，但同一条原件要共用一个 base。

---

## 八、哪些功能不在独立内核中？

- **异步适配**：`Engine` 已经是宿主驱动的，包一层 `async` 是薄胶水，没必要进内核。
- **TS 版的 cache ledger**（前缀缓存账本）：属于代理层的观测逻辑，不属于压缩内核。`billion-context-wire` 里只保留了它依赖的"保序序列化"。
- **原文存储**：`retrieve` 只返回摘要和它替换的区间；原文在宿主手里，怎么存（文件 / SQLite / 对象存储）由你决定，内核不替你选。
- **可选的变换族** —— `ccr-store`、`absorb-hide`、`absorb-prompt`、`crush`、`messageFilters`，以及只为给它们把关而存在的 `pre-transform-snapshot` / `view-latch` 这一对。它们在参考内核的默认配置里**全部是 `enabled: false`**，所以默认配置下有没有它们行为完全一致；差分测试跑的就是默认配置，四个场景 0 差异。没移植的原因是每一个本身都是一个功能（光 `crush.ts` 就有 53 KB 的日志/堆栈/JSON 启发式），而且只要这些变换一个都不存在，view-latch 就没有可扣留的东西。真要用哪一个，说一声 —— 它要插入的形状（`Node`、`State`、`Effects`）都已经是公开的。

