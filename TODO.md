# bili-rs 后续 TODO

> 对照基准：原版 `billion-context@0.1.219`，源码树 `refers/billion-context-v0.1.219/`，提交 `9c4e7d4b`。这里引用的是原版实现和回归测试的位置；`refers/` 仅作只读参考，不修改。
>
> 状态：`[ ]` 待实现；`[~]` Rust 已有部分能力，需按原版补齐；`[x]` 当前项目已完成，不再重复做。

## 0. 当前已完成的基础能力

- [x] Pi 插件通过 UDS 接入 Rust、按 Pi 原生 Session ID 隔离、增量同步和重启恢复：`plugins/pi/context.ts::projection`、`billion-context-proxy/src/session_store/pi_turn.rs::pi_turn`。
- [x] Pi 已接管会话后取消 Pi 自动 threshold/overflow compact，但保留手动 `/compact`：`plugins/pi/index.ts` 的 `session_before_compact`；原版对应 `refers/billion-context-v0.1.219/src/agent/pi.ts:1351-1395`。
- [x] 多层摘要的可见范围合并、跨层级自动拆分、不可恢复媒体保护：`billion-context/src/session.rs::fold_plan`、相关回归测试。
- [x] 迁移旧 TS SQLite + Pi JSONL 到独立 redb，并做冷启动校验：`migrate.py`、`billion-context-proxy/src/session_store/pi_import.rs`。
- [x] 按需原文读取、重启后继续使用：`retrieve_raw`、`billion-context-proxy/src/session_store.rs` 的归档读取路径。

## 1. 第一优先级：压缩失败不能把会话卡死

这一组直接针对“推荐范围 → 压缩失败 → 模型重复重试”的生产问题。每项都要先做 TS 对照测试，再加 Rust 回归测试。

| 顺序 | TODO | 原版实现位置 | 原版回归测试 | 状态 |
|---:|---|---|---|---|
| 01 | **同一范围重复失败提示**：第 2 次相同失败明确要求不要原样重试，并记录失败原因 | `refers/billion-context-v0.1.219/src/stream.ts:149-210, 1068, 1571-1572, 1614-1617, 1681-1685, 1797-1799, 1866` | `refers/billion-context-v0.1.219/tests/issue847-compress-failure-guards.test.ts` | `[x]` `billion-context-proxy/src/session_store.rs` 按会话保留最近 5 次范围失败和原因，实际折叠后清空。测试：同文件 `repeat_guard_matches_the_whole_batch_in_the_last_five_session_failures`、`billion-context-proxy/src/session_store/pi_turn.rs::repeated_compress_failure_survives_restart_but_not_a_real_fold` |
| 02 | **连续失败熔断**：同一会话 3 次整次失败后暂停普通提醒，不拦截有效调用；净省 ≥500 tokens 或距上次失败超过 10 分钟解除 | `refers/billion-context-v0.1.219/src/stream.ts:233-454, 1799-1831, 1866-1878`、`src/server/prepare-responses.ts:594-610`、`src/acp-status.ts:406-425`、`src/fold-reconcile.ts:237-251, 2706` | `issue2146`、`issue2432`、`issue3126`、`issue4812`、`issue7300`、`issue8193`、`issue8205` | `[x]` `billion-context-proxy/src/session_store/breaker.rs`；内核选中时只放行一次救急提醒。Pi 全量重发确认旧折叠原文全部失去锚点（至少 10 条非推理消息且无内容匹配）后，旧引用失败改为引导查询一次 `acp_status`。回归：`session_store/pi_turn.rs::breaker_*` |
| 03 | **推荐与执行共用预演**：推荐前调用和执行相同的 `projectUnit`/完整性判断，不再推荐必然被拒绝的范围 | `refers/billion-context-v0.1.219/kernel/src/recommend.ts:727-812`、`kernel/src/compress.ts:824-955` | `kernel/tests/issue3236-recommend-apply-consistency.test.ts`、`issue3371`、`issue5337`、`issue3406`、`issue3859` | `[x]` `billion-context/src/session.rs::FoldView::project` 由推荐和执行共用。每轮建一次索引，分批后逐个预检，剔除后不重新合并。服务端按会话顺序取范围，推荐遵循模型最小长度。回归：`each_recommended_range_applies_even_when_a_result_arrives_in_another_turn`、`recommended_span_counts_inserted_messages_in_view_order`、`model_policy_compress_knobs_reach_the_compress_path` |
| 04 | **覆盖完整性门**：原先被有效摘要覆盖的每条消息，合并后仍须有至少一个有效摘要覆盖 | `refers/billion-context-v0.1.219/src/stream.ts:1585-1617` | `tests/issue3322-coverage-regression-guard.test.ts`、`kernel/tests/issue4484-merge-coverage.test.ts` | `[x]` `billion-context/src/session.rs::FoldBatch::lost_coverage`、`Session::commit_compression`；丢失任一 ID 则整批回滚，其他有效摘要仍覆盖时放行。回归：`coverage_regression_rolls_back_the_batch_unless_an_active_sibling_covers_the_id` |
| 05 | **净收益门**：替换后整批估算 token 必须减少，否则不提交 | `refers/billion-context-v0.1.219/src/stream.ts:1620-1685` | `tests/issue1819-regurgitation-guard.test.ts`、`tests/refold-wiring.test.ts` | `[x]` `billion-context/src/session.rs::FoldBatch::rejection` 比较本次移除的原文及旧摘要与补回用户要求后的新摘要；持平或增长整批回滚，记录 `gate:no-net-shrink`，不计入熔断。回归：`billion-context-proxy/src/session_store/pi_turn.rs::net_shrink_checks_the_whole_batch_without_arming_the_breaker`、`billion-context-proxy/src/session_store.rs::a_fold_carries_the_user_intent_its_summary_dropped` |
| 06 | **批量压缩原子性**：候选摘要逐段非空、逐段限长、合计达下限；无法安全执行时整批回滚。失效引用、保护区和可安全撤回的工具轮次不阻塞其他范围 | `refers/billion-context-v0.1.219/kernel/src/compress.ts:726-955, 1838-1876`、`kernel/src/unit-projection.ts:591-861` | `issue3003`、`issue3859`、`issue3939`、`issue4484`、`issue4521`、`issue5789`、`issue5894`、`issue5919`、`issue6730`、`issue7596` | `[x]` `billion-context/src/session.rs::summary_length_errors`、`commit_compression`、`FoldView::fold_plan`。回归：同文件 `batch_lengths_*`、`unrepairable_merge_*`、`merging_a_split_archive_*`，`billion-context-proxy/src/session_store/pi_turn.rs::batch_refusal_survives_restart_and_protected_siblings_are_skipped`、`plugins/pi/smoke.test.mjs` |
| 07 | **重复/失败压缩调用清理**：老的失败 `compress` call/result 不应永久占据可见上下文；成功和必要的 receipt 继续保留 | `refers/billion-context-v0.1.219/kernel/src/protected.ts:18-125`、`refers/billion-context-v0.1.219/kernel/src/hide-consumed.ts` | `issue847`、`issue3769`、`issue4289`、`issue4348`、`issue4521`、`issue8122`、`issue8153` | `[x]` `billion-context/src/receipts.rs`、`recommend.rs`：失败与无效调用不再永久保护，实际折叠才清扫受影响的记录；旧成功记录只在归属明确时缩为恢复指针。回归：`compress_receipts_age_as_pairs_and_only_real_folds_sweep_the_suffix`、`signed_and_mixed_receipts_survive_a_sweep_on_the_wire`、`old_receipts_point_to_live_blocks_without_rewriting_pi_history`、`plugins/pi/smoke.test.mjs` |

## 2. 第二优先级：保护范围与长上下文安全

| 顺序 | TODO | 原版实现位置 | 原版回归测试 | 状态 |
|---:|---|---|---|---|
| 08 | **近期保护完整对齐**：`preserveRecentMessages`、`preserveRecentTokens`、最后用户消息、tool pair，以及 `protectedLatestTools` | `refers/billion-context-v0.1.219/kernel/src/protected.ts:127-190, 346-558`、`kernel/src/recommend.ts:95-160` | `protected-latest`、`protected-paths`、`protected-virtual-paths`、`issue2886`、`issue5109`、`issue5604` | `[x]` `billion-context/src/protected.rs`、`recommend.rs`、`billion-context-proxy/src/session_store.rs`：近期消息与 Token 取并集，保留最后用户请求；支持工具全量及按调用顺序、技能路径保留最新一对。回归：`billion-context/src/session.rs::existing_refs_stay_stable_but_cannot_fold_the_latest_tool_pair`、`billion-context-proxy/src/session_store/pi_turn.rs::latest_tool_pair_survives_restart_then_becomes_foldable`、`raw_resend_keeps_existing_stub_and_does_not_duplicate_artifact` |
| 09 | **大型工具结果的 recent 例外**：`read`、`bash`、`decompress`、`search_context` 等结果仍可立即进入可折叠范围 | `refers/billion-context-v0.1.219/kernel/src/protected.ts:127-190`、`kernel/src/recommend.ts:95-192`、`src/server/prepare-anthropic.ts:845-853` | `protect-recent`、`issue2886`、`never-preserve-recent-tools`、`issue5604` | `[x]` `billion-context/src/protected.rs::skips_recent`、`recommend.rs::protected_refs` 和 `billion-context-proxy/src/session_store.rs`：按工具名跳过两种近期额度，保留强制保护和配对。回归：`billion-context/src/session.rs::fresh_tool_exceptions_leave_both_recent_budgets_for_work`、`billion-context-proxy/src/session_store/pi_turn.rs::recent_tool_overrides_survive_a_cold_fold`；请求末尾保护见 `billion-context-proxy/src/anthropic.rs`、`plugins/pi/context.ts` 和 `plugins/pi/smoke.test.mjs` |
| 10 | **输出空间预留与发送前预检**：按模型 `maxOutput`/provider 规则预留上下文，超限前先走安全折叠或明确失败 | `refers/billion-context-v0.1.219/src/util.ts:613-783`、`src/server/handle.ts:3308-3349, 3805-3874` | `preflight-fail-fast.test.ts`、`preflight-compress.test.ts`、`issue4205-output-headroom-caliber.test.ts`、`issue1195-overflow-refold.test.ts`、`issue2952-preflight-tier-recovery.test.ts` | `[x]` `plugins/pi/preflight.ts`、`plugins/pi/index.ts`、`plugins/pi/context.ts`；`billion-context/src/session.rs::preflight_range`、`billion-context-proxy/src/session_store/pi_turn.rs` 冷读与并发校验、`plugins/pi/smoke.test.mjs`。按可见视图预检，必要时主动摘要；上游确认超限且 Pi 允许继续时最多重试一次 |
| 11 | **折叠前原子预检**：在提交 redb 前完成所有会改变可见视图的校验，避免先写入再发现 413/无收益 | `refers/billion-context-v0.1.219/src/stream.ts:1588-1687` | `issue1819-regurgitation-guard.test.ts`、`issue3322-coverage-regression-guard.test.ts` | `[x]` `billion-context/src/session.rs::FoldBatch::rejection`：按可见预览、保留的首条用户消息和完整摘要（含标题、Pi 编号）估算整批收益，提交前校验覆盖，保留未命中的截短预览。回归：`billion-context-proxy/src/session_store/pi_turn.rs::fold_preflight_prices_only_the_view_it_will_replace`、`billion-context-proxy/src/session_store.rs::host_prune_records_metrics_and_keeps_stable_refs`。上游实际限制仍由 10 处理 |
| 12 | **恢复后的原地重折叠**：`decompress` 后允许在满足完整覆盖条件时更新原 block，而不是只能创建新 block | `refers/billion-context-v0.1.219/kernel/src/refold.ts:16-94`、`kernel/src/compress.ts:1900-1935` | `kernel/tests/refold.test.ts`、`tests/refold-wiring.test.ts` | `[x]` `billion-context/src/session/refold.rs`、`billion-context/src/session.rs`：完整恢复且无新增内容时复用原编号、层级和覆盖，按旧摘要计算收益；部分覆盖不改写，混合范围按层合并。`billion-context-proxy/src/session_store/records.rs` 原位持久化。回归：`billion-context-proxy/src/session_store/pi_turn.rs::footer_keeps_totals_when_a_block_is_unfolded`、`plugins/pi/smoke.test.mjs` |
| 13 | **失效引用与恢复阶梯**：旧 block/branch/ref 不可用时给出当前可执行范围，并避免重复投递旧范围 | `refers/billion-context-v0.1.219/kernel/src/compress.ts:422-704`、`kernel/src/unit-projection.ts:708-797` | `issue3126-no-visible-context.test.ts`、`issue5656-single-shot-sidecar.test.ts` | `[~]` 已处理一部分 stale/consumed 范围，仍缺原版 recovery ladder |

## 3. 第三优先级：长期记忆可检索、可恢复

| 顺序 | TODO | 原版实现位置 | 当前差异 | 状态 |
|---:|---|---|---|---|
| 14 | **搜索所有摘要**：不仅搜索 active blocks，也搜索被更高层吸收的 inactive/consumed blocks | `refers/billion-context-v0.1.219/src/decompress-shared.ts:979-992` | 当前 `billion-context/src/session.rs::search` 只搜索 active blocks | `[ ]` |
| 15 | **原始消息全文搜索**：摘要没有命中时，搜索可按需读取的 folded originals | `refers/billion-context-v0.1.219/src/decompress-shared.ts:857-918` | 当前 `retrieve_raw` 能定点读取，但 `search_context` 不搜索原文 | `[ ]` |
| 16 | **分层恢复参数**：支持 one-level 与 `full: true`，并保持恢复结果可继续折叠 | `refers/billion-context-v0.1.219/src/decompress-shared.ts:220-249` | Rust `decompress` 目前只接收 block ID | `[ ]` |
| 17 | **大结果写文件**：恢复大量原文时支持 `toFile`，不把全文塞回模型上下文 | `refers/billion-context-v0.1.219/src/decompress-shared.ts:240-249` | Rust 目前只有 `retrieve_raw` 的 bounded text 路径 | `[ ]` |
| 18 | **图片恢复**：列出可恢复图片并按 `imageRef` 取回原始像素 | `refers/billion-context-v0.1.219/src/decompress-shared.ts:176-300`、`src/compress-tool.ts:224-235` | Rust 只保留图片 hash/占位符，没有等价 Pi tool | `[ ]` |
| 19 | **更细的 `/acp` 诊断**：显示 active/inactive、按 fold 的保存量、cache read/write 与失败原因 | `refers/billion-context-v0.1.219/kernel/src/compress-tools.ts:473-525`、`src/acp-status.ts:289` | Rust `/acp` 目前以汇总状态和累计数为主 | `[ ]` |

## 4. 第四优先级：Pi 生命周期一致性

| 顺序 | TODO | 原版实现位置 | 当前 Rust 对应位置 | 状态 |
|---:|---|---|---|---|
| 20 | **插件注册失败自动重试**：manifest/register 失败后，后续 agent/provider 事件按退避重试，不让 `ready=false` 永久失效 | `refers/billion-context-v0.1.219/src/agent/pi.ts:949, 1030-1049, 1717-1728` | `plugins/pi/index.ts:28-54`、`plugins/pi/client.ts:18-22, 86-95` | `[ ]` |
| 21 | **`/tree` 回退后重新注册工具**：Pi 从旧 transcript 恢复 loadout 后重新确认 Rust 工具存在 | `refers/billion-context-v0.1.219/src/agent/pi.ts:980-1014, 2200-2203` | `plugins/pi/index.ts:28-54`、`plugins/pi/context.ts:24-43` | `[ ]` |
| 22 | **Fork/clone 摘要继承**：验证父子消息交集后，在子会话第一次请求前复制父会话压缩状态；不满足证据时保持独立 | `refers/billion-context-v0.1.219/src/agent/pi.ts:1845-1857, 1934-1971, 2046-2054`、`src/fork-adoption.ts:9-24` | `plugins/pi/context.ts:141-157`、`billion-context-proxy/src/session_store/pi_turn.rs:9-16, 122-166` | `[ ]` |
| 23 | **配置兼容**：补齐 `protectedLatestTools`、`neverPreserveRecentTools`、`preserveRecentTools`、`minPressureBenefitTokens`、per-tier growth 等，并逐项验证默认值 | `refers/billion-context-v0.1.219/src/compress-settings.ts:79-99, 301-309, 372-442` | `billion-context-proxy/src/session_store.rs:697-713`、`billion-context/src/config.rs:45-59` | `[~]` 目前只映射少数压缩设置 |
| 24 | **状态/缓存诊断**：补齐按 fold 的 cache economics，而不只显示累计 token | `refers/billion-context-v0.1.219/src/cache-ledger.ts:2139-2154`、`src/acp-status.ts:289` | `plugins/pi/index.ts:87-95`、`billion-context-proxy/src/session_store/pi_turn.rs:25-45` | `[ ]` |

## 5. 第五优先级：可选管理功能

这些不阻塞当前 Pi 长会话稳定性，默认不启用，完成前要先确认产品需求。

| 顺序 | TODO | 原版实现位置 | 状态 |
|---:|---|---|---|
| 25 | **压缩范围策略开关**：`requireNudge` / `requireRecommendation` / `postComPressTail`，限制无提醒或越界的模型主动压缩 | `refers/billion-context-v0.1.219/src/config.ts:3546-3550`、`src/stream.ts:1320-1376` | `[ ]` |
| 26 | **持久化规则**：`acp_rule` 及规则加载/应用 | `refers/billion-context-v0.1.219/src/plugin.ts:1185-1191`、`kernel/src/compress-tools.ts:424-425` | `[ ]` |
| 27 | **摘要生命周期管理**：retire/restore/rewrite blocks | `refers/billion-context-v0.1.219/src/plugin.ts:1232-1234`、`kernel/src/compress-tools.ts:424-425` | `[ ]` |
| 28 | **外部摘要模型**：外部 summary plan、预演、失败熔断和凭据配置 | `refers/billion-context-v0.1.219/src/external-summary-compress.ts:43-54, 122-166` | `[ ]` |

## 建议实现批次

| 版本 | 范围 | 目的 |
|---|---|---|
| `0.2.6` | 01–03、10、04–07 | 先处理重复失败、超限和压缩死循环 |
| `0.2.7` | 08–09、11–13 | 保护范围、提交前校验、恢复后的安全折叠 |
| `0.2.8` | 14–19 | 让历史真的可搜索、可恢复 |
| `0.2.9` | 20–24 | Pi 生命周期和诊断一致性 |
| `0.3.0` | 25–28 | 只实现确认需要的可选能力 |

## 每个 TODO 的验收规则

1. 先用原版对应测试或最小同构 fixture 做 TS/Rust 对照，记录输入、输出、状态变化和错误类别。
2. 再补 Rust 最小回归测试；涉及 redb/Pi 的功能再补一次重启后的冷读测试。
3. 不改变已有 redb 数据格式，必要时增加向后兼容读取；不自动迁移或删除用户数据。
4. 每个小项单独提交；完成后把本文件对应的 `[ ]` 改成 `[x]` 或 `[~]`，并保留实现和测试路径。
5. `refers/` 只读，不在其中提交任何修改。
