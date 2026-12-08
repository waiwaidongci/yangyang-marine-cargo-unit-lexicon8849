# 海运舱单计量缩写和箱型的操作演示

在工程根目录对新库运行 `python3 -m service --db state/demo.sqlite3 demo`。输出逐步列出结构化响应。使用 `python3 -m service actions` 获取其余操作，`interpret-cargo-quantity` 是一个可单独调用的业务入口。按下表准备前置状态后，再执行该动作。

| 步骤 | 动作 | 核对字段或状态 |
| --- | --- | --- |
| 1 | `stage-cargo-circular` | `packet`、`accepted`、`rejected` |
| 2 | `show-source-rejections` | `next_position`、`rejected` |
| 3 | `publish-cargo-circular` | `version` |
| 4 | `interpret-cargo-quantity` | `outcome`、`match_ids` |
| 5 | `capture-declaration-query` | `case`、`created` |
| 6 | `flag-evidence` | `incident_sequence` |
| 7 | `interpret-cargo-quantity` | `outcome` |
| 8 | `replay-observation` | `result_changed`、`live_outcome` |
| 9 | `review-observation` | HTTP 409 |
| 10 | `clear-evidence` | `incident_sequence` |
| 11 | `stage-cargo-circular` | `packet`、`accepted`、`rejected` |
| 12 | `publish-cargo-circular` | `version` |
| 13 | `interpret-cargo-quantity` | `outcome`、`match_ids` |
| 14 | `restore-cargo-circular` | `version`、`restored_from` |
| 15 | `interpret-cargo-quantity` | `outcome`、`match_ids` |
| 16 | `review-observation` | `verdict`、`ordinal` |

## 先例建议流程（超限冷藏净重）

`fixtures/precedent-demo.json` 是可直接回放的先例流程：

```sh
python3 -m service --db state/precedent-demo.sqlite3 demo \
  --scenario fixtures/precedent-demo.json
```

| 步骤 | 动作 | 核对字段或状态 |
| --- | --- | --- |
| 1–3 | 导入并发布通告，`interpret-cargo-quantity` | 查询响应内嵌 `precedents`，此时尚无已签案例 |
| 4–5 | 捕获 `demo-case-once` 并直接 `confirmed` | 一次签成的先例 |
| 6–8 | 捕获 `demo-case-changed`，先 `needs_revision` 再 `confirmed` | `changed=true`、`verdict_path=["needs_revision","confirmed"]` |
| 9 | `preview-precedents` | 同箱型 `reefer`、缩写 `MT`、口径 `net` 命中 2 笔，改判案例证据有效标 `usable` |
| 10–11 | `recommend-precedents` 同一 `order` 两次 | 首次 `created=true revision=1`；重试 `created=false`，不新增建议 |
| 12 | `get-precedent-recommendation` | 按复核单编号回读，`stale=false` |
| 13–14 | 发布撤回 `demo-reefer-mt-net` 的规则更新（版本 2） | 依据证据在本版停用 |
| 15 | 回读旧建议版本 1 | `stale=true`，旧快照计数仍为全部 `usable` |
| 16 | 同一复核单再次 `recommend-precedents` | 签发 `revision=2`，停用证据的 2 笔先例全部降为 `warning_only` |
| 17 | 按 `revision=1` 回读 | 旧建议结论原样保留 |
| 18 | 按原 `case` 编号重复 `capture-declaration-query` | `created=false`，仍回读版本 1 的旧结论 |

800 笔已签案例、32 并发回读的性能口径由 `python3 scripts/benchmark_precedents.py`
校验，动作层 P95 不超过 150 ms；回归测试见 `tests/test_precedents.py`。
