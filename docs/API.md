# HTTP 接口

| 方法 | 路径 | 响应 |
| --- | --- | --- |
| GET | /health | 数据库就绪状态与 WAL 模式 |
| GET | /v1/actions | 可执行的业务动作名 |
| POST | /v1/actions/{action} | 执行 JSON 对象并返回 result 及 replayed |
| GET | /v1/audit?limit=25 | 最近已提交动作，limit 可取 1–100 |

POST 请求使用 application/json 和固定 Content-Length，最多 256 KiB。错误返回
`{"error":{"code":"…","message":"…"}}`。400 表示请求格式错误，404 表示路由或动作
不存在，409 表示状态冲突，422 表示业务参数非法，503 表示暂时不可用。

只有明确声明可重放的动作才使用 Idempotency-Key。业务读取始终重新读取状态或权限。
审计接口只返回动作、时间和输入摘要。

## 先例建议（超限冷藏净重复核）

复核员从正常查询入口 `interpret-cargo-quantity` 发起查询时，响应除原有释义结果外，
额外携带 `precedents`（同一 `line_kind` 箱单/舱单、归一缩写 `alias`、箱型
`equipment`、计量口径 `basis` 的已签案例）与 `precedent_counts`、
`precedent_rule_version`。已签案例指 `observation` 的最新裁决为 `confirmed` 的
案例；裁决路径中先出现 `needs_revision`、补充证据后才 `confirmed` 的，标记
`changed: true`（同时提供 `reversed` 别名）并给出 `verdict_path`。

每个先例的处置字段：

- `disposition` / `ruling`：`usable`（可用）或 `warning_only`（仅作警示）；
  布尔字段 `usable` 与之对应。
- `reason`：`evidence_current`（依据证据在本版仍在且规则未变）、
  `evidence_deactivated`（依据证据已在当前发布版停用/撤回）、
  `rule_superseded`（证据记录在签认后被发布规则改写）、
  `evidence_withheld`（存在生效的 block 临时撤回事件）、
  `evidence_unresolved`（无法核对依据证据）。
- `evidence`：所依据证据记录的 `id`、当前状态 `state`
  （`active`/`deactivated`/`updated`）、签认版本与当前版本、`blocked`/`warned`。

证据在本版停用的案例不会再列为 `usable`，但仍保留在列表中并标为 `warning_only`，
供复核员判断。

| 动作 | 输入要点 | 说明 |
| --- | --- | --- |
| `interpret-cargo-quantity` | 同释义查询 | 正常查询入口，响应内嵌实时 `precedents` |
| `preview-precedents` / `query-precedents` | 查询对象，或 `{equipment, alias|abbreviation, basis}` 键值 | 只读计算匹配先例，不落建议单 |
| `recommend-precedents` | `order`（复核单编号）+ 查询对象或键值，可选 `operator`、`expected_version`、`expected_incident_sequence` | 为复核单签发并持久化一份建议；同单同状态重试返回同一版本（`created:false`），不新增建议 |
| `suggest-precedents` / `precedent-suggestions` / `list-precedents` / `review-precedents` 等别名 | 同上 | 兼容入口：带 `order` 时等价于 `recommend-precedents`，否则等价于 `preview-precedents`；`recommend-precedent` 是签发动作的单数别名 |
| `get-precedent-recommendation` / `read-precedent-recommendation` / `precedent-recommendation` | `order`，可选 `revision` | 按原编号回读已签发建议；附带 `stale`、`current_rule_version` 等读取时状态 |
| `list-precedent-recommendations` | 可选 `order`、`limit` | 列出建议版本与计数摘要 |

建议按复核单保存为不可变版本（`precedent_recommendation` 表）。同一复核单绑定不同
查询条件返回 409 `order_reused`；同一 `order` + 查询摘要 + 发布版本 + 事件序号的
并发或重复重试只产生一份建议（并发下仅一个响应 `created:true`）。发布规则更新使
规则头前进后，旧版本回读时 `stale:true`；再次调用 `recommend-precedents` 会签发
`revision+1` 的新建议并把旧版本置为 `superseded`，指定 `revision` 仍可回读当时
的旧结论。已签发的原查询（`capture-declaration-query` 的 `case` 编号）及其旧结论
不受影响，仍按原编号回读。

性能：800 笔已签案例、32 并发回读建议时，动作层 P95 不超过 150 ms
（`python3 scripts/benchmark_precedents.py` 可复现；测试见
`tests/test_precedents.py`）。只读回读使用 WAL 快照与线程内复用连接，建议快照与
实时计算按状态指纹缓存。
