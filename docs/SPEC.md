# 接口与契约规范 (`SPEC.md`)

## 1. 服务契约概览

`welding_rod_query` 对外暴露纯标准库 `ThreadingHTTPServer` HTTP JSON 接口与命令行工具，端口默认为容器内 `8000`（Compose 映射宿主机 `18702`），状态存储通过环境变量 `WELD_DB_PATH` 指定（默认 `/app/var/welding_query.db`）。

## 2. HTTP API 规范

### 2.1 `GET /healthz`
- 返回 `200 OK`：
```json
{
  "status": "ok",
  "service": "welding-rod-query",
  "revision": 1,
  "version_tag": "dict-v2026.12.01-base",
  "config_hash": "4d3c...",
  "journal_mode": "wal"
}
```

### 2.2 `GET /routes`
- 返回 `200 OK`，列出所有受支持路由及方法摘要。

### 2.3 `POST /api/v1/welding/query`
- 请求体字段：
  - `query` (string, 必填)：焊工原始查询文本（允许包含全角字符、Emoji 与车间俗称）。
  - `base_metal` (string, 可选)：母材钢号，未提供时从查询文本提取。
  - `service_temp_c` (integer, 可选)：服役最低冲击试验温度（℃），未提供时取查询提取温度或母材默认温度。
  - `routing_key` (string, 可选)：稳定分流身份（焊工工号/设备/会话标识）。同一身份哈希到固定分桶，刷新不换版；缺省时回退为查询文本，再回退为 trace 匿名键。
  - `expected_config_hash` (string, 可选)：调用方期望命中的词典 `config_hash`，与该查询实际路由版本不符时返回 `409 Conflict`。
  - `override_logits` (array[float], 可选)：校准探针原始 logits，用于 `±500` 极端数值稳定性检验。
- 分流与版本绑定：服务先按 `canary_percent` 对 `routing_key` 做稳定哈希分流（`split_group` = `baseline`/`canary`），再把该查询的改写、韧性门禁、审计统一绑定到路由命中的唯一 `config_hash`。
- 成功响应 `200 OK`：在原 `trace_id`、`config_hash`、`version_tag`、`lexer`、`base_metal`、`rewrite_graph`、`toughness_gate`、`calibration`、`final_recommendations`、`ledger_entry` 基础上，新增 `split_group`、`routing`（完整 `SplitRoutingDecision`）、`no_available_filler`，以及仅灰度组查询携带的 `circuit_breaker` 熔断评估（基线组为 `null`）。

### 2.4 `POST /api/v1/welding/canary/publish`
- 请求体字段：
  - `expected_revision` (integer, 可选，默认当前修订号)
  - `version_tag` (string, 默认 `dict-v2026.12.05-arctic`)
  - `canary_percent` (integer, `[0, 100]`)：只决定路由比例。**灰度设为 0 时新词典仅编译注册、不接收任何查询**，状态记为 `CANARY_PUBLISHED_ZERO_TRAFFIC`。
  - `policy_overrides` (object, 可选)
- 行为：基线词典继续在线服务，灰度词典与之并存编译进 M3/M4 版本注册表，模块默认绑定仍指向基线；不存在全局切换。
- 乐观锁冲突响应 `409 Conflict`：当数据库当前 `revision != expected_revision` 时拒绝提交。

### 2.5 `POST /api/v1/welding/canary/revert`
- 请求体字段：`expected_revision` (integer)、`operator` (string)、`reason` (string)。
- 移除灰度版本，对 100% 查询恢复修订号 `1` 基线策略并递增修订号，同时向 M3/M4/M7 广播失效。

### 2.6 `POST /api/v1/welding/canary/break`
- 请求体字段：`expected_revision` (integer, 可选)、`reason` (string, 可选)。
- 手动熔断：保留灰度词典编译结果但将其路由比例置 0，后续查询一次性全部回到基线，状态记为 `CIRCUIT_BROKEN_BASELINE`。

### 2.7 `GET /api/v1/welding/rollout/state`
- 返回双版本 `RolloutState`（`baseline`、`canary`、`canary_percent`、`routing_salt`、`circuit_breaker_config`）及 M3/M4 当前已注册的全部 `config_hash`。

### 2.8 `GET /api/v1/welding/rollout/metrics`
- 按「词典版本 × 分流组」返回 `VersionGroupMetrics`：`total_queries`、`blocked_query_count`、`no_available_count`、`block_rate`、`no_available_rate`，并回显当前熔断阈值。
- 自动熔断规则：仅评估灰度组；样本数达到 `min_canary_samples` 后，`block_rate > max_block_rate` 或 `no_available_rate > max_no_available_rate` 任一越限即触发熔断，后续查询一次性切回基线（默认阈值 `0.4` / `0.3` / `5`）。

### 2.9 `GET /api/v1/welding/ledger/summary`
- 返回 `WeldAuditLedgerService` 汇总快照，包含 `active_config_hash`、`total_queries`、`ood_rejected_count`、`blocked_tickets_total`、`top_grades` 与 `cache_hit`。每条流水另含 `split_group`、`routing_key`、`no_available_filler`。

## 3. CLI 子命令规范

- `demo`：运行 `sample_data/welder_queries.json`，输出 JSON 结果摘要。
- `degraded`：运行 `sample_data/dirty_welding_cases.json`，校验字节 Offset 还原、环路消除、降级拦截、低温阻断、极端 logits 与 OOD 拒识。
- `normalize --query ... [--metal ...] [--temp ...] [--routing-key ...]`：执行单条查询改写并输出完整决策 JSON，可显式指定稳定分流身份。
- `rollout --action status|publish|revert|break|metrics [--version ...] [--canary-pct ...] [--expected-revision ...]`：查看双版本状态、发布/回退/熔断灰度，或读取按版本与分流组聚合的审计比率。
