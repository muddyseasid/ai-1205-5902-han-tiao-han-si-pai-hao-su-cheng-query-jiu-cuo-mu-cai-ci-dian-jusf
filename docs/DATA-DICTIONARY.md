# 数据字典 (`DATA-DICTIONARY.md`)

## 1. 核心领域数据结构

### 1.1 `ElectrodeToken` (M1)
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `token_id` | `str` | 词元序号标识，如 `tok_01` |
| `category` | `TokenCategory` | `FILLER_CODE` / `BASE_METAL` / `WELDER_SHORTHAND` / `COATING_HINT` / `TEMPERATURE_HINT` / `PROCESS_HINT` |
| `normalized_text` | `str` | NFKC 规范化后的匹配片段 |
| `canonical_hint` | `str` | 映射后的标准焊材或钢号线索 |
| `raw_slice` | `str` | 原始字符串对应切片 |
| `raw_byte_start` / `raw_byte_end` | `int` | 原始 UTF-8 字节起止偏移，满足 `raw_bytes[s:e].decode('utf-8') == raw_slice` |
| `raw_char_start` / `raw_char_end` | `int` | 原始 Unicode 码点起止偏移 |

### 1.2 `NormalizedBaseMetal` (M2)
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `canonical_grade` | `str` | 等价类选举代表元（如 `Q355B`、`Q460D`、`S355J2`） |
| `standard` | `str` | 所属现行标准（`GB/T 1591` / `EN 10025` / `ASTM A572`） |
| `yield_mpa` | `int` | 最小屈服强度保证值（MPa） |
| `default_impact_temp_c` | `int` | 钢号对应默认夏比冲击试验温度（℃） |
| `equivalence_fingerprint` | `str` | 全部等价类的顺序无关 SHA-256 指纹 |

### 1.3 `RewriteGraphResult` (M3)
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `config_hash` | `str` | 当前绑定词典配置摘要 |
| `scc_cycles_broken` | `list[BrokenCycleRecord]` | Tarjan SCC 检测并折叠的互引环记录 |
| `blocked_downgrades` | `list[DowngradeBlockedEdge]` | 受限束搜索拦截的低氢向酸性焊条降级边 |
| `candidates` | `list[RewriteCandidate]` | 通过安全约束的候选焊材及路径得分 |

### 1.4 `ToughnessBlockTicket` (M4)
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `ticket_id` | `str` | 阻断单编号（`BLK-...`） |
| `filler_code` | `str` | 被阻断焊材牌号 |
| `actual_kv2_joules` / `required_kv2_joules` | `float` | 实测保证冲击功与策略要求下限（J） |
| `actual_hydrogen_ml` / `max_hydrogen_ml` | `float` | 熔敷金属扩散氢含量与策略上限（mL/100g） |
| `violation_codes` | `tuple[str, ...]` | 违例代码：`LOW_KV2_IMPACT_ENERGY` / `EXCESS_DIFFUSIBLE_HYDROGEN` / `NON_LOW_HYDROGEN_COATING` / `UNDERMATCHED_YIELD_STRENGTH` |

### 1.5 `CalibrationReport` (M5)
| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `decision` | `CalibrationDecision` | `ACCEPT` / `LOW_CONFIDENCE_REVIEW` / `REJECT_OOD` |
| `free_energy` | `float` | Helmholtz 自由能 $E(x; T) = -T \cdot \text{LogSumExp}(\text{logits}/T)$ |
| `max_decimal_error` | `float` | float64 Softmax 与 64 位 `Decimal` 参考值最大绝对误差（须 `< 1e-6`） |

### 1.6 双版本灰度数据结构 (M6)
| 结构 | 字段 | 类型 | 说明 |
| --- | --- | --- | --- |
| `VersionProfile` | `version_tag` / `config_hash` / `canary_percent` / `status` / `policy_payload` | - | 一个同时在线服务的词典版本；基线与灰度各持有一份，互不替换 |
| `RolloutState` | `baseline` / `canary` | `VersionProfile` | 当前并存的基线与灰度版本；`canary` 为空表示无灰度 |
| `RolloutState` | `canary_percent` | `int` | 仅决定路由分桶边界，不参与 `config_hash` 计算，调比例不改词典指纹 |
| `RolloutState` | `routing_salt` / `circuit_breaker_config` | `str` / `dict` | 稳定分桶盐值与熔断阈值（`max_block_rate`、`max_no_available_rate`、`min_canary_samples`） |
| `SplitRoutingDecision` | `routing_key` / `bucket` / `bucket_space` / `split_group` | - | 单条查询的稳定分流结果，`split_group` 取 `baseline` 或 `canary` |
| `SplitRoutingDecision` | `version_tag` / `config_hash` | `str` | 该查询被绑定的唯一词典版本，改写/门禁/审计全程一致 |
| `VersionGroupMetrics` | `total_queries` / `blocked_query_count` / `no_available_count` | `int` | 按「词典版本 × 分流组」聚合的样本量、阻断查询数、查无可用焊材数 |
| `VersionGroupMetrics` | `block_rate` / `no_available_rate` | `float` | 阻断率与查无可用焊材比例，熔断判定仅作用于灰度组 |

> `config_hash` 仅覆盖词典内容（别名、阈值、门禁余量等），排除 `canary_percent` 这类纯路由字段，因此同一词典在 25% 与 100% 放量下指纹不变。

## 2. SQLite WAL 持久化表 (`welding_query.db`)

| 表名 | 主键 | 用途 |
| --- | --- | --- |
| `dict_active_state` | `slot_key` | 当前生效 `revision`、顶层灰度摘要，以及并存的 `baseline_json` / `canary_json` 双版本、`routing_salt`、`circuit_breaker_json` |
| `dict_rollout_revisions` | `revision` | 灰度发布、回退与熔断不可变版本审计链（含 `parent_revision`） |
| `cache_invalidation_events` | `event_id` | 记录每次变更向 `filler_alias_graph`、`toughness_floor_gate`、`weld_audit_ledger` 的失效广播 |
| `audit_ledger_entries` | `trace_id` | 每次查询改写的全链路决策流水、阻断计数，并带 `split_group`、`routing_key`、`no_available_filler` 分流列 |

### 2.1 `audit_ledger_entries` 分流列
| 列 | 类型 | 说明 |
| --- | --- | --- |
| `split_group` | `TEXT` | 查询命中的分流组（`baseline` / `canary`），与当次词典 `config_hash` 对应 |
| `routing_key` | `TEXT` | 稳定分流身份（焊工/设备/会话，缺省回退查询文本或 trace），刷新不换版 |
| `no_available_filler` | `INTEGER` | 该查询最终是否零可用焊材推荐（OOD 或全部被门禁拦截） |

旧库通过 `PRAGMA table_info` 检测后 `ALTER TABLE ADD COLUMN` 自动补列，历史行分流列取默认值（`baseline` / 空 key / `0`）。
