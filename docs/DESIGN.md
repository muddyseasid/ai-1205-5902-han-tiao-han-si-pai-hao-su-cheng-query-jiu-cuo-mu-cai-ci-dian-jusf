# 系统设计文档 · 焊条焊丝牌号俗称查询纠错与母材词典灰度（`welding_rod_query`）

## 1. 系统定位与架构概览

- **项目名称**：焊条焊丝牌号俗称查询纠错与母材词典灰度（`welding_rod_query`）
- **领域**：AI/ML - 搜索与推荐
- **运行形态**：纯后端（CLI / HTTP API，Python 3.11 标准库零第三方依赖）
- **业务对象与输出**：对象：钢结构焊工焊条焊丝俗称查询与母材匹配灰度词典；结果：标准牌号等价改写图与低冲击韧性阻断单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| `electrode_code_lexer` | AWS/GB 焊材牌号与俗称切词，全角/Emoji 字节级 Offset 还原 | 模块门面 `service.py` | `src/welding_rod_query/electrode_code_lexer/__init__.py` `src/welding_rod_query/electrode_code_lexer/contracts.py` `src/welding_rod_query/electrode_code_lexer/code_tokenizer.py` `src/welding_rod_query/electrode_code_lexer/service.py` | `tests/test_electrode_code_lexer.py` |
| `base_metal_norm` | Q355B/Q460D/S355J2 母材别名并查集归并与顺序无关代表元选举 | 模块门面 `service.py` | `src/welding_rod_query/base_metal_norm/__init__.py` `src/welding_rod_query/base_metal_norm/contracts.py` `src/welding_rod_query/base_metal_norm/steel_grade_norm.py` `src/welding_rod_query/base_metal_norm/service.py` | `tests/test_base_metal_norm.py` |
| `filler_alias_graph` | Tarjan SCC 消除焊材互引环、受限束搜索防低氢降级与 `config_hash` 缓存失效 | 模块门面 `service.py` | `src/welding_rod_query/filler_alias_graph/__init__.py` `src/welding_rod_query/filler_alias_graph/contracts.py` `src/welding_rod_query/filler_alias_graph/alias_rewriter.py` `src/welding_rod_query/filler_alias_graph/service.py` | `tests/test_filler_alias_graph.py` |
| `toughness_floor_gate` | `-40℃ KV2` 冲击功下限与扩散氢上限门禁阻断，随灰度版本更新刷新 | 模块门面 `service.py` | `src/welding_rod_query/toughness_floor_gate/__init__.py` `src/welding_rod_query/toughness_floor_gate/contracts.py` `src/welding_rod_query/toughness_floor_gate/impact_guard.py` `src/welding_rod_query/toughness_floor_gate/service.py` | `tests/test_toughness_floor_gate.py` |
| `arc_spec_calibrator` | 稳定 LogSumExp/Softmax（`±500` 对标 `Decimal`）与自由能 OOD 拒识 | 模块门面 `service.py` | `src/welding_rod_query/arc_spec_calibrator/__init__.py` `src/welding_rod_query/arc_spec_calibrator/contracts.py` `src/welding_rod_query/arc_spec_calibrator/arc_scorer.py` `src/welding_rod_query/arc_spec_calibrator/service.py` | `tests/test_arc_spec_calibrator.py` |
| `weld_dict_rollout` | 新旧词典并存稳定哈希分流、单查询版本绑定、WAL 乐观锁放量/回退与按版本组分比率熔断 | 模块门面 `service.py` | `src/welding_rod_query/weld_dict_rollout/__init__.py` `src/welding_rod_query/weld_dict_rollout/contracts.py` `src/welding_rod_query/weld_dict_rollout/split_router.py` `src/welding_rod_query/weld_dict_rollout/canary_store.py` `src/welding_rod_query/weld_dict_rollout/service.py` | `tests/test_weld_dict_rollout.py` `tests/test_split_routing.py` |
| `weld_audit_ledger` | 带分流组审计落账、按「版本×分流组」阻断率/查无可用焊材比例聚合与原子 JSON 快照落盘 | 模块门面 `service.py` | `src/welding_rod_query/weld_audit_ledger/__init__.py` `src/welding_rod_query/weld_audit_ledger/contracts.py` `src/welding_rod_query/weld_audit_ledger/ledger_writer.py` `src/welding_rod_query/weld_audit_ledger/service.py` | `tests/test_weld_audit_ledger.py` |

### 模块调用关系


- `electrode_code_lexer` (M1) -> 无子包依赖
- `base_metal_norm` (M2) -> 无子包依赖
- `arc_spec_calibrator` (M5) -> 无子包依赖
- `filler_alias_graph` (M3) -> M1 (`contracts`, `service`), M2 (`contracts`, `service`)
- `toughness_floor_gate` (M4) -> M2 (`contracts`), M3 (`contracts`)
- `weld_audit_ledger` (M7) -> M3 (`contracts`), M4 (`contracts`), M5 (`contracts`)
- `weld_dict_rollout` (M6) -> M3 (`service`), M4 (`service`), M7 (`service`)


## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 同义图与依赖环路检测 | 焊材俗称与标准牌号互引环（`J507 <-> 结507 <-> E5015`）导致图遍历死循环 | 采用 Tarjan SCC 缩点为有向无环图 | `src/welding_rod_query/filler_alias_graph/alias_rewriter.py:21` | `tests/test_filler_alias_graph.py::TestFillerAliasGraph::test_tarjan_scc_breaks_mutual_reference_cycles` |
| 实体等价类归并一致性 | 母材别名输入顺序变化导致等价类代表元漂移 | 采用并查集与确定性标准优先级元组选举代表元 | `src/welding_rod_query/base_metal_norm/steel_grade_norm.py:101` | `tests/test_base_metal_norm.py::TestBaseMetalNorm::test_shuffled_alias_pairs_produce_identical_classes` |
| 并发更新乐观锁冲突拦截 | 灰度版本并发发布/回退出现丢更新或只写半截 | 采用 SQLite WAL + `BEGIN IMMEDIATE` 修订号乐观锁及原子写盘 | `src/welding_rod_query/weld_dict_rollout/canary_store.py:89` | `tests/test_weld_dict_rollout.py::TestWeldDictRollout::test_begin_immediate_optimistic_lock_rejects_stale_revision` |
| 极端得分数值溢出稳定性 | 极端分值 `±500` logits 触发 `exp` 溢出或下溢归零 | 采用最大平移稳定 LogSumExp/Softmax 并以 64 位 `Decimal` 校验误差 `<1e-6` | `src/welding_rod_query/arc_spec_calibrator/arc_scorer.py:22` | `tests/test_arc_spec_calibrator.py::TestArcSpecCalibrator::test_extreme_positive_and_negative_logits_precision` |
| 置信度校准与分布外拒识 | 非焊接分布外文本强行匹配默认焊条 | 采用 Helmholtz 自由能阈值检测与域信号门控执行 `REJECT_OOD` 拒识 | `src/welding_rod_query/arc_spec_calibrator/arc_scorer.py:69` | `tests/test_arc_spec_calibrator.py::TestArcSpecCalibrator::test_free_energy_rejects_ood_non_welding_query` |
| 多字节混排与偏移映射保真 | 4 字节 Emoji、变体选择符与全角字母数字导致 NFKC 切片 Offset 偏移 | 构建字符到原始 UTF-8 字节跨度映射表精确还原 | `src/welding_rod_query/electrode_code_lexer/code_tokenizer.py:107` | `tests/test_electrode_code_lexer.py::TestElectrodeCodeLexer::test_emoji_and_fullwidth_byte_offsets` |
| 束搜索预算与合法序列约束 | 低氢碱性焊材（`E7018`/`E5015`）被误改写降级为酸性钛钙型焊条（`J422`/`E4303`） | 受限束搜索施加氢级硬掩码并记录拦截边 | `src/welding_rod_query/filler_alias_graph/alias_rewriter.py:169` | `tests/test_filler_alias_graph.py::TestFillerAliasGraph::test_blocks_low_hydrogen_to_acidic_downgrade` |
| 版本与参数变更缓存自动失效 | 词典灰度放量或回退后下游缓存仍沿用旧版规则 | M6 以内容指纹注册多版本并存，广播失效 M3/M4/M7，过期哈希请求返回冲突错误 | `src/welding_rod_query/weld_dict_rollout/service.py` | `tests/test_weld_dict_rollout.py::TestWeldDictRollout::test_publish_registers_both_versions_without_global_cutover` |
| 双版本按比例同时接收查询 | 全局切换导致 0% 灰度仍走新词典、按标段固定版本扭曲样本分布、逐次分流刷新换版 | 新旧词典并存编译，`salt+identity` 稳定哈希按比例分桶，同一身份恒定命中同一版本 | `src/welding_rod_query/weld_dict_rollout/split_router.py` | `tests/test_split_routing.py::TestSplitRouter` |
| 单查询全链路版本一致 | 改写、韧性门禁、审计记录可能落在不同词典版本 | 路由后通过线程局部版本绑定，将 M3 改写、M4 门禁、M7 审计统一钉在同一 `config_hash` | `src/welding_rod_query/weld_dict_rollout/service.py` | `tests/test_split_routing.py::TestPerQueryVersionBinding` |
| 灰度比率越限熔断 | 新词典阻断或查无可用焊材激增时继续放量 | 按版本与分流组统计阻断率/查无可用焊材比例，灰度组任一越限即一次性熔断回基线，可手动熔断 | `src/welding_rod_query/weld_dict_rollout/service.py` | `tests/test_end_to_end.py::TestEndToEndWeldingQuery::test_canary_ratio_breach_trips_breaker_and_switches_traffic_to_baseline` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性内容配置指纹（不含 `canary_percent` 等路由字段）并同步失效关联子系统缓存。
- **分流稳定性与全链路同版**：查询按 `salt+identity` 稳定哈希进入基线/灰度组，同一身份刷新不换版；单查询的改写、韧性门禁与审计记录绑定同一 `config_hash`。
- **灰度熔断**：仅灰度组参与熔断评估，阻断率或查无可用焊材比例任一越限即触发，熔断后后续查询一次性回到基线，灰度词典仍保留编译结果以便复盘。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
