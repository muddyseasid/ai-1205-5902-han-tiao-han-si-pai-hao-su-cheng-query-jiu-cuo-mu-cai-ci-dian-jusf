> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 焊条焊丝牌号俗称查询纠错与母材词典灰度 (`welding_rod_query`)

面向钢结构施工与焊接工艺评审场景的焊材俗称改写、母材等价归一、低温冲击韧性门禁与词典灰度发布系统。全工程仅使用 Python 3.11 标准库实现，零第三方依赖，内嵌 SQLite WAL 乐观锁、Tarjan 强连通分量破环、受限束搜索与 Helmholtz 自由能分布外拒识。

## 模块划分

- `electrode_code_lexer` (M1)：AWS/GB 焊条焊丝牌号及车间俗称切词，支持全角字符、Emoji 与零宽字符下的 UTF-8 字节级 Offset 还原。
- `base_metal_norm` (M2)：基于并查集（Union-Find）的 Q355B / Q460D / S355J2 等国内外母材别名等价类合并与代表元顺序无关归一。
- `filler_alias_graph` (M3)：Tarjan SCC 消除焊材俗称互引环、受限束搜索阻断低氢向酸性焊条错代，按词典 `config_hash` 维护并存的多版本改写 DAG，单条查询绑定唯一版本。
- `toughness_floor_gate` (M4)：`-40℃ KV2` 低温冲击功下限与扩散氢 `[H]` 上限门禁校验，输出结构化低冲击韧性阻断单，按版本注册表随灰度并存刷新阈值。
- `arc_spec_calibrator` (M5)：最大平移稳定 LogSumExp / Softmax（`±500` logits 相对 `Decimal` 误差 `< 1e-6`）与 Helmholtz 自由能 OOD 拒识。
- `weld_dict_rollout` (M6)：新旧词典按设定比例同时在线服务的稳定哈希分流（刷新不换版、0% 灰度零流量），SQLite WAL `BEGIN IMMEDIATE` 乐观锁发布/回退，按版本与分流组比率熔断并一次性切回基线。
- `weld_audit_ledger` (M7)：全链路改写追踪落账（带 `split_group`/`routing_key`/`no_available_filler`），按「版本 × 分流组」统计阻断率与查无可用焊材比例，汇总缓存失效与原子 JSON 快照导出（`tempfile` + `os.replace`）。

## 快速验证

```bash
# 运行全部单元测试与端到端测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行标准业务查询演示
PYTHONPATH=src python3 -m welding_rod_query.cli demo

# 运行脏数据与退化边界验证
PYTHONPATH=src python3 -m welding_rod_query.cli degraded

# 单条查询改写
PYTHONPATH=src python3 -m welding_rod_query.cli normalize --query "Q345B用507焊条" --temp -20

# 启动 HTTP 服务（默认端口 8000，Compose 映射宿主机 18702）
PYTHONPATH=src python3 -m welding_rod_query.server --host 0.0.0.0 --port 8000
```

## 容器部署

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18702/healthz
```

## HTTP 接口

- `GET /healthz`：服务健康检查与当前激活 `revision` / `config_hash` / `journal_mode`。
- `GET /routes`：查询可用接口路由列表。
- `POST /api/v1/welding/query`：按稳定哈希分流后，在同一词典版本内执行切词、母材归一、图改写、冲击韧性门禁、校准拒识与审计落账，返回 `split_group`/`routing`/`no_available_filler`/`circuit_breaker`。
- `POST /api/v1/welding/canary/publish`：带 `expected_revision` 乐观锁发布灰度词典；基线与灰度并存，`canary_percent=0` 时新词典零流量。
- `POST /api/v1/welding/canary/revert`：带 `expected_revision` 乐观锁移除灰度并回退至基线词典版本。
- `POST /api/v1/welding/canary/break`：手动熔断，后续查询一次性切回基线。
- `GET /api/v1/welding/rollout/state`：查看双版本并存状态、分桶盐值与熔断阈值。
- `GET /api/v1/welding/rollout/metrics`：按「版本 × 分流组」获取阻断率与查无可用焊材比例。
- `GET /api/v1/welding/ledger/summary`：获取审计汇总缓存结果。
