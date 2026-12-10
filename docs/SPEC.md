# 工程规格与验收契约（`galv_knife_reduce`）

## 1. 运行环境与依赖边界

- Python 版本：`>= 3.11`，仅使用 Python 3.11 标准库。
- `requirements.txt` 与 `pyproject.toml` 均声明零第三方依赖。
- 存储引擎：内置 `sqlite3`，磁盘路径自动启用 `PRAGMA journal_mode=WAL` 与 `PRAGMA synchronous=NORMAL`，单元测试默认使用 `:memory:` 或临时目录。

## 2. 数值正确性与不变量规格

| 规格项 | 约束条件 | 责任模块 |
| --- | --- | --- |
| 五态切批与重排等价 | 逐条、微批、合批、随机乱序、多分片及填充掩码模式间均值/方差/参数步进最大绝对误差 `<= 1e-12` | `airknife_shard_agg`, `coating_param_step`, `coating_parity_suite` |
| 大基线防抵消 | 锌层读数叠加 `1e8` 级基准偏移时，方差与 z-score 保持双精度有效位且永不为负或 `NaN` | `zinc_gauge_align`, `airknife_shard_agg` |
| 零方差与空区段保护 | 恒定读数区段返回 `zscore = 0.0` 与 `zero_variance_guarded = True`；空/全掩码区段返回有限零统计 | `zinc_gauge_align` |
| 掩码与焊缝零贡献 | `is_padding=True`、`is_weld_seam=True`、`mask_valid=False` 或缺失哨兵帧对均值、方差、参数步进与异常权重贡献严格为 `0` | `strip_coil_intake`, `airknife_shard_agg`, `dross_anomaly_gate` |
| 因果水位截断 | `frame.ts_ms > watermark_ms` 的未来帧严格阻断，不参与任何下游统计 | `strip_coil_intake` |
| 极端置信分稳定归一 | `dross_logit` 处于 `[-1200, +1200]` 区间时，有效槽位权重和为 `1.0` 且无 `NaN`/`Inf` | `dross_anomaly_gate` |
| 策略版本一致与隔离 | 策略切换或回滚通过 `BEGIN IMMEDIATE` 乐观锁保护，旧版提交抛冲突异常，参数累加器强制清空隔离 | `galv_policy_store`, `coating_param_step`, `coordinator` |
| 迟到分片撤回等价 | 撤回任一已合并分片后的区段均值与方差，与直接归约剩余分片的结果误差 `<= 1e-12` | `airknife_shard_agg`, `galv_policy_store` |
| 流式内存复杂度 | 流式处理 `N` 与 `2N` 帧时仅保留 O(Zones) 累加器状态，无平方级历史缓存增长 | `airknife_shard_agg`, `coating_parity_suite` |

## 3. SQLite WAL 数据表规格

1. `galv_policies`：主键 `version`，记录目标克重、基线偏置、额定风压、额定狭缝、锌渣 z-score 阈值、步长、裁剪上限、衰减系数与激活标志 `is_active`。
2. `coil_shards`：主键 `batch_id`，外键关联 `galv_policies(version)`，记录分片标识、水位、有效帧数、隔离卷数、确定性摘要 `digest`、序列化负载及撤回标志 `retracted`。
3. `coating_audit_rows`：自增主键 `row_id`，记录 `POLICY_BOOTSTRAP`、`BATCH_COMMIT`、`IDEMPOTENT_REPLAY`、`SHARD_RETRACT`、`POLICY_SWITCH`、`POLICY_ROLLBACK` 审计事件。
4. `mixed_pack_commits`（二期）：主键 `pack_id`，记录裁定策略 `strategy`、策略版本、水位、牌号组数 `group_count`、有效帧数、确定性摘要 `digest`、含每个 `packing_group_id` 全量 O(区段) 补偿累加器标量状态的 `payload_json`、裁定 `decision_json`、撤回标志 `retracted` 与提交时间；配套审计事件 `MIXED_PACK_COMMIT`、`MIXED_PACK_REPLAY`、`MIXED_PACK_RETRACT`。同一 `pack_id` 摘要/负载冲突抛 `ValueError`（HTTP 400）。

## 4. CLI 与 HTTP 契约

### 4.1 CLI 子命令

- `demo`：运行合成钢卷全链路与五态等价检查，输出 JSON 诊断摘要，通过返回退出码 `0`。
- `bench --items N --batches B`：输出吞吐（`throughput_items_per_sec`）、P95 批次时延（`p95_batch_latency_ms`）及 `tracemalloc` 峰值内存比。
- `fault-replay`（别名 `fuzz`）：执行五态对拍、幂等重放、乐观锁冲突、迟到分片撤回与回滚隔离校验，全部通过返回退出码 `0`。
- `serve --host H --port P`：启动 HTTP 服务。

### 4.2 HTTP 状态码约定

- `200 OK`：正常查询、批次提交（含幂等重放）、策略切换/回滚及分片撤回。
- `400 Bad Request`：JSON 解析失败、缺少必填字段或同一 `batch_id` 携带冲突摘要。
- `404 Not Found`：路由不存在、目标策略版本不存在或待撤回 `batch_id` 不存在。
- `409 Conflict`：乐观锁版本号冲突或旧版累加器越权提交。

## 5. 二期演进验收项

- ✅ **混合动态微批打包对齐（已交付，`mixed_packing` 子包，`tests/test_mixed_packing.py` 21 项）**：
  - 帧携带 `packing_group_id`（`from_dict` 兼容 `packing_group`/`group_id`/`grade_id`/`zinc_grade`/`coating_grade`/`grade` 别名，构造器兼容 `grade=`）；新增 `is_empty_measurement`（`EMPTY_MEASUREMENT`）与 `is_late_reading`（`LATE_READING`）掩码原因。
  - 同一混批内按牌号分组独立归约，每组结果必须与该牌号原始帧独立整批（重新过水位/掩码并以该牌号 `gap_nominal_mm` 归约）的均值/方差/参数步进误差 `<= 1e-12`，摘要一致；逐条/微批/乱序/多分片/填充五态对拍同样 `<= 1e-12`，组间键集合与计数互不串扰。
  - 焊缝、空测、显式迟到、越水位未来帧、填充、显式掩码、哨兵帧注入极端读数后，分组均值/方差与摘要零变化（最大漂移严格为 `0` 或 `<= 1e-12`）。
  - 高锌层（Z275≈275 g/m²）读数不得拉高 Z80（≈80）组均值与其按自身目标克重计算的气刀压力/狭缝偏置；`CoatingParamStepper` 按牌号各持一份、版本隔离。
  - 裁定器对给定卷计划输出 `mixed` 或 `split_by_grade`：给出两方案批次数、跨牌焊缝数（原始顺序 vs 按牌号成块）、碎批数（组长度 < `min_batch_length_m`）、估算耗时/吞吐、残余串牌号风险、归一化效用与逐条中文依据；`target_spread > max_target_spread_gsm` 或残余风险超 `max_cross_grade_risk` 时混批判不可行并硬性改判拆牌；空计划抛 `MixedPackingValidationError`。
  - 乱序并发（线程池 + `BEGIN IMMEDIATE`/RLock 单连接串行写）提交不同 `pack_id`、同 `pack_id` 幂等重放、摘要冲突拒绝；文件型 WAL 库关闭重开后 `reconcile()` 两次摘要一致、与全部剩余帧直接分组归约偏差 `<= 1e-12` 且摘要一致；撤回某 pack 后对账等价于剔除该分片。
  - `mixed-pack` CLI 端到端验收退出码 `0` 且 `passed=true`；归约耗时守 `budget_ms`（默认 1000 ms）；tracemalloc N/2N 内存比 `< 3.0`，运行态仅保留 `dict[group][zone]` 累加器（O(牌号×区段)）。
  - HTTP 契约：`POST /api/v1/galvanizing/packing/adjudicate`、`POST|GET /api/v1/galvanizing/mixed-packs`、`POST /api/v1/galvanizing/mixed-packs/reconcile`、`POST /api/v1/galvanizing/mixed-packs/retract`；`ValueError`→400、`KeyError`→404、版本冲突→409。
- ⏳ 灰度影子回滚隔离需支持双版本并行 `shadow_policy_version` 审计对比而不修改主参数累加器状态。
- ⏳ 自适应离群分片降权需保证降权因子变动可通过增量对账快照重演复现。
