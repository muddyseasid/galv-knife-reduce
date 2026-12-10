# 架构设计文档（`galv_knife_reduce`）

## 1. 业务背景与核心难题

连续热镀锌机组（CGL）中，带钢经过锌锅后由前后气刀高速氮气喷吹控制表面锌层附着量（单位 `g/m^2`）。测厚框架按横向区段（边部、过渡区、中部）周期采样并按钢卷分片上报。在实际工业批处理链路中存在五类典型数值与状态失真风险：

1. **切批与乱序引发的浮点漂移**：同一批测厚帧按逐条流式、微批、全量合批、乱序重排或多分片归约时，普通浮点连加和朴素方差公式会因结合律破坏而产生显著误差。
2. **大基线偏移导致的有效数字抵消**：高基线传感读数（如叠加大型标定偏置 `1e8 + delta`）若直接计算平方均值减均值平方，会丢失方差精度甚至出现负方差。
3. **焊缝与填充槽位污染**：带钢卷间焊缝帧、定长打包填充槽位与测厚仪缺失哨兵值（如 `-999.0`）若混入聚合或权重归一化，将污染均值、方差与异常得分。
4. **未来时间戳穿越与极端置信分溢出**：延迟乱序通道中混入超过当前水位的未来帧会破坏因果性；光学/XRF 边部锌渣扫描器输出极大或极小原始分值（如 `+1200` 或 `-1200`）时，直接取指数会触发上溢 `inf` 或下溢 `0/0`。
5. **策略换版与迟到分片引发的状态错配**：气刀控制策略在产线换钢种期间升级或回滚时，若旧版未提交的微批参数累加器未及时隔离，或迟到不合格钢卷分片未被精确撤回，会导致气刀狭缝与风压控制指令跨版本混叠。

## 2. 子包 DAG 分层与公共门面约定

七个独立业务子包严格遵循单向无环依赖，所有跨子包引用仅允许指向 `dto.py`、`facade.py` 或 `__init__.py`：

```text
Layer 0:  strip_coil_intake               galv_policy_store
                |                                 |
Layer 1:  zinc_gauge_align                        |
                |                                 |
Layer 2:  airknife_shard_agg                      |
                |                 \               |
Layer 3:  coating_param_step       dross_anomaly_gate
                \                         /
Layer 4:            coating_parity_suite
                           |
Top:      coordinator.py -> http_api.py / cli.py
```

### 跨模块策略版本传播链路

`galv_policy_store` 作为唯一权威策略源，通过 `GalvanizingCoordinator` 将生效 `GalvPolicyVersion` 同步传播至三个下游子包：

- `zinc_gauge_align`：接收 `target_gsm`、`baseline_offset_gsm`、`pressure_nominal_kpa`、`gap_nominal_mm` 与 `policy_version`。
- `dross_anomaly_gate`：接收 `dross_z_threshold` 与 `target_gsm`，按当前版本阈值执行边部锌渣异常隔离。
- `coating_param_step`：严格校验 `batch.policy_version == policy.version == accumulator.policy_version`，换版或回滚时强制触发 `reset_for_policy` 隔离旧版残留累加器。

## 3. 核心数值算法设计

### 3.1 规范键序与误差补偿分片归约

- 所有有效帧统一按 `(coil_id, zone_idx, ts_ms)` 排序。
- `ZoneShardAccumulator` 在每个区段仅维护固定 O(1) 个标量字段：`count`、`anchor_gsm`、`sum_dx_gsm`、`comp_dx_gsm`、`m2_gsm`、`comp_m2_gsm`、风压与狭缝残差补偿和及首尾规范键。
- 合并两个区段状态时，先按 `min_key` 确定规范左右顺序以保证交换律，再将右状态残差平滑平移至左锚点，通过无误差双和变换（two-sum）累加一阶残差与二阶中心矩交叉项，避免高基线抵消并确保五态等价误差控制在 `1e-12` 以内。
- 迟到分片撤回采用逆向矩扣减算法，从总累加器中精确扣除待撤回分片的样本数、平移一阶和与二阶中心矩交叉项，使撤回后状态与从未接收该分片的归约结果一致。

### 3.2 极端置信分防溢出归一化

`DrossAnomalyGate.stable_masked_weights` 先过滤 `active_mask=False` 与非有限值槽位（强制赋权 `0.0`），仅在有效槽位上求最大值 `max_logit`，随后计算 `exp(score - max_logit)` 并对低于 `-700.0` 的移位指数截断为 `0.0`，结合双和补偿求分母归一化，彻底杜绝上溢 `inf`、下溢 `0/0` 及掩码槽位泄露。

### 3.3 SQLite WAL 事务与并发防冲突

`GalvPolicyStore` 采用显式 `BEGIN IMMEDIATE` 事务序列化写入路径：
- `commit_batch_shard` 先按 `batch_id` 查重实现幂等重放（摘要一致返回 `idempotent_replay=True`，摘要冲突抛出 `ValueError`），再校验 `expected_version == active_version` 实现乐观锁防并发错写。
- `publish_policy` 与 `rollback_policy` 均在 `BEGIN IMMEDIATE` 内原子切换 `is_active` 并追加 `coating_audit_rows` 审计记录。

## 4. 二期演进挂钩与落地状态

1. **动态混合微批打包对齐（Mixed Dynamic Micro-Batch Packing，已落地于 `mixed_packing` 子包）**：
   - `CoilGaugeFrame` 增加规范键 `packing_group_id`（默认 `"default"`，`from_dict` 接受 `packing_group`/`group_id`/`grade_id`/`zinc_grade`/`coating_grade`/`grade` 别名，构造器接受 `grade=` 并折叠）以及 `is_empty_measurement`、`is_late_reading` 两类零贡献掩码；`StripCoilIntakeService` 新增 `EMPTY_MEASUREMENT`、`LATE_READING` 拒绝原因，摘要令牌纳入组键，`partition_by_shard` 无损携带新字段。
   - `MixedPackingService.reduce_mixed_pack` 在一次接入后按组切分规范帧，对每个 `(packing_group_id)` 复用 `AirKnifeShardAggregator` 的移位双和归约（按该牌号 `GradeProfile.gap_nominal_mm` 计算狭缝残差），并以该牌号原始帧独立重跑接入+归约作为「各牌号独立整批」基线；`verify_grouped_five_regime` 对每组执行逐条/微批/乱序/多分片/填充五态对拍。
   - 气刀偏置按牌号隔离：每个 `GradeProfile.to_policy(version)` 生成该牌号目标克重/额定风压/狭缝配方，`CoatingParamStepper` 每组一份、版本严格一致，低锌层误差不再与高锌层读数混池。
   - `PackingAdjudicator` 对 `mixed`（按牌号成块的一次连轧）与 `split_by_grade`（每牌号独立整批）计算批次数、跨牌焊缝数、碎批数（组长度低于 `min_batch_length_m`）、估算工时/吞吐、残余串牌号风险（目标跨度/过渡数经隔离折扣）与 min-max 归一加权效用；硬闸门（目标跨度、残余风险）优先于效用，平局按 `tie_break_prefer` 裁定，输出结构化 `PackingDecision` 与中文 `basis` 证据链。
   - 持久化与对账：`GalvPolicyStore` 新增 `mixed_pack_commits` 表与 `commit_mixed_pack`/`retract_mixed_pack`/`list_active_mixed_packs`/`count_audit_events`，`payload_json` 保存每组全部 `ZoneShardAccumulator.to_state_dict()` 标量；`MixedPackingService.reconcile` 重放活动检查点并以规范键序合并，两次重建摘要一致，可与任意参考分组批次比对（`<= 1e-12`）。并发由 `BEGIN IMMEDIATE` + 进程内 RLock + 单连接串行化保证，提交顺序无关性由归约器规范合并保证。
   - 预算与内存：验收套件计时归约并对照 `budget_ms`；流式分组折叠只保留 `dict[group][zone] -> ZoneShardAccumulator`（O(G·Z) 标量），`tracemalloc` N/2N 比对内存增长比。
2. **双版本灰度影子回滚隔离（Canary Dual-Version Shadow Rollback，预留）**：在 `galv_policy_store` 的策略表与 `coordinator.py` 中预留影子评估通道，允许候选气刀策略在只读影子累加器上并行推演，确认无异常后再原子切换主版本，故障时毫秒级回退零残留。
3. **异常分片自适应降权与增量对账快照（Adaptive Outlier Downweighting & Incremental Reconciliation，预留）**：在 `dross_anomaly_gate` 与 `airknife_shard_agg` 之间预留连续置信权重乘子接口，二期支持对持续漂移的测厚探头分片实施软降权，并按水位窗口定期落盘增量对账快照。
