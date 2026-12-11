# 架构设计与模块说明

## 1. 总体分层与无环依赖 (DAG)

`trashrack_head_reduce` 采用纯 Python 3.11 标准库实现，按领域职责划分为 7 个物理独立子包以及顶层编排引擎、CLI 与 HTTP 服务。所有子包之间严格遵循单向有向无环图（DAG），跨模块仅通过各子包的 `models.py`、`service.py` 或 `__init__.py` 公开接口交互。

```text
  hydro_snap_ledger (规则账本 / WAL 乐观锁 / 幂等提交与回滚)
          │
          ├───────────────────────────────────────────────────────────┐
          ▼                                                           │
  intake_bay_loader (因果水位线过滤 / 落闸空孔掩码 / 规范排序)          │
          │                                                           │
          ▼                                                           │
  headloss_mask_norm (高基线偏移中心化 / 零方差与空孔保护)             │
          │                                                           │
          ▼                                                           │
  bay_panel_reducer (Decimal-24 精确分片归约 / 五态等价 / 迟到撤回)    │
          │                                                           │
          ├──────────────────────────┐                                │
          ▼                          ▼                                │
  debris_surge_guard        rake_cycle_accum ◄────────────────────────┘
  (防上下溢涌堵权重/隔离)    (微批梯度累积/限幅/衰减/换版隔离)
          │                          │
          └────────────┬─────────────┘
                       ▼
               rack_equiv_bench (五态对拍验证 / tracemalloc 基准)
                       │
                       ▼
           engine.py -> http_api.py / cli.py -> __main__.py
```

## 2. 七大领域子包职责

1. `intake_bay_loader`
   - 负责解析原始孔口压差与流量采样，执行因果水位线过滤（拦截 `ts_ms > watermark_ms` 的超前读数）、检修落闸与填充占位掩码判定、缺失哨兵清洗、批内重复样本去重，并输出按 `(bay_id, panel_id, ts_ms, sample_id)` 规范排序的加载帧。
2. `headloss_mask_norm`
   - 负责基于当前生效规则中的基线与方差下限对有效采样进行高基线中心化缩放。通过提取孔口首个规范有效样本作为局部偏移锚点，在高精度十进制算术下计算中心化残差与样本方差，避免高程大基线引起的有效数字抵消；对零方差与全掩码空孔提供安全回退路径。
3. `bay_panel_reducer`
   - 核心确定性归约器，采用 `decimal.Decimal` 24 位有效数字上下文（`ROUND_HALF_EVEN`）维护分孔口充分统计量（有效计数、权重和、加权均值、加权二阶中心矩、流量和与规范校验和）。
   - 支持任意分片状态的可结合、可交换合并（parallel merge），保证单条、微批、整批、乱序与多孔分片归约完全一致。同时维护有界提交历史缓冲区（默认上限 256 条），支持迟到或纠错批次的精确逆向撤回。
   - 新增 `retract_batch_with_shards`（基于账本持久化分片的逆向撤回，覆盖内存淘汰与重启场景）、`rebuild_version`（按规范提交顺序重放分片的确定性整批重建）与 `version_keys`，使内存态可在任意时刻仅凭持久化证据无损重建。
4. `debris_surge_guard`
   - 基于各孔口归约压差、流量比与规则阈值计算汛期漂浮物涌堵风险得分。使用最大值平移的指数归一化计算各活跃孔口清污优先级权重，在极端分值下杜绝上溢或下溢；对超过规则 `surge_z_limit` 的异常孔口实施确定性离群隔离。
5. `rake_cycle_accum`
   - 面向抓斗清污机步进控制的微批梯度累积器。以 `Decimal(24)` 按规则版本分区保存累积梯度向量，支持将单一步长拆分为任意微批累加后再统一执行 L2 范数限幅与指数衰减调度；当规则版本升级或回滚时自动隔离旧版本累积态，防止跨版污染。
   - 新增 `reset_version_state` 与 `replay_step_from_snapshot`：纠错或重启后按原始提交顺序重放每批梯度、限幅与衰减序列，使重建后的抓斗排程与剔除误报批后的整批重算逐位一致，且不触发跨版本版本围栏。
6. `hydro_snap_ledger`
   - 基于 SQLite WAL 模式的持久化规则与快照账本，包含 `hydro_rules`、`bay_commits`、`rack_snapshots` 与 `bay_commit_shards` 四张核心表。通过 `BEGIN IMMEDIATE` 事务与修订号乐观锁防止并发写冲突，提供 `batch_key` 幂等重放、撤回标记以及规则版本回滚能力，并将当前生效版本传播至全部下游模块。
   - `bay_commit_shards` 以紧凑 Decimal 字符串持久化每批每孔充分统计量（全掩码批写入空哨兵行），是精确撤回与跨重启重放的权威证据；撤回在同一事务内删除对应分片行，崩溃重试也不会重复扣减。`check_retraction_eligibility` 输出 `retractable / already_retracted / out_of_retention / unknown_batch` 四态判定，`purge_shard_retention` 强制执行持久化保留界并仅清理分片、保留审计行。
7. `rack_equiv_bench`
   - 提供端到端五态等价验证器（single / micro-batch / full-batch / shuffled / sharded + padding 注入 + 迟到撤回 + 规则切换回滚对拍）以及基于 `tracemalloc` 的吞吐量、P95 延迟与线性内存增长基准测试。

## 3. 顶层编排与接口层

- `engine.py` (`TrashrackAlignmentEngine`): 组合 7 个子包，统一管理活动规则版本拉取、批提交幂等校验、规范化加载、高基线中心化、精确分片归约、涌堵权重评估、清污梯度步进以及快照落盘。构造时通过 `rebuild_from_ledger` 从 SQLite 分片自动重放恢复，重启即得到与停机前一致的归约态与排程。
- `http_api.py`: 基于标准库 `http.server.ThreadingHTTPServer`，暴露 `/healthz`、`/routes` 及 `/api/v1/trashrack/*` 领域接口，并将请求调度抽离为无网络依赖的 `TrashrackRouter`，便于单元测试直接调用。
- `cli.py` / `__main__.py`: 提供 `demo`、`bench`、`fault-replay`、`serve` 四个子命令，全部输出结构化 JSON 诊断摘要。

## 4. 可撤回范围界定与纠错流水线

### 4.1 范围判定依据（四态）

可撤回性完全由持久化账本派生，不依赖易失内存，故隔班与重启后结论不变：

| 判定状态 | 条件 | 系统行为 | HTTP 语义 |
| --- | --- | --- | --- |
| `retractable` | 账本批次为 `COMMITTED` 且 `bay_commit_shards` 仍有其分片（含空哨兵） | 执行精确撤回并整批重算 | 200 |
| `already_retracted` | 账本批次已为 `RETRACTED` | 幂等无操作，不二次扣减 | 200 |
| `out_of_retention` | 审计行存在但分片已被保留策略清理 | 拒绝撤回，保持 `COMMITTED`，禁止“账本撤回、统计未变”的部分纠错 | 409 |
| `unknown_batch` | 账本无此 `batch_key` | 找不到目标 | 404 |

内存环形缓存（`ShardMergePolicy.max_commit_history` / `RetractionPolicy.in_memory_history`）的淘汰只影响快速逆向路径的命中率，不缩小可撤回范围；只要持久化分片仍在，淘汰批与重启后都可撤回。

### 4.2 撤回纠错流水线（整批重算等价）

1. `check_retraction_eligibility` 给出四态判定；`out_of_retention` 直接抛 `RetractionRejectedError`，不写任何状态。
2. `retract_commit_enforced` 在单事务内将 `bay_commits` 置 `RETRACTED` 并删除其 `bay_commit_shards` 行——事务原子性保证崩溃或重试下“要么扣一次、要么没扣”，重试撤回命中 `already_retracted` 绝不重复扣减。
3. `rebuild_from_ledger` 重放全部仍保留分片的 `COMMITTED` 批（被撤回批因分片行已删而天然缺席），对每个规则版本用同一套 `merge_pair` 结合算子重建孔口充分统计量，并按每批累积快照重放涌堵评估、梯度、L2 限幅与衰减序列，重建抓斗排程。
4. 因为重放与实时摄入走完全相同的确定性算子与规范顺序，重建结果等价于“误报批次从未存在”的整批重算：同一 `checkpoint_digest`、排程向量零偏差。其他批次的迟到有效样本随其所属批次正常参与重放，不会被误剔。

### 4.3 双层保留与汛期成本

- 内存层界：每版本环形缓存固定批数，常驻内存与稳态处理耗时不随运行时长增长。
- 持久化层界：`RetractionPolicy.durable_shard_batches`（默认 `None` 不限，可设固定批数）。仅持久化每批每孔 6 个定长 Decimal 字段，体量随“批数 × 活跃孔数”线性变化，与单批采样条数无关；汛期提高采样密度只改变单批充分统计量的合并成本，不增加撤回/重放的渐近复杂度，也不增加保留元组宽度。
- 查询入口：`GET /api/v1/trashrack/retraction-scope` 返回窗口配置、当前占用与（带 `batch_key` 时）单批资格判定；`GET /state` 与 `GET /audit` 同样内嵌 `retraction_window`。

## 5. Phase-2 演进挂载点

1. **动态微批打包钩子 (`bay_panel_reducer.models.ShardMergePolicy`)**：当前版本使用固定精度 `quantize_digits=24` 与静态分片键，后续可扩展 `dynamic_pack_window_ms` 与自适应微批打包校验器。
2. **双版本影子回滚钩子 (`rake_cycle_accum.service.RakeCycleAccumulator`)**：累积态已按 `rule_version` 独立字典分区存储，后续可接入影子版本旁路计算与差异阈值自动熔断回滚。
3. **离群孔口自适应降权与增量对账快照 (`debris_surge_guard` & `hydro_snap_ledger`)**：隔离清单已输出确定性分值与孔口元数据，后续可在 `rack_snapshots` 增量字段中写入衰减降权系数与跨站增量摘要。
