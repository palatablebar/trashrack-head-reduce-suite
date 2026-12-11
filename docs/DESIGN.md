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
4. `debris_surge_guard`
   - 基于各孔口归约压差、流量比与规则阈值计算汛期漂浮物涌堵风险得分。使用最大值平移的指数归一化计算各活跃孔口清污优先级权重，在极端分值下杜绝上溢或下溢；对超过规则 `surge_z_limit` 的异常孔口实施确定性离群隔离。
5. `rake_cycle_accum`
   - 面向抓斗清污机步进控制的微批梯度累积器。以 `Decimal(24)` 按规则版本分区保存累积梯度向量，支持将单一步长拆分为任意微批累加后再统一执行 L2 范数限幅与指数衰减调度；当规则版本升级或回滚时自动隔离旧版本累积态，防止跨版污染。
6. `hydro_snap_ledger`
   - 基于 SQLite WAL 模式的持久化规则与快照账本，包含 `hydro_rules`、`bay_commits` 与 `rack_snapshots` 三张核心表。通过 `BEGIN IMMEDIATE` 事务与修订号乐观锁防止并发写冲突，提供 `batch_key` 幂等重放、撤回标记以及规则版本回滚能力，并将当前生效版本传播至全部下游模块。
7. `rack_equiv_bench`
   - 提供端到端五态等价验证器（single / micro-batch / full-batch / shuffled / sharded + padding 注入 + 迟到撤回 + 规则切换回滚对拍）以及基于 `tracemalloc` 的吞吐量、P95 延迟与线性内存增长基准测试。

## 3. 顶层编排与接口层

- `engine.py` (`TrashrackAlignmentEngine`): 组合 7 个子包，统一管理活动规则版本拉取、批提交幂等校验、规范化加载、高基线中心化、精确分片归约、涌堵权重评估、清污梯度步进以及快照落盘。
- `http_api.py`: 基于标准库 `http.server.ThreadingHTTPServer`，暴露 `/healthz`、`/routes` 及 `/api/v1/trashrack/*` 领域接口，并将请求调度抽离为无网络依赖的 `TrashrackRouter`，便于单元测试直接调用。
- `cli.py` / `__main__.py`: 提供 `demo`、`bench`、`fault-replay`、`serve` 四个子命令，全部输出结构化 JSON 诊断摘要。

## 4. Phase-2 演进挂载点

1. **动态微批打包钩子 (`bay_panel_reducer.models.ShardMergePolicy`)**：当前版本使用固定精度 `quantize_digits=24` 与静态分片键，后续可扩展 `dynamic_pack_window_ms` 与自适应微批打包校验器。
2. **双版本影子回滚钩子 (`rake_cycle_accum.service.RakeCycleAccumulator`)**：累积态已按 `rule_version` 独立字典分区存储，后续可接入影子版本旁路计算与差异阈值自动熔断回滚。
3. **离群孔口自适应降权与增量对账快照 (`debris_surge_guard` & `hydro_snap_ledger`)**：隔离清单已输出确定性分值与孔口元数据，后续可在 `rack_snapshots` 增量字段中写入衰减降权系数与跨站增量摘要。
