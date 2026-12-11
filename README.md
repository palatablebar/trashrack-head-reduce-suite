> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 水电站拦污栅水头压差淤堵微批分片聚合与重排等价 (`trashrack_head_reduce`)

面向大型水电站进水口拦污栅监控与清污步进调度的纯 Python 3.11 标准库后端服务。系统针对多孔口、多栅叶的水头压差与流量微批采样，提供逐条、微批、合批、乱序与多孔分片五态精确数值等价聚合、高基线偏移保护、检修落闸与空孔掩码隔离、汛期涌堵防上下溢权重分配以及 SQLite WAL 规则版本账本。

## 1. 本地纯 Python 运行与测试

本工程零第三方依赖，仅使用 Python 3.11 标准库，可直接在本地运行全量单元测试与命令行诊断工具：

```bash
# 运行全量单元测试（标准库 unittest，全量耗时 < 0.8s）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 若本地已安装 pytest，也可直接运行
pytest -q

# 运行合成水电站压差对齐全流程示例
PYTHONPATH=src python3 -m trashrack_head_reduce.cli demo

# 运行吞吐、P95 延迟与 tracemalloc 内存基准
PYTHONPATH=src python3 -m trashrack_head_reduce.cli bench --items 400 --batches 8

# 运行五态重排等价、填充隔离、迟到撤回与版本回滚故障重放
PYTHONPATH=src python3 -m trashrack_head_reduce.cli fault-replay

# 启动本地 HTTP API 服务（默认监听 127.0.0.1:8000）
PYTHONPATH=src python3 -m trashrack_head_reduce.cli serve --host 127.0.0.1 --port 8000
```

## 2. 系统架构与 7 个核心模块

源码位于 `src/trashrack_head_reduce/`，按单向无环图（DAG）组织为 7 个独立子包：

| 子包 | 职责说明 | 公开入口 |
| --- | --- | --- |
| `intake_bay_loader` | 进水口压差/流量采样接入、因果水位线过滤、检修落闸与空孔掩码、规范排序 | `models.py`, `service.py` |
| `headloss_mask_norm` | 高基线上下游水头压差中心化缩放、零方差回退与空孔口安全保护 | `models.py`, `service.py` |
| `bay_panel_reducer` | 24 位精度 `Decimal` 分片归约、五态重排等价合并、有界迟到批撤回与基于持久化分片的确定性整批重建 | `models.py`, `service.py` |
| `debris_surge_guard` | 汛期漂浮物涌堵得分计算、防上下溢归一化权重分配与离群孔口隔离 | `models.py`, `service.py` |
| `rake_cycle_accum` | 抓斗清污机频次与压差梯度微批累积、范数限幅、衰减调度、换版隔离与撤回后确定性重放 | `models.py`, `service.py` |
| `hydro_snap_ledger` | SQLite WAL 规则账本 (`hydro_rules`/`bay_commits`/`rack_snapshots`/`bay_commit_shards`)、乐观锁、幂等重放、回滚、撤回资格四态判定与双层保留 | `models.py`, `service.py` |
| `rack_equiv_bench` | 五态等价对拍验证器与 `tracemalloc` O(N) 吞吐/内存基准工具 | `models.py`, `service.py` |

顶层编排文件：
- `src/trashrack_head_reduce/engine.py`：端到端对齐编排引擎，负责将账本生效规则版本同步至全部下游模块。
- `src/trashrack_head_reduce/http_api.py`：标准库多线程 HTTP 服务与无网络依赖的路由分发器。
- `src/trashrack_head_reduce/cli.py` / `__main__.py`：命令行入口，支持 `demo`、`bench`、`fault-replay`、`serve`。

## 3. HTTP 接口清单与 Phase-2 演进预留

服务暴露以下 JSON 接口：

- `GET /healthz`：健康检查与当前账本活跃版本探针。
- `GET /routes`：返回全部已注册路由与方法说明。
- `POST /api/v1/trashrack/bays`：提交一批孔口压差采样并执行对齐聚合、涌堵评估、清污步进与账本落盘（支持 `batch_key` 幂等重放）。
- `GET /api/v1/trashrack/state`：查询当前生效规则版本、各孔口归约统计、清污累积态与最新检查点摘要。
- `GET /api/v1/trashrack/audit`：查询已提交/已撤回批次审计记录、离群隔离孔口清单与水位线状态。
- `POST /api/v1/trashrack/rollback`：切换或回滚至指定规则版本，隔离旧版本累积器并刷新下游门限。
- `POST /api/v1/trashrack/retract`：按 `batch_key` 执行幂等撤回；账本置撤回的同事务删除持久化分片，并触发全量确定性重放，使各孔压差、涌堵权重与抓斗排程与剔除该批后的整批重算一致。超出保留窗口返回 `409`，未知批次返回 `404`，重试撤回不重复扣减。
- `GET /api/v1/trashrack/retraction-scope`：返回可撤回窗口配置与占用；带 `batch_key` 查询参数时返回该批的四态资格判定（`retractable` / `already_retracted` / `out_of_retention` / `unknown_batch`）及依据。

### 可撤回范围与依据（纠错边界）

- **可撤回**：批次状态为 `COMMITTED` 且其每批每孔 Decimal 充分统计量分片仍持久化在 `bay_commit_shards` 中。内存环形缓存淘汰或进程重启都不影响该资格——撤回走持久化证据而非易失内存。
- **不可撤回（显式拒绝）**：分片已被保留策略清理（`out_of_retention`，HTTP 409）。系统拒绝“只改账本、不更正统计”的部分纠错，审计行保留但状态维持 `COMMITTED`；未知 `batch_key` 返回 404；已撤回批重复请求为幂等无操作。
- **双层有界保留**：内存层 `in_memory_history`（默认 256 批/版本）约束常驻内存；持久化层 `durable_shard_batches` 默认不限、可配固定批数，仅存紧凑充分统计量（与单批采样条数无关），故汛期采样加密不增加撤回/重放的渐近耗时与内存。
- 纠错一致性验证脚本：`PYTHONPATH=src python3 scripts/verify_retraction_correction.py`（覆盖隔班淘汰、重启重放、重试幂等、迟到样本保留、保留期拒绝与 HTTP 语义）。

Phase-2 演进预留详见 [docs/DESIGN.md](docs/DESIGN.md) 与 [docs/SPEC.md](docs/SPEC.md)，包括动态微批打包对齐、双版本影子回滚验证与离群孔口自适应降权增量快照。

## 4. 可选容器化部署

如需在容器环境中运行 HTTP 服务（宿主机端口映射 `18466:8000`），可执行：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18466/healthz
docker compose down
```
