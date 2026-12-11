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
| `bay_panel_reducer` | 24 位精度 `Decimal` 分片归约、五态重排等价合并与有界迟到批撤回 | `models.py`, `service.py` |
| `debris_surge_guard` | 汛期漂浮物涌堵得分计算、防上下溢归一化权重分配与离群孔口隔离 | `models.py`, `service.py` |
| `rake_cycle_accum` | 抓斗清污机频次与压差梯度微批累积、范数限幅、衰减调度与换版隔离 | `models.py`, `service.py` |
| `hydro_snap_ledger` | SQLite WAL 规则账本 (`hydro_rules`/`bay_commits`/`rack_snapshots`)、乐观锁、幂等重放与回滚 | `models.py`, `service.py` |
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
- `POST /api/v1/trashrack/retract`：按 `batch_key` 执行迟到分片幂等撤回并恢复归约统计。

Phase-2 演进预留详见 [docs/DESIGN.md](docs/DESIGN.md) 与 [docs/SPEC.md](docs/SPEC.md)，包括动态微批打包对齐、双版本影子回滚验证与离群孔口自适应降权增量快照。

## 4. 可选容器化部署

如需在容器环境中运行 HTTP 服务（宿主机端口映射 `18466:8000`），可执行：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18466/healthz
docker compose down
```
