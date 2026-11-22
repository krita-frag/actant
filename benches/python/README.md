# Python 层性能基准测试

Actant Python API 性能基准：独立脚本形态（run_bench.py 与三个可独立运行的
观测脚本），覆盖任务调度与 flow 端到端路径。pytest-benchmark 风格的
bench_*.py 轨道已删除（不在 CI 执行范围，属双轨死设施）。

## 运行方式

### 1. 独立运行（推荐：输出 Markdown 表格）

```bash
# 完整运行（约 5-10 分钟）
.venv/bin/python benches/python/run_bench.py

# 快速模式（CI 烟雾测试，约 1-2 分钟）
.venv/bin/python benches/python/run_bench.py --quick

# 过滤特定分组
.venv/bin/python benches/python/run_bench.py --filter gather

# 输出 JSON 报告供后续对比
.venv/bin/python benches/python/run_bench.py --json /tmp/bench.json

# 延后项基准证据（host 扫描 / flow 结果落盘 / worker 大帧）
.venv/bin/python benches/python/deferred_bench.py
.venv/bin/python benches/python/deferred_bench.py --quick
```

## 前置条件

1. **必须先编译 Rust 扩展**：

   ```bash
   .venv/bin/maturin develop --release
   ```

2. **环境变量自动设置**：`ACTANT_DISCOVERY=none` 避免 iroh DNS 阻塞。

### 3. 进程池专项基准（独立脚本）

```bash
.venv/bin/python benches/python/bench_pool.py                         # 冷启动 + 池化收益 + 超时回收
.venv/bin/python benches/python/bench_pool.py --json /tmp/pool.json   # 输出 JSON 供入库
.venv/bin/python benches/python/bench_pool.py --workers 1 4 8 --reclaim-runs 6
```

测量三组与进程级隔离直接相关的特性（结果快照见 `results/bench_pool_result.json`）：
- `cold_start` — Runtime 启动耗时（含 worker 子进程 spawn）+ 首次任务端到端延迟（冷启动惩罚）
- `steady_state` — 热池稳态分发延迟（worker 复用，无进程创建）
- `timeout_reclaim` — 硬超时恢复周期：提交→超时暴露（含强杀+替补）、超时暴露→下一任务完成、扣除基线的纯回收开销

## 测试覆盖

| 文件 | 形态 | 测量内容 |
|------|------|----------|
| `run_bench.py` | 独立驱动 | 调度与 flow 端到端分组基准（nightly bench.yml 执行） |
| `bench_pool.py` | 独立脚本 | 进程池冷启动、池化收益、超时强杀回收延迟 |
| `deferred_bench.py` | 独立脚本 | 延后项证据：host 扫描、flow 返回值落盘、worker 大帧读取 |
| `task_throughput.py` | 独立脚本 | 任务吞吐观测 |
| `flow_concurrency.py` | 独立脚本 | flow 并发观测 |

## 输出指标

每项基准输出：

- `median` — 多次采样的中位数（毫秒）
- `op_time` — 单次操作延迟（微秒）
- `min` — 最快采样（毫秒）
- `stdev` — 采样标准差（毫秒）
- `n*r` — 单次采样内重复次数 × 采样次数

## 与同类项目对比

参考 `bench_summary.md`（运行 Rust + Python 基准后生成）。
