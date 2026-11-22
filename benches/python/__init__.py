"""Python 层 Actant 性能基准。

两种形态，职责互补：

- ``run_bench.py`` — pytest-benchmark 之外的独立基准驱动（nightly bench.yml
  实际执行，产出带时间戳的结果到 ``results/``），覆盖任务调度与 flow 端到端；
- ``bench_pool.py`` / ``task_throughput.py`` / ``flow_concurrency.py`` —
  独立可运行脚本（architecture/execution-model.md 引用的观测入口）。

pytest-benchmark 风格的 ``bench_*.py`` 轨道已删除：它们不在 CI 的
testpaths 内、bench.yml 也不执行，属于永不运行的双轨基准设施。
"""
