"""workflow_id 的字符集与长度契约。

历史实现禁止 flow 名含 `:`，理由是 journal topic（`workflow:{id}`）与结果
分槽键做字符串前缀扫描时，`a` 与 `a:b` 会互相包含。该歧义已由存储层的
**topic 长度前缀**消除（`LmdbEventLog::key`、`keys::task_result_prefix`），
因此这里钉住两件事：

1. 含 `:` 的 flow 名可以正常提交与执行——不再有装饰期禁令；
2. 超出话题预算的 id 在提交期报 `ConfigError`，而不是在 gossip 侧被静默
   降级为无效话题（跨节点失效、本地无感知）。

存储层的前缀隔离本身由 Rust 用例
`lmdb_event_log_topics_with_colons_are_isolated` 直接覆盖（`workflow:a` 与
`workflow:a:b` 的读/裁剪互不影响），此处不重复构造。
"""

from __future__ import annotations

import pytest

from actant import Runtime, flow, task
from actant.exceptions import ConfigError


@task(name="wfs_double")
def _double(x: int) -> int:
    return x * 2


@flow(name="team:job", version=1)
def _colon_flow(x: int) -> int:
    # 必须用 `.submit(...)` 走编排路径：直接调用 task 是本地纯函数求值
    # （`Task.__call__`），既不建工作流外壳也不落节点——那样测不到 id 约定。
    return _double.submit(x).result() + 1


@flow(name="x" * 300, version=1)
def _overlong_flow(x: int) -> int:
    # flow 外壳惰性创建：只有真正 submit 节点时才落盘并校验 id。
    return _double.submit(x).result()


def test_colon_in_flow_name_runs_end_to_end(tmp_path) -> None:
    """含 `:` 的 flow 名可提交、落盘、执行；同一 data_dir 重新打开后可继续运行。

    第二次启动同时验证恢复期的 topic 扫描：`list_topics` 返回的
    `workflow:team:job-<uuid>` 必须能被 `strip_prefix` 还原成 id，不能因为
    冒号被当成别的命名空间。
    """
    data_dir = str(tmp_path / "data")
    first = Runtime(name="wfs-node", data_dir=data_dir)
    first.start()
    try:
        assert _colon_flow(3) == 7
    finally:
        first.stop()

    second = Runtime(name="wfs-node", data_dir=data_dir)
    second.start()
    try:
        assert _colon_flow(3) == 7
    finally:
        second.stop()


def test_overlong_flow_name_is_rejected_with_topic_budget(tmp_path) -> None:
    """超长 flow 名在提交期失败，错误信息指明话题预算。"""
    rt = Runtime(name="wfs-node", data_dir=str(tmp_path / "data"))
    rt.start()
    try:
        with pytest.raises(ConfigError, match="budget"):
            _overlong_flow(1)
    finally:
        rt.stop()

