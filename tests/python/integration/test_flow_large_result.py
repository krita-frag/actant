"""flow 节点大结果回归：结果 >4MiB 不再让工作流永久挂起。

历史缺陷：flow 节点结果经 ``report_task_result`` 编码进 actor 消息，而 actor
侧 ``decode`` 上限是 4 MiB。超过即被确定性拒绝（``workflow actor rejected
task result; no verdict will follow``），orchestrator 永不推进，``flow`` 调用
与句柄一起永久等待。

修复口径：控制面（actor 消息 / journal / exec 快照）只承载结果引用帧
``[0x02][BlobRef]``，结果正文留在 blob store；消费侧按引用拉取。本测试直接
驱动生产路径（``@flow`` + ``@task``），断言大结果正确返回且不挂起。
"""

from __future__ import annotations

import hashlib

import pytest

from actant import Runtime, flow, task
from actant._internal.tasks.ref import REF_INLINE_THRESHOLD

# 5MB：刚越过已观测的 4 MiB actor 解码上限（历史必现挂起点）。
_SIZE_5MB = 5 * 1024 * 1024
# 32MB：远大于 wire 帧上限的默认值的量级，覆盖引用化后的端到端路径。
_SIZE_32MB = 32 * 1024 * 1024


def _pattern(size: int) -> bytes:
    return (bytes(range(256)) * (size // 256 + 1))[:size]


@task(name="flow_large_produce")
def _produce(size: int) -> bytes:
    return _pattern(size)


@flow(name="wf-large-result")
def _pipeline(size: int) -> bytes:
    return _produce.submit(size).result()


@pytest.mark.parametrize("size", [_SIZE_5MB, _SIZE_32MB], ids=["5mb", "32mb"])
@pytest.mark.timeout(180)
def test_flow_node_result_over_actor_decode_limit(size: int) -> None:
    """flow 节点返回 >4MiB 结果：工作流正常封口，值按引用还原。"""
    assert size > REF_INLINE_THRESHOLD  # 必须走引用路径
    expected = hashlib.sha256(_pattern(size)).hexdigest()

    with Runtime() as runtime:
        result = _pipeline(size)
        # 控制面（journal / exec 快照）只存引用：若结果正文仍被写进
        # TaskCompleted 事件，payload 会是 size 量级（历史存储放大）。
        completed = [
            record["payload"]
            for workflow_id in runtime.list_workflows(include_archived=True)
            for record in runtime.get_workflow_journal(workflow_id)
            if record.get("kind") == "task_completed"
        ]

    assert isinstance(result, bytes)
    assert len(result) == size
    assert hashlib.sha256(result).hexdigest() == expected
    assert completed, "workflow journal must contain a task_completed record"
    assert all(len(payload) < 1024 for payload in completed), (
        "control plane must store a result reference, not the full frame"
    )
