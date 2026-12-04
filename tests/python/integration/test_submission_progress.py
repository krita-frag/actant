"""提交组逐项进度与结果句柄集成测试。

验证核心 `SubmissionTracker` 经结果通道终态事件计数：成功/失败分档、
`pending` 收敛到 0、`finished` 置位、重复/未知查询的边界行为；以及
``Task.map`` 的拉链组参、``Submission`` 句柄（迭代 / 进度 / 整次取消）在真实
执行路径上的行为。
"""

from __future__ import annotations

import threading

import pytest

from actant import Runtime
from actant.tasks import Submission, SubmissionProgress, task


class TestSubmissionProgress:
    def test_progress_counts_success_and_failure(self) -> None:
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def maybe_fail(x: int) -> int:
                if x < 0:
                    raise ValueError("negative")
                return x * x

            submission = maybe_fail.map([1, 2, 3, -1])
            submission_id = submission.submission_id
            assert submission_id

            for handle in submission.futures[:3]:
                assert handle.result(timeout=30) > 0
            with pytest.raises(Exception, match="negative"):
                submission.futures[3].result(timeout=30)

            progress = rt.submission_progress(submission_id)
            assert progress is not None
            assert progress.submission_id == submission_id
            assert progress.total == 4
            assert progress.completed == 3
            assert progress.failed == 1
            assert progress.cancelled == 0
            assert progress.pending == 0
            assert progress.finished
        finally:
            rt.stop()

    def test_unknown_submission_returns_none(self) -> None:
        rt = Runtime.test()
        rt.start()
        try:
            assert rt.submission_progress("missing") is None
        finally:
            rt.stop()


    def test_submission_terminal_report_only_for_map_members(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """独立任务终态不跨 PyO3 边界上报提交进度。"""
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def identity(x: int) -> int:
                return x

            calls: list[tuple[str, str]] = []
            recorded = threading.Event()

            def _record(_runtime: Runtime, records: list[tuple[str, str]]) -> None:
                calls.extend(records)
                recorded.set()

            monkeypatch.setattr(Runtime, "_record_submission_terminals", _record)

            assert identity.submit(1).result(timeout=30) == 1
            assert calls == [], "独立任务不应上报提交进度"

            submission = identity.map([2])
            assert submission.result(timeout=30) == [2]
            assert recorded.wait(5), "map 成员终态必须上报提交进度"
            assert [state for _task_id, state in calls] == ["completed"]
        finally:
            rt.stop()


class TestMapSubmission:
    """``Task.map`` 按 zip 语义逐项组参，返回可迭代出结果的 ``Submission``。"""

    def test_map_zips_positional_arguments(self) -> None:
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def add(a: int, b: int) -> int:
                return a + b

            submission = add.map([1, 3], [2, 4])
            submission_id = submission.submission_id
            assert submission_id
            assert submission.result() == [3, 7]

            progress = rt.submission_progress(submission_id)
            assert progress is not None
            assert progress.total == 2
            assert progress.completed == 2
        finally:
            rt.stop()

    def test_map_truncates_to_shortest_iterable(self) -> None:
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def add(a: int, b: int) -> int:
                return a + b

            submission = add.map([1, 2, 3], [10, 20])
            assert list(submission) == [11, 22]
        finally:
            rt.stop()

    def test_map_requires_at_least_one_iterable(self) -> None:
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def identity(x: int) -> int:
                return x

            with pytest.raises(TypeError, match="at least one iterable"):
                identity.map()
        finally:
            rt.stop()


class TestSubmission:
    """``Submission`` 迭代产出结果；句柄走 ``futures``，进度与取消委托 Runtime。"""

    def test_submission_exposes_results_iteration_and_progress(self) -> None:
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def square(x: int) -> int:
                return x * x

            submission = square.map([1, 2, 3])

            assert isinstance(submission, Submission)
            assert submission.submission_id
            assert len(submission) == 3
            assert len({handle.task_id for handle in submission.futures}) == 3
            assert submission[0] == 1
            assert submission[1:] == (4, 9)
            assert list(submission) == [1, 4, 9], "迭代顺序必须与提交顺序一致"
            assert submission.result() == [1, 4, 9]

            progress = submission.progress()
            assert isinstance(progress, SubmissionProgress)
            assert progress.total == 3
            assert progress.completed == 3
        finally:
            rt.stop()

    def test_submission_auto_generates_id_and_tracks_progress(self) -> None:
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def identity(x: int) -> int:
                return x

            submission = identity.map([1, 2])
            assert submission.submission_id
            assert submission.progress() is not None
            assert list(submission) == [1, 2]

            progress = submission.progress()
            assert progress is not None
            assert progress.total == 2
            assert progress.completed == 2
            assert progress.finished is True
        finally:
            rt.stop()

    def test_empty_submission_returns_zero_snapshot(self) -> None:
        """空输入不进入核心注册表，本地返回零值快照。"""
        rt = Runtime.test()
        rt.start()
        try:

            @task
            def identity(x: int) -> int:
                return x

            submission = identity.map([])

            assert len(submission) == 0
            assert list(submission) == []
            assert submission.result() == []
            assert submission.submission_id
            progress = submission.progress()
            assert progress is not None
            assert progress.total == 0
            assert progress.finished is True
            assert rt.submission_progress(submission.submission_id) is None
        finally:
            rt.stop()

    def test_submission_cancel_settles_pending_handles(self) -> None:
        """未派发的提交成员取消后立即结算为 cancelled（排队期占位终态）。"""
        rt = Runtime.test()
        rt.start()
        try:

            @task(where={"zone": "never-provisioned"})
            def never_runs(x: int) -> int:
                return x

            submission = never_runs.map([1, 2, 3])
            assert submission.cancel() == 3
            assert [handle.state for handle in submission.futures] == ["cancelled"] * 3
        finally:
            rt.stop()

    def test_submission_cancel_is_idempotent_on_cancelled_handles(self) -> None:
        """重复整次取消幂等：已取消（占位终态）句柄的取消请求按已提交计数。"""
        rt = Runtime.test()
        rt.start()
        try:

            @task(where={"zone": "never-provisioned"})
            def never_runs(x: int) -> int:
                return x

            submission = never_runs.map([1, 2])

            assert submission.cancel() == 2
            assert submission.cancel() == 2
        finally:
            rt.stop()
