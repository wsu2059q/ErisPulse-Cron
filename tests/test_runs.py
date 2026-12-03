"""执行记录（cron_runs）与调度器结果上报的回归测试。

覆盖：成功 / handler 抛异常 / handler 主动上报失败 / 最近结果汇总 /
重启中断标记 / 清理 / 保留期裁剪 / 倒序与条数 / 一次性任务推进。
"""

import json
import time

import pytest

from conftest import run


async def _make_interval(env, **kw):
    params = dict(
        task_type="interval",
        interval_seconds=3600,
        callback_data={"cmd": "echo hi"},
        label="check",
        source="test",
        next_run=time.time() + 3600,
    )
    params.update(kw)
    return await env.store.create_task(**params)


def _detail(run_row):
    detail = run_row["detail"]
    return json.loads(detail) if isinstance(detail, str) else detail


def test_success_run_recorded(env):
    async def scenario():
        await env.store.initialize()

        async def handler(info):
            info.setdefault("results", []).append(
                {"handler": "shell", "status": "success", "output": "hi"}
            )

        env.scheduler.register_handler(handler)
        seen = []

        async def listener(row):
            seen.append(row)

        env.scheduler.register_run_listener(listener)

        task_id = await _make_interval(env)
        info = await env.scheduler.trigger_task_now(task_id)

        assert info["task_id"] == task_id
        runs = await env.store.list_runs(task_id=task_id)
        assert len(runs) == 1
        row = runs[0]
        assert row["status"] == "success"
        assert row["trigger"] == "manual"
        assert row["duration_ms"] is not None and row["duration_ms"] >= 0
        assert row["finished_at"] is not None
        assert _detail(row)[0]["handler"] == "shell"
        assert len(seen) == 1 and seen[0]["id"] == row["id"]

    run(scenario())


def test_list_runs_newest_first(env):
    """回归：OrderBy 第二参数是 desc 布尔值，不能把 'started_at DESC' 当列名。"""

    async def scenario():
        await env.store.initialize()
        task_id = await _make_interval(env)
        await env.scheduler.trigger_task_now(task_id)
        time.sleep(0.01)
        await env.scheduler.trigger_task_now(task_id)

        runs = await env.store.list_runs(task_id=task_id)
        assert len(runs) == 2
        assert runs[0]["started_at"] > runs[1]["started_at"]

    run(scenario())


def test_list_runs_limit(env):
    async def scenario():
        await env.store.initialize()
        task_id = await _make_interval(env)
        for _ in range(3):
            await env.scheduler.trigger_task_now(task_id)
            time.sleep(0.01)

        assert len(await env.store.list_runs(task_id=task_id, limit=2)) == 2

    run(scenario())


def test_failed_handler_recorded(env):
    async def scenario():
        await env.store.initialize()

        async def bad(info):
            raise RuntimeError("boom")

        env.scheduler.register_handler(bad)
        task_id = await _make_interval(env)
        await env.scheduler.trigger_task_now(task_id)

        row = (await env.store.list_runs(task_id=task_id))[0]
        assert row["status"] == "failed"
        details = _detail(row)
        assert any("boom" in (d.get("error") or "") for d in details)

    run(scenario())


def test_reported_failure_marks_run_failed(env):
    async def scenario():
        await env.store.initialize()

        async def reporter(info):
            info.setdefault("results", []).append(
                {"handler": "http", "status": "failed", "error": "502"}
            )

        env.scheduler.register_handler(reporter)
        task_id = await _make_interval(env)
        await env.scheduler.trigger_task_now(task_id)

        row = (await env.store.list_runs(task_id=task_id))[0]
        assert row["status"] == "failed"
        assert _detail(row)[0]["error"] == "502"

    run(scenario())


def test_last_run_map_keeps_newest_finished(env):
    async def scenario():
        await env.store.initialize()
        task_id = await _make_interval(env)
        await env.scheduler.trigger_task_now(task_id)
        time.sleep(0.01)
        await env.scheduler.trigger_task_now(task_id)
        # 再留一条 running，last_run_map 应跳过
        running_id = await env.store.start_run(
            {"id": task_id, "label": "check", "source": "test"}, "scheduled"
        )

        last = (await env.store.last_run_map())[task_id]
        assert last["status"] == "success"
        assert last["id"] != running_id

    run(scenario())


def test_mark_interrupted_runs(env):
    async def scenario():
        await env.store.initialize()
        await env.store.start_run({"id": "t1", "label": "x", "source": "test"}, "scheduled")
        await env.store.mark_interrupted_runs()

        row = (await env.store.list_runs(task_id="t1"))[0]
        assert row["status"] == "failed"
        assert row["finished_at"] is not None
        assert _detail(row)[0]["error"] == "interrupted by restart"

    run(scenario())


def test_clear_runs_scoped_and_all(env):
    async def scenario():
        await env.store.initialize()
        t1 = await _make_interval(env, label="one")
        t2 = await _make_interval(env, label="two")
        await env.scheduler.trigger_task_now(t1)
        await env.scheduler.trigger_task_now(t2)

        await env.store.clear_runs(t1)
        assert await env.store.list_runs(task_id=t1) == []
        assert len(await env.store.list_runs(task_id=t2)) == 1

        await env.store.clear_runs()
        assert await env.store.list_runs() == []

    run(scenario())


def test_prune_runs(env):
    async def scenario():
        from ErisPulse import sdk
        from Cron.store import RUNS_TABLE_NAME

        await env.store.initialize()
        task_id = await _make_interval(env)
        await env.scheduler.trigger_task_now(task_id)
        row = (await env.store.list_runs(task_id=task_id))[0]

        old = time.time() - 86400 * 40
        await (
            sdk.storage.Table(RUNS_TABLE_NAME)
            .Update({"started_at": old})
            .Where("id = ?", row["id"])
            .aExecute()
        )
        await env.store.prune_runs()

        assert await env.store.list_runs(task_id=task_id) == []

    run(scenario())


def test_once_task_completed_after_manual_run(env):
    async def scenario():
        await env.store.initialize()
        task_id = await env.store.create_task(
            task_type="once",
            trigger_at=time.time() + 999,
            next_run=time.time() + 999,
            callback_data={},
            label="once",
            source="test",
        )
        await env.scheduler.trigger_task_now(task_id)

        task = await env.store.get_task(task_id)
        assert task["status"] == "completed"

    run(scenario())


@pytest.mark.parametrize("task_id", [None, ""])
def test_clear_runs_accepts_empty_task_id(env, task_id):
    """空 task_id 与 None 一样表示清空全部，不能误删成条件 task_id = ''。"""

    async def scenario():
        await env.store.initialize()
        tid = await _make_interval(env)
        await env.scheduler.trigger_task_now(tid)
        await env.store.clear_runs(task_id)
        assert await env.store.list_runs() == []

    run(scenario())
