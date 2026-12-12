import asyncio
import io
import json
import os
import time
import uuid
from contextlib import redirect_stderr, redirect_stdout
from typing import Any, Awaitable, Callable, Dict, List, Optional
from urllib.request import Request as UrlRequest, urlopen

from ErisPulse import sdk
from ErisPulse.Core.Bases import BaseModule
from ErisPulse.loaders import ModuleLoadStrategy

from .scheduler import Scheduler, TriggerHandler
from .store import Store


class Main(BaseModule):
    def __init__(self):
        self.sdk = sdk
        self.logger = sdk.logger.get_child("Cron")
        self._store: Optional[Store] = None
        self._scheduler: Optional[Scheduler] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._tasks_mirror: Dict[str, dict] = {}
        self._dashboard: Optional[object] = None
        self._builtin_handler: Optional[TriggerHandler] = None

    @staticmethod
    def get_load_strategy():
        return ModuleLoadStrategy(
            lazy_load=False,
            priority=100,
        )

    @staticmethod
    def get_meta():
        try:
            from ErisPulse.Core.Bases import ModuleMeta
        except ImportError:
            ModuleMeta = None
        info = dict(
            min_sdk_version="2.10.0",
            name="Cron",
            description="定时任务调度：一次性 / 间隔 / Cron 表达式，支持 shell / python / http / message 触发动作",
            version="2.1.1",
            group="工具",
            tags=["cron", "scheduler", "timer"],
            services=[
                {"name": "cron", "description": "创建 cron 表达式定时任务；callback_data 传 {'__cron_action': 'shell'|'python'|'http'|'message', ...} 可在触发时自动执行对应动作"},
                {"name": "once", "description": "创建一次性定时任务（delay 秒数或 trigger_at 时间戳二选一）；callback_data 用法同 cron"},
                {"name": "interval", "description": "创建固定间隔定时任务（interval_seconds 秒，可用 max_runs 限次）；callback_data 用法同 cron"},
                {"name": "list_tasks", "description": "列出定时任务，可按 source / status / task_type 过滤"},
                {"name": "get_task", "description": "按 id 查询单个定时任务详情"},
                {"name": "cancel", "description": "取消待触发状态的定时任务"},
                {"name": "pause", "description": "暂停定时任务"},
                {"name": "resume", "description": "恢复已暂停的定时任务"},
                {"name": "trigger_now", "description": "立即触发一次指定任务"},
                {"name": "delete_task", "description": "删除定时任务记录"},
                {"name": "cleanup", "description": "清理已完成任务记录，默认保留最近 7 天"},
                {"name": "list_runs", "description": "列出执行记录（可按 task_id 过滤），每条含触发方式、耗时、成败与各 handler 上报的详情"},
            ],
        )
        if ModuleMeta is None:
            return info
        return ModuleMeta(**info)

    def _ensure_initialized(self):
        if self._store is None or self._scheduler is None:
            raise RuntimeError("Cron module is not loaded yet")

    async def on_load(self, event):
        self._loop = asyncio.get_running_loop()
        self._store = Store()
        await self._store.initialize()
        self._scheduler = Scheduler(self._store)
        self._tasks_mirror = {t["id"]: t for t in await self._store.list_tasks()}
        await self._scheduler.start()

        self._register_builtin_actions()

        from .dashboard import DashboardIntegration
        self._dashboard = DashboardIntegration(self)
        self._dashboard.setup()

        self.logger.info("Cron module loaded")

    async def on_unload(self, event):
        if self._dashboard:
            self._dashboard.teardown()
            self._dashboard = None
        if self._builtin_handler:
            self.off_trigger(self._builtin_handler)
            self._builtin_handler = None
        if self._scheduler:
            await self._scheduler.stop()
        self.logger.info("Cron module unloaded")

    # ==================== Public API ====================

    # ==================== 同步公共 API（兼容签名） ====================
    # 内部实现是 async（_a 前缀，存储走异步驱动，事件循环内零同步阻塞）。
    # 同步入口按调用上下文分派：
    # - 事件循环内（模块 handler 等绝大多数场景）：操作转为同一循环内的后台
    #   任务立即返回，不阻塞循环；返回值为受理结果——创建型同步预生成并返回
    #   task_id，操作型返回 True（已受理），查询型返回会话内任务镜像（最终一致，
    #   写操作即时更新；精确历史请看面板）。
    # - 无事件循环的上下文（普通线程）：提交回主循环执行并等待真实结果。

    def _dispatch(self, coro_factory, *, loop_result=None, mirror_patch: Optional[dict] = None,
                  mirror_query=None):
        loop = self._loop
        if loop is None:
            raise RuntimeError("Cron module is not loaded yet")
        in_loop = True
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            in_loop = False
        coro = coro_factory()
        if in_loop:
            if mirror_patch:
                self._apply_mirror(mirror_patch)
            loop.create_task(coro)
            if mirror_query is not None:
                return mirror_query()
            return loop_result
# 无事件循环的调用线程：投回主循环执行并等待真实结果（阻塞的是调用线程本身）
        async def _run():
            result = await coro
            if mirror_patch:
                self._apply_mirror(mirror_patch)
            return result

        import concurrent.futures as _cf
        fut = asyncio.run_coroutine_threadsafe(_run(), loop)
        try:
            return fut.result(timeout=30)
        except _cf.TimeoutError:
            fut.cancel()
            raise RuntimeError("Cron sync call timed out after 30s")

    def _apply_mirror(self, patch: dict) -> None:
        for task_id, task in patch.items():
            if task is None:
                self._tasks_mirror.pop(task_id, None)
            else:
                self._tasks_mirror[task_id] = task

    def once(self,
             delay: Optional[float] = None,
             trigger_at: Optional[float] = None,
             callback_data: Any = None,
             label: Optional[str] = None,
             source: Optional[str] = None,
             missed_policy: str = "fire_immediately") -> str:
        if delay is None and trigger_at is None:
            raise ValueError("Must specify either 'delay' or 'trigger_at'")
        if delay is not None and trigger_at is not None:
            raise ValueError("Specify either 'delay' or 'trigger_at', not both")
        task_id = uuid.uuid4().hex
        next_run = self._scheduler.calc_first_next_run("once", trigger_at=trigger_at, delay=delay)
        trigger = trigger_at if trigger_at is not None else (time.time() + delay)
        mirror = {
            "id": task_id, "type": "once", "status": "pending", "source": source,
            "label": label, "callback_data": callback_data, "next_run": next_run,
            "trigger_at": trigger, "run_count": 0, "max_runs": 0,
        }
        return self._dispatch(
            lambda: self._aonce(delay=delay, trigger_at=trigger_at, callback_data=callback_data,
                                label=label, source=source, missed_policy=missed_policy,
                                task_id=task_id),
            loop_result=task_id, mirror_patch={task_id: mirror},
        )

    def interval(self,
                 interval_seconds: float,
                 callback_data: Any = None,
                 delay: Optional[float] = None,
                 max_runs: int = 0,
                 label: Optional[str] = None,
                 source: Optional[str] = None,
                 missed_policy: str = "fire_immediately") -> str:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be > 0")
        task_id = uuid.uuid4().hex
        next_run = self._scheduler.calc_first_next_run("interval", interval_seconds=interval_seconds, delay=delay)
        mirror = {
            "id": task_id, "type": "interval", "status": "pending", "source": source,
            "label": label, "callback_data": callback_data, "next_run": next_run,
            "interval_seconds": interval_seconds, "run_count": 0, "max_runs": max_runs,
        }
        return self._dispatch(
            lambda: self._ainterval(interval_seconds=interval_seconds, callback_data=callback_data,
                                    delay=delay, max_runs=max_runs, label=label, source=source,
                                    missed_policy=missed_policy, task_id=task_id),
            loop_result=task_id, mirror_patch={task_id: mirror},
        )

    def cron(self,
             expression: str,
             callback_data: Any = None,
             timezone: str = "Asia/Shanghai",
             max_runs: int = 0,
             label: Optional[str] = None,
             source: Optional[str] = None,
             missed_policy: str = "fire_immediately") -> str:
        task_id = uuid.uuid4().hex
        next_run = self._scheduler.calc_first_next_run("cron", cron_expr=expression, cron_timezone=timezone)
        mirror = {
            "id": task_id, "type": "cron", "status": "pending", "source": source,
            "label": label, "callback_data": callback_data, "next_run": next_run,
            "cron_expr": expression, "cron_timezone": timezone, "run_count": 0, "max_runs": max_runs,
        }
        return self._dispatch(
            lambda: self._acron(expression=expression, callback_data=callback_data,
                                timezone=timezone, max_runs=max_runs, label=label, source=source,
                                missed_policy=missed_policy, task_id=task_id),
            loop_result=task_id, mirror_patch={task_id: mirror},
        )

    def cancel(self, task_id: str) -> bool:
        patch = dict(self._tasks_mirror.get(task_id) or {})
        patch["status"] = "cancelled"
        return self._dispatch(lambda: self._acancel(task_id),
                              loop_result=True, mirror_patch={task_id: patch})

    def pause(self, task_id: str) -> bool:
        patch = dict(self._tasks_mirror.get(task_id) or {})
        patch["status"] = "paused"
        return self._dispatch(lambda: self._apause(task_id),
                              loop_result=True, mirror_patch={task_id: patch})

    def resume(self, task_id: str, *, reschedule: bool = False) -> bool:
        patch = dict(self._tasks_mirror.get(task_id) or {})
        patch["status"] = "pending"
        return self._dispatch(lambda: self._aresume(task_id, reschedule=reschedule),
                              loop_result=True, mirror_patch={task_id: patch})

    def get_task(self, task_id: str) -> Optional[dict]:
        found = self._tasks_mirror.get(task_id)
        return self._dispatch(lambda: self._aget_task(task_id),
                              mirror_query=lambda: (dict(found) if found else None))

    def list_tasks(self,
                   source: Optional[str] = None,
                   status: Optional[str] = None,
                   task_type: Optional[str] = None) -> List[dict]:
        def _from_mirror():
            rows = [dict(t) for t in self._tasks_mirror.values()]
            if source is not None:
                rows = [r for r in rows if r.get("source") == source]
            if status is not None:
                rows = [r for r in rows if r.get("status") == status]
            if task_type is not None:
                rows = [r for r in rows if r.get("type") == task_type]
            return rows
        return self._dispatch(lambda: self._alist_tasks(source=source, status=status, task_type=task_type),
                              mirror_query=_from_mirror)

    def trigger_now(self, task_id: str) -> Optional[dict]:
        return self._dispatch(lambda: self._atrigger_now(task_id), loop_result=None)

    def delete_task(self, task_id: str) -> bool:
        return self._dispatch(lambda: self._adelete_task(task_id),
                              loop_result=True, mirror_patch={task_id: None})

    def cleanup(self, max_age_seconds: float = 86400 * 7) -> int:
        return self._dispatch(lambda: self._acleanup(max_age_seconds=max_age_seconds), loop_result=0)

    async def _aonce(self,
                   delay: Optional[float] = None,
                   trigger_at: Optional[float] = None,
                   callback_data: Any = None,
                   label: Optional[str] = None,
                   source: Optional[str] = None,
                   missed_policy: str = "fire_immediately",
                          task_id: Optional[str] = None) -> str:
        self._ensure_initialized()

        if delay is not None and trigger_at is not None:
            raise ValueError("Specify either 'delay' or 'trigger_at', not both")
        if delay is None and trigger_at is None:
            raise ValueError("Must specify either 'delay' or 'trigger_at'")

        next_run = self._scheduler.calc_first_next_run(
            "once", trigger_at=trigger_at, delay=delay
        )

        actual_trigger_at = trigger_at if trigger_at is not None else (time.time() + delay)

        return await self._store.create_task(
            task_type="once",
            trigger_at=actual_trigger_at,
            callback_data=callback_data,
            label=label,
            source=source,
            next_run=next_run,
            missed_policy=missed_policy,
            task_id=task_id,
        )

    async def _ainterval(self,
                       interval_seconds: float,
                       callback_data: Any = None,
                       delay: Optional[float] = None,
                       max_runs: int = 0,
                       label: Optional[str] = None,
                       source: Optional[str] = None,
                       missed_policy: str = "fire_immediately",
                          task_id: Optional[str] = None) -> str:
        self._ensure_initialized()

        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be > 0")

        next_run = self._scheduler.calc_first_next_run(
            "interval",
            interval_seconds=interval_seconds,
            delay=delay,
        )

        return await self._store.create_task(
            task_type="interval",
            interval_seconds=interval_seconds,
            callback_data=callback_data,
            label=label,
            source=source,
            next_run=next_run,
            max_runs=max_runs,
            missed_policy=missed_policy,
            task_id=task_id,
        )

    async def _acron(self,
                   expression: str,
                   callback_data: Any = None,
                   timezone: str = "Asia/Shanghai",
                   max_runs: int = 0,
                   label: Optional[str] = None,
                   source: Optional[str] = None,
                   missed_policy: str = "fire_immediately",
                          task_id: Optional[str] = None) -> str:
        self._ensure_initialized()

        next_run = self._scheduler.calc_first_next_run(
            "cron",
            cron_expr=expression,
            cron_timezone=timezone,
        )

        return await self._store.create_task(
            task_type="cron",
            cron_expr=expression,
            cron_timezone=timezone,
            callback_data=callback_data,
            label=label,
            source=source,
            next_run=next_run,
            max_runs=max_runs,
            missed_policy=missed_policy,
            task_id=task_id,
        )

    async def list_runs(self, task_id: Optional[str] = None, limit: int = 100) -> List[dict]:
        """列出执行记录（纯异步：需在事件循环内 await）"""
        self._ensure_initialized()
        return await self._store.list_runs(task_id=task_id, limit=limit)

    async def last_run_map(self) -> Dict[str, dict]:
        """每个任务最近一次已结束的执行：{task_id: run}"""
        self._ensure_initialized()
        return await self._store.last_run_map()

    async def clear_runs(self, task_id: Optional[str] = None) -> None:
        """清空执行记录（不传 task_id 为全部）"""
        self._ensure_initialized()
        await self._store.clear_runs(task_id)

    def on_run_finished(self, listener) -> object:
        """订阅执行记录（每次任务执行落记录后回调，参数为 run 记录）"""
        self._ensure_initialized()
        self._scheduler.register_run_listener(listener)
        return listener

    def off_run_finished(self, listener):
        if self._scheduler:
            self._scheduler.unregister_run_listener(listener)

    def on_trigger(self, handler: TriggerHandler) -> TriggerHandler:
        self._ensure_initialized()
        self._scheduler.register_handler(handler)
        return handler

    def off_trigger(self, handler: TriggerHandler):
        self._ensure_initialized()
        self._scheduler.unregister_handler(handler)

    async def _acancel(self, task_id: str) -> bool:
        self._ensure_initialized()
        task = await self._store.get_task(task_id)
        if task is None:
            return False
        if task.get("status") not in ("pending", "paused"):
            return False
        return await self._store.cancel_task(task_id)

    async def _apause(self, task_id: str) -> bool:
        self._ensure_initialized()
        task = await self._store.get_task(task_id)
        if task is None:
            return False
        if task.get("status") != "pending":
            return False
        return await self._store.pause_task(task_id)

    async def _aresume(self, task_id: str, *, reschedule: bool = False) -> bool:
        self._ensure_initialized()
        task = await self._store.get_task(task_id)
        if task is None:
            return False
        if task.get("status") != "paused":
            return False

        if reschedule:
            now = time.time()
            next_run = self._scheduler._calc_next_run(task, now)
            if next_run is None:
                next_run = now
        else:
            next_run = task.get("next_run", time.time())

        return await self._store.resume_task(task_id, next_run)

    async def _aget_task(self, task_id: str) -> Optional[dict]:
        self._ensure_initialized()
        return await self._store.get_task(task_id)

    async def _alist_tasks(self,
                         source: Optional[str] = None,
                         status: Optional[str] = None,
                         task_type: Optional[str] = None) -> List[dict]:
        self._ensure_initialized()
        return await self._store.list_tasks(source=source, status=status, task_type=task_type)

    async def _atrigger_now(self, task_id: str) -> Optional[dict]:
        self._ensure_initialized()
        return await self._scheduler.trigger_task_now(task_id)

    async def _adelete_task(self, task_id: str) -> bool:
        self._ensure_initialized()
        return await self._store.delete_task(task_id)

    async def _acleanup(self, max_age_seconds: float = 86400 * 7) -> int:
        self._ensure_initialized()
        return await self._store.cleanup_completed(max_age_seconds)

    # ==================== Built-in Actions ====================

    def _register_builtin_actions(self):
        async def _builtin_handler(trigger_info: dict):
            cb = trigger_info.get("callback_data")
            if not isinstance(cb, dict):
                return
            action = cb.get("__cron_action")
            if not action:
                return

            task_id = trigger_info.get("task_id", "?")
            results = trigger_info.setdefault("results", [])

            def report(status: str, error=None, output=None):
                item = {"handler": "builtin:" + str(action), "status": status}
                if error:
                    item["error"] = str(error)[:500]
                if output:
                    item["output"] = str(output)[:500]
                results.append(item)

            try:
                if action == "shell":
                    await self._action_shell(cb, task_id, report)
                elif action == "python":
                    await self._action_python(cb, task_id, report)
                elif action == "http":
                    await self._action_http(cb, task_id, report)
                elif action == "message":
                    await self._action_message(cb, task_id, report)
                else:
                    self.logger.warning(f"Unknown builtin action '{action}' for task {task_id}")
                    report("failed", f"unknown action: {action}")
            except Exception as e:
                self.logger.error(f"Builtin action '{action}' failed for task {task_id}: {e}")
                report("failed", e)

        self._builtin_handler = _builtin_handler
        self.on_trigger(_builtin_handler)

    async def _action_shell(self, data: dict, task_id: str, report=None):
        command = data.get("command", "")
        if not command:
            if report: report("failed", "command is empty")
            return
        proc = None
        try:
            proc = await asyncio.create_subprocess_shell(
                command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=300)
            out = stdout[:200].decode(errors="replace")
            self.logger.info(f"[shell] task={task_id[:8]} exit={proc.returncode} stdout={out}")
            if proc.returncode != 0:
                err = stderr[:200].decode(errors="replace")
                self.logger.warning(f"[shell] task={task_id[:8]} stderr={err}")
                if report: report("failed", f"exit code {proc.returncode}", err or out)
            elif report:
                report("success", None, out)
        except asyncio.TimeoutError:
            self.logger.error(f"[shell] task={task_id[:8]} timed out (300s)")
            if proc and proc.returncode is None:
                try:
                    proc.kill()
                except Exception:
                    pass
            if report: report("failed", "timed out (300s)")
        except Exception as e:
            self.logger.error(f"[shell] task={task_id[:8]} error: {e}")
            if report: report("failed", e)

    async def _action_python(self, data: dict, task_id: str, report=None):
        code = data.get("code", "")
        if not code:
            if report: report("failed", "code is empty")
            return
        stdout_buf = io.StringIO()
        stderr_buf = io.StringIO()
        sandbox = {
            "__builtins__": __builtins__,
            "sdk": self.sdk,
            "asyncio": asyncio,
            "json": json,
            "os": os,
            "time": time,
        }
        try:
            with redirect_stdout(stdout_buf), redirect_stderr(stderr_buf):
                exec(code, sandbox)
            out = stdout_buf.getvalue()
            if out:
                self.logger.info(f"[python] task={task_id[:8]} output: {out[:300]}")
            if report: report("success", None, out[:300])
        except Exception as e:
            err = stderr_buf.getvalue()
            self.logger.error(f"[python] task={task_id[:8]} error: {e} {err[:200]}")
            if report: report("failed", e, err[:200])

    async def _action_http(self, data: dict, task_id: str, report=None):
        url = data.get("url", "")
        method = data.get("method", "GET").upper()
        headers = data.get("headers", {})
        body = data.get("body")

        if not url:
            if report: report("failed", "url is empty")
            return

        try:
            body_bytes = None
            if body is not None:
                body_bytes = json.dumps(body).encode() if not isinstance(body, (bytes, str)) else (
                    body.encode() if isinstance(body, str) else body
                )

            req = UrlRequest(url, data=body_bytes, method=method)
            for k, v in headers.items():
                req.add_header(k, v)
            if body is not None and "Content-Type" not in headers:
                req.add_header("Content-Type", "application/json")

            loop = asyncio.get_event_loop()
            resp = await loop.run_in_executor(None, lambda: urlopen(req, timeout=30))
            status = resp.getcode()
            resp_data = resp.read(1024)
            self.logger.info(f"[http] task={task_id[:8]} {method} {url} -> {status}")
            if report: report("success", None, f"HTTP {status} " + resp_data[:200].decode(errors="replace"))
        except Exception as e:
            self.logger.error(f"[http] task={task_id[:8]} {method} {url} error: {e}")
            if report: report("failed", e)

    async def _action_message(self, data: dict, task_id: str, report=None):
        platform = data.get("platform", "")
        session_type = data.get("session_type", "user")
        target_id = data.get("target_id", "")
        message = data.get("message", "")

        if not platform or not target_id or not message:
            if report: report("failed", "platform / target_id / message is incomplete")
            return

        try:
            adapter = self.sdk.adapter.get(platform)
            if adapter is None:
                self.logger.error(f"[message] task={task_id[:8]} adapter '{platform}' not found")
                if report: report("failed", f"adapter '{platform}' not found")
                return
            await adapter.Send.To(session_type, str(target_id)).Text(str(message))
            self.logger.info(
                f"[message] task={task_id[:8]} sent to {platform}/{session_type}/{target_id}"
            )
            if report: report("success")
        except Exception as e:
            self.logger.error(f"[message] task={task_id[:8]} error: {e}")
            if report: report("failed", e)
