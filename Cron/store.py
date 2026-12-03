import json
import time
import uuid
from typing import Any, Dict, List, Optional

from ErisPulse import sdk

TABLE_NAME = "cron_tasks"

COLUMNS = {
    "id": "TEXT PRIMARY KEY",
    "type": "TEXT NOT NULL",
    "status": "TEXT NOT NULL DEFAULT 'pending'",
    "trigger_at": "REAL",
    "interval_seconds": "REAL",
    "cron_expr": "TEXT",
    "cron_timezone": "TEXT DEFAULT 'Asia/Shanghai'",
    "callback_data": "TEXT",
    "label": "TEXT",
    "source": "TEXT",
    "created_at": "REAL NOT NULL",
    "last_run": "REAL",
    "next_run": "REAL NOT NULL",
    "run_count": "INTEGER DEFAULT 0",
    "max_runs": "INTEGER DEFAULT 0",
    "missed_policy": "TEXT DEFAULT 'fire_immediately'",
}

COLUMN_NAMES = list(COLUMNS.keys())

RUNS_TABLE_NAME = "cron_runs"

RUNS_COLUMNS = {
    "id": "TEXT PRIMARY KEY",
    "task_id": "TEXT NOT NULL",
    "label": "TEXT",
    "source": "TEXT",
    "trigger": "TEXT NOT NULL DEFAULT 'scheduled'",
    "started_at": "REAL NOT NULL",
    "finished_at": "REAL",
    "duration_ms": "INTEGER",
    "status": "TEXT NOT NULL DEFAULT 'running'",
    "detail": "TEXT",
}

RUN_COLUMN_NAMES = list(RUNS_COLUMNS.keys())

RUNS_RETENTION_SECONDS = 86400 * 30

VALID_TYPES = {"once", "interval", "cron"}
VALID_STATUSES = {"pending", "paused", "completed", "cancelled"}
VALID_MISSED_POLICIES = {"fire_immediately", "skip", "reschedule"}


class Store:
    async def initialize(self):
        await sdk.storage.aCreateTable(TABLE_NAME, COLUMNS)
        await sdk.storage.aCreateTable(RUNS_TABLE_NAME, RUNS_COLUMNS)

    @staticmethod
    def _row_to_dict(row) -> Optional[dict]:
        if row is None:
            return None
        if isinstance(row, dict):
            result = dict(row)
        elif isinstance(row, (tuple, list)):
            result = dict(zip(COLUMN_NAMES, row))
        else:
            return None
        if "callback_data" in result and isinstance(result["callback_data"], str):
            try:
                result["callback_data"] = json.loads(result["callback_data"])
            except (json.JSONDecodeError, TypeError):
                pass
        return result

    @staticmethod
    def _rows_to_dicts(rows) -> List[dict]:
        return [Store._row_to_dict(r) for r in rows]

    @staticmethod
    def _rows_to_single(rows, col_index: int = 0) -> list:
        results = []
        for row in rows:
            if isinstance(row, (tuple, list)):
                results.append(row[col_index])
            elif isinstance(row, dict):
                results.append(list(row.values())[col_index])
        return results

    async def create_task(self, *, task_type: str, trigger_at: Optional[float] = None,
                          interval_seconds: Optional[float] = None,
                          cron_expr: Optional[str] = None,
                          cron_timezone: str = "Asia/Shanghai",
                          callback_data: Any = None,
                          label: Optional[str] = None,
                          source: Optional[str] = None,
                          next_run: float,
                          max_runs: int = 0,
                          missed_policy: str = "fire_immediately",
                          task_id: Optional[str] = None) -> str:
        task_id = str(task_id) if task_id else uuid.uuid4().hex
        now = time.time()

        if task_type not in VALID_TYPES:
            raise ValueError(f"Invalid task type: {task_type}, must be one of {VALID_TYPES}")
        if missed_policy not in VALID_MISSED_POLICIES:
            raise ValueError(f"Invalid missed_policy: {missed_policy}, must be one of {VALID_MISSED_POLICIES}")

        row = {
            "id": task_id,
            "type": task_type,
            "status": "pending",
            "trigger_at": trigger_at,
            "interval_seconds": interval_seconds,
            "cron_expr": cron_expr,
            "cron_timezone": cron_timezone,
            "callback_data": json.dumps(callback_data, ensure_ascii=False) if callback_data is not None else "null",
            "label": label,
            "source": source,
            "created_at": now,
            "last_run": None,
            "next_run": next_run,
            "run_count": 0,
            "max_runs": max_runs,
            "missed_policy": missed_policy,
        }

        await sdk.storage.Table(TABLE_NAME).Insert(row).aExecute()
        return task_id

    async def get_task(self, task_id: str) -> Optional[dict]:
        row = await sdk.storage.Table(TABLE_NAME).Select("*").Where("id = ?", task_id).aExecuteOne()
        return self._row_to_dict(row)

    async def list_tasks(self, source: Optional[str] = None,
                         status: Optional[str] = None,
                         task_type: Optional[str] = None) -> List[dict]:
        query = sdk.storage.Table(TABLE_NAME).Select("*")
        conditions = []
        params = []

        if source is not None:
            conditions.append("source = ?")
            params.append(source)
        if status is not None:
            conditions.append("status = ?")
            params.append(status)
        if task_type is not None:
            conditions.append("type = ?")
            params.append(task_type)

        if conditions:
            where_clause = " AND ".join(conditions)
            query = query.Where(where_clause, *params)

        rows = await query.OrderBy("next_run").aExecute()
        return self._rows_to_dicts(rows)

    async def get_pending_tasks(self) -> List[dict]:
        now = time.time()
        rows = (await sdk.storage.Table(TABLE_NAME)
                .Select("*")
                .Where("status = ? AND next_run <= ?", "pending", now)
                .OrderBy("next_run")
                .aExecute())
        return self._rows_to_dicts(rows)

    async def get_all_active_tasks(self) -> List[dict]:
        rows = (await sdk.storage.Table(TABLE_NAME)
                .Select("*")
                .Where("status = ?", "pending")
                .OrderBy("next_run")
                .aExecute())
        return self._rows_to_dicts(rows)

    async def update_task(self, task_id: str, **fields) -> bool:
        if not fields:
            return False
        allowed = {"status", "next_run", "last_run", "run_count", "trigger_at",
                   "interval_seconds", "cron_expr", "cron_timezone", "label",
                   "callback_data", "max_runs", "missed_policy", "source"}
        updates = {}
        for k, v in fields.items():
            if k in allowed:
                if k == "callback_data" and v is not None:
                    v = json.dumps(v, ensure_ascii=False)
                updates[k] = v

        if not updates:
            return False

        await sdk.storage.Table(TABLE_NAME).Update(updates).Where("id = ?", task_id).aExecute()
        return True

    async def mark_completed(self, task_id: str):
        now = time.time()
        await self.update_task(task_id, status="completed", last_run=now)

    async def increment_run(self, task_id: str, next_run: Optional[float] = None):
        task = await self.get_task(task_id)
        if task is None:
            return
        now = time.time()
        new_count = task.get("run_count", 0) + 1
        updates = {
            "run_count": new_count,
            "last_run": now,
        }
        if next_run is not None:
            updates["next_run"] = next_run

        max_runs = task.get("max_runs", 0)
        if max_runs > 0 and new_count >= max_runs:
            updates["status"] = "completed"

        await self.update_task(task_id, **updates)

    async def delete_task(self, task_id: str) -> bool:
        await sdk.storage.Table(TABLE_NAME).Delete().Where("id = ?", task_id).aExecute()
        return True

    # ─── 执行记录 ───

    async def start_run(self, task: dict, trigger: str) -> str:
        """登记一次执行的开始；记录写失败不影响任务本身"""
        run_id = uuid.uuid4().hex
        row = {
            "id": run_id,
            "task_id": task.get("id", ""),
            "label": task.get("label"),
            "source": task.get("source"),
            "trigger": trigger,
            "started_at": time.time(),
            "finished_at": None,
            "duration_ms": None,
            "status": "running",
            "detail": None,
        }
        try:
            await sdk.storage.Table(RUNS_TABLE_NAME).Insert(row).aExecute()
        except Exception:
            pass
        return run_id

    async def finish_run(self, run_id: str, status: str, detail: Any = None) -> Optional[dict]:
        row = await sdk.storage.Table(RUNS_TABLE_NAME).Select("*").Where("id = ?", run_id).aExecuteOne()
        run = self._run_row_to_dict(row)
        finished = time.time()
        duration_ms = int((finished - (run.get("started_at") or finished)) * 1000) if run else 0
        detail_json = json.dumps(detail, ensure_ascii=False, default=str) if detail else None
        await sdk.storage.Table(RUNS_TABLE_NAME).Update({
            "finished_at": finished,
            "duration_ms": duration_ms,
            "status": status,
            "detail": detail_json,
        }).Where("id = ?", run_id).aExecute()
        if run:
            run.update({"finished_at": finished, "duration_ms": duration_ms,
                        "status": status, "detail": detail})
        return run

    async def list_runs(self, task_id: Optional[str] = None, limit: int = 100) -> List[dict]:
        query = sdk.storage.Table(RUNS_TABLE_NAME).Select("*")
        if task_id:
            query = query.Where("task_id = ?", task_id)
        rows = await query.OrderBy("started_at", desc=True).Limit(limit).aExecute()
        return [r for r in (self._run_row_to_dict(x) for x in rows) if r is not None]

    async def last_run_map(self, limit: int = 300) -> Dict[str, dict]:
        """每个任务最近一次已结束的执行：{task_id: run}"""
        result: Dict[str, dict] = {}
        for run in await self.list_runs(limit=limit):
            if run.get("status") == "running":
                continue
            result.setdefault(run.get("task_id", ""), run)
        return result

    async def clear_runs(self, task_id: Optional[str] = None) -> int:
        query = sdk.storage.Table(RUNS_TABLE_NAME).Delete()
        if task_id:
            query = query.Where("task_id = ?", task_id)
        await query.aExecute()
        return True

    async def prune_runs(self, max_age_seconds: float = RUNS_RETENTION_SECONDS) -> None:
        cutoff = time.time() - max_age_seconds
        await sdk.storage.Table(RUNS_TABLE_NAME).Delete().Where("started_at < ?", cutoff).aExecute()

    async def mark_interrupted_runs(self) -> None:
        """启动时把上次进程留下的 running 记录标记为失败"""
        now = time.time()
        detail = json.dumps([{"handler": "scheduler", "status": "failed",
                              "error": "interrupted by restart"}], ensure_ascii=False)
        await sdk.storage.Table(RUNS_TABLE_NAME).Update({
            "status": "failed",
            "finished_at": now,
            "detail": detail,
        }).Where("status = ?", "running").aExecute()

    @staticmethod
    def _run_row_to_dict(row) -> Optional[dict]:
        if row is None:
            return None
        if isinstance(row, dict):
            result = dict(row)
        elif isinstance(row, (tuple, list)):
            result = dict(zip(RUN_COLUMN_NAMES, row))
        else:
            return None
        if isinstance(result.get("detail"), str):
            try:
                result["detail"] = json.loads(result["detail"])
            except (json.JSONDecodeError, TypeError):
                pass
        return result

    async def cancel_task(self, task_id: str) -> bool:
        return await self.update_task(task_id, status="cancelled")

    async def pause_task(self, task_id: str) -> bool:
        return await self.update_task(task_id, status="paused")

    async def resume_task(self, task_id: str, next_run: float) -> bool:
        return await self.update_task(task_id, status="pending", next_run=next_run)

    async def cleanup_completed(self, max_age_seconds: float = 86400 * 7) -> int:
        cutoff = time.time() - max_age_seconds
        rows = (await sdk.storage.Table(TABLE_NAME)
                .Select("id")
                .Where("status IN (?, ?) AND created_at < ?", "completed", "cancelled", cutoff)
                .aExecute())
        ids = self._rows_to_single(rows, 0)
        count = 0
        for task_id in ids:
            await self.delete_task(task_id)
            count += 1
        return count
