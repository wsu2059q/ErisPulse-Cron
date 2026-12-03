"""Cron 执行记录测试夹具。

每个测试使用独立的临时 SQLite 文件：SQLiteStorage 是进程级单例，
正常赋值会被存储的 KV 语义接管（存成配置项），因此用 object.__setattr__
直接改实例路径；每个测试各自 asyncio.run 新事件循环，连接池按循环隔离，
不会读到其它测试的数据。
"""

import asyncio

import pytest


class CronEnv:
    def __init__(self, store, scheduler, db_path):
        self.store = store
        self.scheduler = scheduler
        self.db_path = db_path


@pytest.fixture()
def env(tmp_path, monkeypatch):
    from ErisPulse import sdk
    from ErisPulse.Core.storage.sqlite import SQLiteStorage

    storage = SQLiteStorage()
    db_path = str(tmp_path / "cron.db")
    object.__setattr__(storage, "db_path", db_path)
    monkeypatch.setattr(sdk, "storage", storage)

    from Cron.scheduler import Scheduler
    from Cron.store import Store

    store = Store()
    return CronEnv(store, Scheduler(store), db_path)


def run(coro):
    return asyncio.run(coro)
