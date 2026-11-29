"""Shared ``ReaderService`` instance plus the engine-error → HTTP mapping."""

from __future__ import annotations

import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Dict, Iterator, Optional

from fastapi import HTTPException, status

from funread.base import config
from funread.legado.engine import (
    JsNotSupportedError,
    UnsupportedFeatureError,
    WebViewNotSupportedError,
)
from funread.legado.reader import ReaderService, RssService

_lock = threading.Lock()
#: ``(建这个实例时的 config revision, 实例)``。只留一个 —— revision 一变旧实例就
#: 永远取不到了，留着只会把它那条数据库连接池按在内存里直到进程结束。
_reader_slot: Optional[tuple[int, ReaderService]] = None
_rss_slot: Optional[tuple[int, RssService]] = None


def get_reader_service() -> ReaderService:
    """Process-wide service, rebuilt when :func:`config.config_revision` moves.

    Not a plain singleton because the tests override the database URL and cache
    root per test, and a bare singleton would leak the first test's tmp_path
    into every later one. In production the configuration is registered once at
    startup and never moves, so this is one instance.

    用 revision 判断而不是"解析出来的值"：后者每个请求都要打一次 funsecret。
    revision 只在 override / 注册配置文件时才动，正好是配置可能变的那一刻。

    Sharing matters: ``SourceRegistry`` memoises parsed ``SourceSpec``s, and an
    aggregated search touches a dozen of them per request.
    """
    global _reader_slot
    revision = config.config_revision()
    with _lock:
        if _reader_slot is None or _reader_slot[0] != revision:
            #  不传 cache_root/database_url，让 funread 自己走那条四层链。
            _reader_slot = (revision, ReaderService())
        return _reader_slot[1]


def get_rss_service() -> RssService:
    """Process-wide subscription service, keyed the same way as the reader one.

    A separate instance rather than a field on ``ReaderService``: it owns an
    RSS-typed ``SourceRegistry`` (different archive subdirectory, different
    ``reader_source_prefs`` partition), and sharing one registry between book
    and rss would hand book specs to the RSS engine.
    """
    global _rss_slot
    revision = config.config_revision()
    with _lock:
        if _rss_slot is None or _rss_slot[0] != revision:
            _rss_slot = (revision, RssService())
        return _rss_slot[1]


def reset_reader_services() -> None:
    """Drop the cached services. Only for tests and hot config reloads."""
    global _reader_slot, _rss_slot
    with _lock:
        _reader_slot = None
        _rss_slot = None


@dataclass
class BackgroundTask:
    """One in-flight background job (a batch download, an update check, ...)."""

    task_id: str
    #: What the job is *about*, so ``active_for`` can refuse a duplicate. A book
    #: key for a download; ``""`` for jobs that are per-user rather than per-book
    #: (checking the whole shelf for updates), which makes "one at a time per
    #: user" fall out of the same check.
    scope: str
    user_id: int
    total: int
    done: int = 0
    failed: int = 0
    #: ``running`` | ``done`` | ``error``
    state: str = "running"
    detail: str = ""
    started_at: float = field(default_factory=time.time)
    finished_at: float | None = None


class TaskTracker:
    """Which background jobs are running right now.

    In-process and deliberately so: it answers "is something fetching this
    at the moment", which is a property of *this* process. The authoritative
    answer to "which chapters do we have" is ``reader_chapter_cache`` in the
    database (and for update checks, ``reader_shelf.last_checked_at``), and the
    UI reads those separately -- so losing this registry on restart costs a
    spinner, not data.

    Consequence worth knowing: with more than one uvicorn worker a download
    started in worker A is invisible to worker B. The service runs
    single-process, and the DB-backed state still converges either way.

    One instance per kind of job rather than one shared one: ``active_for``
    would otherwise see a download when asked about an update check, and the
    retention cap would let a busy download queue evict check entries.
    """

    #: Finished entries are kept this long so a client that polls after the
    #: download ends still sees how it went instead of a bare 404.
    RETENTION_SECONDS = 600
    #: Cap on remembered entries, so a long-lived process cannot grow forever.
    MAX_ENTRIES = 256

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._tasks: Dict[str, BackgroundTask] = {}

    def _evict(self) -> None:
        cutoff = time.time() - self.RETENTION_SECONDS
        stale = [
            key
            for key, task in self._tasks.items()
            if task.finished_at is not None and task.finished_at < cutoff
        ]
        for key in stale:
            del self._tasks[key]
        if len(self._tasks) > self.MAX_ENTRIES:
            finished = sorted(
                (task for task in self._tasks.values() if task.finished_at is not None),
                key=lambda task: task.finished_at or 0.0,
            )
            for task in finished[: len(self._tasks) - self.MAX_ENTRIES]:
                self._tasks.pop(task.task_id, None)

    def start(self, scope: str, user_id: int, total: int) -> BackgroundTask:
        task = BackgroundTask(task_id=uuid.uuid4().hex, scope=scope, user_id=user_id, total=total)
        with self._lock:
            self._evict()
            self._tasks[task.task_id] = task
        return task

    def progress(
        self,
        task_id: str,
        *,
        done: int,
        failed: int,
        detail: str | None = None,
        total: int | None = None,
    ) -> None:
        """Mid-flight update. The job stays ``running``."""
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task.state != "running":
                return
            if total is not None and total > 0:
                task.total = total
            task.done = done
            task.failed = failed
            if detail is not None:
                task.detail = detail[:500]

    def finish(self, task_id: str, *, done: int, failed: int, detail: str | None = None) -> None:
        """Counts come in already mapped -- each job's stats dict has its own keys."""
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task.state != "running":
                return
            task.done = done
            task.failed = failed
            if detail is not None:
                task.detail = detail[:500]
            task.state = "done"
            task.finished_at = time.time()

    def fail(self, task_id: str, detail: str) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if task is None or task.state != "running":
                return
            task.state = "error"
            task.detail = detail[:500]
            task.finished_at = time.time()

    def cancel(self, task_id: str) -> None:
        with self._lock:
            task = self._tasks.get(task_id)
            if task is not None and task.state == "running":
                task.state = "cancelled"
                task.finished_at = time.time()

    def get(self, task_id: str) -> Optional[BackgroundTask]:
        with self._lock:
            return self._tasks.get(task_id)

    def active_for(self, scope: str, user_id: int) -> Optional[BackgroundTask]:
        """The running task for this user and scope, if any."""
        with self._lock:
            for task in self._tasks.values():
                if task.scope == scope and task.user_id == user_id and task.state == "running":
                    return task
        return None

    def clear(self) -> None:
        """Only for tests."""
        with self._lock:
            self._tasks.clear()


_download_tracker = TaskTracker()
_update_check_tracker = TaskTracker()
#  批量测试是**管理端**动作，按 scope 和发起人分开跟踪，不和读者的下载挤同一个池子
_source_test_tracker = TaskTracker()
_source_collect_tracker = TaskTracker()
_merge_task_tracker = TaskTracker()
_publish_task_tracker = TaskTracker()


def get_download_tracker() -> TaskTracker:
    return _download_tracker


def get_update_check_tracker() -> TaskTracker:
    return _update_check_tracker


def get_source_test_tracker() -> TaskTracker:
    return _source_test_tracker


def get_source_collect_tracker() -> TaskTracker:
    return _source_collect_tracker


def get_merge_task_tracker() -> TaskTracker:
    return _merge_task_tracker


def get_publish_task_tracker() -> TaskTracker:
    return _publish_task_tracker


@contextmanager
def engine_errors() -> Iterator[None]:
    """Turn engine exceptions into HTTP responses.

    The distinction that matters to the UI: 422 means *this source will never
    work* (phase 1 can't run its JS / webView rules, so offer 换源), while 502
    means *the site misbehaved this time* (so offer retry).
    """
    try:
        yield
    except HTTPException:
        raise
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except (JsNotSupportedError, UnsupportedFeatureError, WebViewNotSupportedError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=f"此源暂不支持：{exc}",
        ) from exc
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"源站抓取失败：{exc}",
        ) from exc


__all__ = [
    "BackgroundTask",
    "TaskTracker",
    "engine_errors",
    "get_download_tracker",
    "get_merge_task_tracker",
    "get_publish_task_tracker",
    "get_reader_service",
    "get_rss_service",
    "get_source_collect_tracker",
    "get_source_test_tracker",
    "get_update_check_tracker",
    "reset_reader_services",
]
