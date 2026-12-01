"""B 端静态订阅源发布中心接口（纯 GitHub 增量分片发布 + 预览 + 后台任务进度）。"""

from __future__ import annotations

import logging
import threading

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field

from funread.legado.manage.publish import (
    GitHubPublisher,
    build_publish_snapshot,
    is_github_publish_configured,
    preview_publish_snapshot,
)
from funread_api.security import CurrentUser, require_reader_admin

from .deps import get_publish_task_tracker, get_reader_service

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/publish", tags=["publish"])


class PublishBucketOut(BaseModel):
    key: str
    source_type: str
    subpath: str
    title: str
    description: str
    source_count: int
    part_count: int
    total_bytes: int


class PublishPreviewOut(BaseModel):
    repo: str
    branch: str
    dist_dir: str
    entry_url: str
    portal_url: str
    mirrors: dict[str, str]
    github_configured: bool
    total_book_sources: int
    total_rss_sources: int
    buckets: list[PublishBucketOut]


class PublishSnapshotIn(BaseModel):
    force: bool = False
    cleanup_legacy: bool = False
    max_items_per_part: int = Field(default=1000, ge=20, le=2000)
    exclude_failed: bool = True


class PublishTaskAccepted(BaseModel):
    task_id: str
    state: str = "running"


class PublishTaskProgress(BaseModel):
    task_id: str
    state: str
    total: int
    done: int
    failed: int
    detail: str = ""


@router.get("/preview", response_model=PublishPreviewOut)
def get_publish_preview(
    max_items_per_part: int = Query(default=1000, ge=20, le=2000),
    exclude_failed: bool = Query(default=True),
) -> PublishPreviewOut:
    """预览当前 B 端源池待发布分桶数量、分片数与永久订阅源入口地址。"""
    db_url = get_reader_service().database_url
    preview = preview_publish_snapshot(
        database_url=db_url,
        max_items_per_part=max_items_per_part,
        exclude_failed=exclude_failed,
    )
    return PublishPreviewOut(
        repo=preview.repo,
        branch=preview.branch,
        dist_dir=preview.dist_dir,
        entry_url=preview.entry_url,
        portal_url=preview.portal_url,
        mirrors=preview.mirrors,
        github_configured=preview.github_configured,
        total_book_sources=preview.total_book_sources,
        total_rss_sources=preview.total_rss_sources,
        buckets=[
            PublishBucketOut(
                key=b.key,
                source_type=b.source_type,
                subpath=b.subpath,
                title=b.title,
                description=b.description,
                source_count=b.source_count,
                part_count=b.part_count,
                total_bytes=b.total_bytes,
            )
            for b in preview.buckets
        ],
    )


def _run_publish_snapshot(
    task_id: str,
    database_url: str | None,
    force: bool,
    cleanup_legacy: bool,
    max_items_per_part: int,
    exclude_failed: bool = True,
) -> None:
    tracker = get_publish_task_tracker()
    try:
        tracker.progress(task_id, done=0, failed=0, detail="正在从源池构建分桶快照与静态页…")
        bundle = build_publish_snapshot(
            database_url=database_url,
            max_items_per_part=max_items_per_part,
            exclude_failed=exclude_failed,
        )
        publisher = GitHubPublisher()

        def _on_progress(done: int, total: int, detail: str) -> None:
            task = tracker.get(task_id)
            if task is not None:
                task.total = max(total, 1)
            tracker.progress(task_id, done=done, failed=0, detail=detail)

        report = publisher.publish(
            bundle,
            force=force,
            cleanup_legacy=cleanup_legacy,
            on_progress=_on_progress,
        )
        summary = (
            f"版本 {report.release_id} · 上传 {report.uploaded} · 跳过 {report.skipped} · "
            f"清理过期 {report.deleted}"
        )
        if report.legacy_deleted:
            summary += f" · 清理旧目录 {report.legacy_deleted}"
        task = tracker.get(task_id)
        final_total = task.total if task is not None else max(report.uploaded + report.deleted, 1)
        tracker.finish(task_id, done=final_total, failed=0, detail=summary)
    except Exception as exc:  # noqa: BLE001 — 后台任务异常必须回写 tracker
        logger.exception("静态订阅快照发布失败")
        tracker.fail(task_id, f"{type(exc).__name__}: {exc}")


@router.post("/snapshot", response_model=PublishTaskAccepted, status_code=status.HTTP_202_ACCEPTED)
def start_publish_snapshot(
    payload: PublishSnapshotIn,
    actor: CurrentUser = Depends(require_reader_admin),
) -> PublishTaskAccepted:
    """后台构建并增量推送静态订阅源快照到 GitHub。"""
    if not is_github_publish_configured():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                "尚未检测到 GitHub 发布凭证（需安装 funread[publish]；"
                "自动复用 funsecret 中的 fundrive/github/access_token，也可在 config.toml [publish] 配置 github_token）"
            ),
        )

    tracker = get_publish_task_tracker()
    scope = "publish-snapshot"
    active = tracker.active_for(scope, actor.user_id)
    if active is not None:
        return PublishTaskAccepted(task_id=active.task_id, state=active.state)

    db_url = get_reader_service().database_url
    task = tracker.start(scope, actor.user_id, total=1)
    worker = threading.Thread(
        target=_run_publish_snapshot,
        args=(
            task.task_id,
            db_url,
            payload.force,
            payload.cleanup_legacy,
            payload.max_items_per_part,
            payload.exclude_failed,
        ),
        name=f"publish-snapshot-{task.task_id[:8]}",
        daemon=True,
    )
    worker.start()
    return PublishTaskAccepted(task_id=task.task_id, state="running")


@router.get("/tasks/{task_id}", response_model=PublishTaskProgress)
def get_publish_task_progress(
    task_id: str,
    actor: CurrentUser = Depends(require_reader_admin),
) -> PublishTaskProgress:
    """查询后台发布任务的实时进度。"""
    task = get_publish_task_tracker().get(task_id)
    if task is None or task.user_id != actor.user_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="没有这个发布任务")
    return PublishTaskProgress(
        task_id=task.task_id,
        state=task.state,
        total=task.total,
        done=task.done,
        failed=task.failed,
        detail=task.detail or "",
    )


__all__ = ["router"]
