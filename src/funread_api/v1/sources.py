"""Source-list registration, management, and manual/async two-phase collection."""

from __future__ import annotations

import logging
import threading
from datetime import datetime
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, status
from pydantic import AnyHttpUrl, BaseModel, Field, TypeAdapter, ValidationError
from sqlalchemy import case, func, select
from sqlalchemy.orm import Session

from funread.legado.manage.source.storage import (
    IncrementalCollectMode,
    SourceListRecord,
    collect_incremental_source_list,
    count_source_items,
    count_source_payloads,
    fetch_source_list_data,
    get_session_factory,
    is_incremental_source,
    utcnow,
)
from funread.legado.net.ssrf import validate_public_url
from funread.legado.reader import SourceRegistry

from .deps import get_reader_service, get_rss_service, get_source_collect_tracker

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/sources", tags=["sources"])
SourceType = Literal["book", "rss"]

_HTTP_URL_ADAPTER = TypeAdapter(AnyHttpUrl)


class SourceCreate(BaseModel):
    url: str = Field(min_length=1, max_length=1024)
    source_type: SourceType | None = None
    increment_start: int | None = Field(default=None, ge=0)
    increment_stop: int | None = Field(default=None, ge=1)


class SourceUpdate(BaseModel):
    enabled: bool | None = None
    increment_start: int | None = Field(default=None, ge=0)
    increment_stop: int | None = Field(default=None, ge=1)
    reset_increment_cursor: bool = False


class SourceListRecordOut(BaseModel):
    id: int
    url: str
    source_type: SourceType
    source_count: int
    enabled: bool
    consecutive_failures: int
    last_error: str | None
    last_success_at: datetime | None
    increment_start: int | None
    increment_stop: int | None
    increment_cursor: int | None = None
    last_queried_at: datetime
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class SourceListPage(BaseModel):
    items: list[SourceListRecordOut]
    total: int
    limit: int
    offset: int
    summary: dict[str, int] = Field(default_factory=dict)


class CollectReport(BaseModel):
    source_id: int
    ok: bool
    source_count: int
    error: str | None = None


class SourceCollectAsyncIn(BaseModel):
    mode: IncrementalCollectMode = "incremental_and_history"
    history_limit: int = Field(default=200, ge=0, le=50000)
    max_new_ids: int = Field(default=500, ge=0, le=5000)
    max_consecutive_misses: int = Field(default=30, ge=1, le=500)


class SourceCollectTaskAccepted(BaseModel):
    task_id: str
    source_id: int
    state: str = "running"


class SourceCollectTaskProgress(BaseModel):
    task_id: str
    state: str
    total: int
    done: int
    failed: int
    detail: str = ""


def _get_or_404(session: Session, source_id: int) -> SourceListRecord:
    record = session.get(SourceListRecord, source_id)
    if record is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="采集源不存在")
    return record


def _download(url: str) -> object:
    return fetch_source_list_data(SourceListRecord(url=url, source_type="book"))[0]


def _detect_source_type(payload: object) -> SourceType | None:
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        items = next(
            (payload[key] for key in ("list", "data") if isinstance(payload.get(key), list)),
            [payload],
        )
    else:
        return None

    for item in items:
        if not isinstance(item, dict):
            continue
        if "bookSourceUrl" in item or "bookSourceName" in item:
            return "book"
        if "sourceUrl" in item or "sourceName" in item:
            return "rss"
    return None


def _invalidate_registry(source_type: str) -> None:
    (get_rss_service() if source_type == "rss" else get_reader_service()).registry.invalidate()


def _validate_http_url(raw_url: str) -> str:
    try:
        return str(_HTTP_URL_ADAPTER.validate_python(raw_url))
    except ValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="采集源地址必须是合法的 http/https URL",
        ) from exc


def _probe_template_sample(
    template_url: str,
    start: int,
    stop: int,
) -> tuple[SourceType | None, object | None]:
    """Probe a handful of IDs near the top and start to auto-detect source type."""
    candidates: list[int] = []
    for sid in (stop - 1, stop - 2, stop - 3, start, start + 1):
        if start <= sid < stop and sid not in candidates:
            candidates.append(sid)
    for sid in candidates:
        sample_url = template_url.replace("{id}", str(sid))
        try:
            payload = _download(sample_url)
        except Exception:
            continue
        detected = _detect_source_type(payload)
        if detected is not None:
            return detected, payload
    return None, None


@router.get("/supported", response_model=list[SourceType])
def list_supported() -> list[SourceType]:
    return ["book", "rss"]


@router.get("/collect-tasks/{task_id}", response_model=SourceCollectTaskProgress)
def get_collect_task_progress(task_id: str) -> SourceCollectTaskProgress:
    """查询后台采集任务进度（两阶段增量+历史回刷或单源异步采集）。"""
    task = get_source_collect_tracker().get(task_id)
    if task is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="未找到该采集任务（可能已过期或服务已重启）",
        )
    return SourceCollectTaskProgress(
        task_id=task.task_id,
        state=task.state,
        total=task.total,
        done=task.done,
        failed=task.failed,
        detail=task.detail,
    )


@router.post("", response_model=SourceListRecordOut, status_code=status.HTTP_201_CREATED)
def create_source(payload: SourceCreate) -> SourceListRecordOut:
    raw_url = payload.url.strip()
    is_template = (
        "{id}" in raw_url
        or payload.increment_start is not None
        or payload.increment_stop is not None
    )

    if is_template:
        if "{id}" not in raw_url:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="自增采集源地址必须包含 {id} 占位符",
            )
        if (
            payload.increment_start is None
            or payload.increment_stop is None
            or payload.increment_start >= payload.increment_stop
        ):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="自增采集源必须提供合法的起始 ID 与结束 ID（起始 < 结束）",
            )
        sample_url = raw_url.replace("{id}", str(payload.increment_start))
        _validate_http_url(sample_url)
        try:
            validate_public_url(sample_url)
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"采集源地址不允许访问：{exc}",
            ) from exc
        url = raw_url
    else:
        url = _validate_http_url(raw_url)

    session_factory = get_session_factory()
    with session_factory() as session:
        existing = session.scalar(select(SourceListRecord).where(SourceListRecord.url == url))
        if existing is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"采集源已存在（id={existing.id}）",
            )

        now = utcnow()
        if is_template:
            source_type = payload.source_type
            sample_payload: object | None = None
            if source_type is None:
                source_type, sample_payload = _probe_template_sample(
                    url,
                    int(payload.increment_start),  # type: ignore[arg-type]
                    int(payload.increment_stop),  # type: ignore[arg-type]
                )
            if source_type is None:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="无法从自增模板样本识别类型，请手动选择书源或 RSS 源",
                )

            initial_count = 0
            if sample_payload is not None:
                SourceRegistry(source_type=source_type).ingest([sample_payload])
                _invalidate_registry(source_type)
                initial_count = max(0, count_source_items(sample_payload))

            record = SourceListRecord(
                url=url,
                source_type=source_type,
                source_count=initial_count,
                increment_start=payload.increment_start,
                increment_stop=payload.increment_stop,
                increment_cursor=None,
                last_queried_at=now,
                last_success_at=now if sample_payload is not None else None,
            )
            session.add(record)
            session.commit()
            session.refresh(record)
            return SourceListRecordOut.model_validate(record)

        try:
            source_data = _download(url)
        except Exception as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"无法读取采集源：{exc}",
            ) from exc

        detected = _detect_source_type(source_data)
        source_type = payload.source_type or detected
        if source_type is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="无法识别采集源类型，请选择书源或 RSS 源",
            )
        if (
            detected is not None
            and payload.source_type is not None
            and detected != payload.source_type
        ):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=f"采集源内容识别为 {detected}，与所选类型 {payload.source_type} 不一致",
            )

        record = SourceListRecord(
            url=url,
            source_type=source_type,
            source_count=count_source_items(source_data),
            last_queried_at=now,
            last_success_at=now,
        )
        SourceRegistry(source_type=source_type).ingest([source_data])
        _invalidate_registry(source_type)
        session.add(record)
        session.commit()
        session.refresh(record)
        return SourceListRecordOut.model_validate(record)


_SOURCE_SORT_COLUMNS = {
    "id": SourceListRecord.id,
    "source_type": SourceListRecord.source_type,
    "url": SourceListRecord.url,
    "source_count": SourceListRecord.source_count,
    "last_queried_at": SourceListRecord.last_queried_at,
    "consecutive_failures": SourceListRecord.consecutive_failures,
    "enabled": SourceListRecord.enabled,
}


@router.get("", response_model=SourceListPage)
def list_sources(
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    source_type: SourceType | None = None,
    enabled: bool | None = None,
    keyword: str | None = Query(default=None, min_length=1, max_length=255),
    sort: str = Query(
        default="id_desc",
        pattern="^(id|source_type|url|source_count|last_queried_at|consecutive_failures|enabled)_(asc|desc)$",
    ),
) -> SourceListPage:
    session_factory = get_session_factory()
    with session_factory() as session:
        agg = session.execute(
            select(
                func.count().label("total"),
                func.sum(case((SourceListRecord.enabled.is_(True), 1), else_=0)).label("enabled"),
                func.sum(case((SourceListRecord.consecutive_failures > 0, 1), else_=0)).label(
                    "failing"
                ),
                func.sum(
                    case(
                        (SourceListRecord.source_count > 0, SourceListRecord.source_count),
                        else_=0,
                    )
                ).label("total_rules"),
            )
        ).one()
        summary = {
            "total": int(agg.total or 0),
            "enabled": int(agg.enabled or 0),
            "failing": int(agg.failing or 0),
            "total_rules": int(agg.total_rules or 0),
        }

        filters = []
        if source_type is not None:
            filters.append(SourceListRecord.source_type == source_type)
        if enabled is not None:
            filters.append(SourceListRecord.enabled.is_(enabled))
        if keyword is not None:
            filters.append(SourceListRecord.url.contains(keyword))
        total = session.execute(
            select(func.count()).select_from(SourceListRecord).where(*filters)
        ).scalar_one()

        sort_field, sort_dir = sort.rsplit("_", 1)
        sort_col = _SOURCE_SORT_COLUMNS[sort_field]
        order_expr = sort_col.desc() if sort_dir == "desc" else sort_col.asc()
        rows = (
            session.execute(
                select(SourceListRecord)
                .where(*filters)
                .order_by(order_expr, SourceListRecord.id.desc())
                .offset(offset)
                .limit(limit)
            )
            .scalars()
            .all()
        )
        items = [SourceListRecordOut.model_validate(row) for row in rows]
    return SourceListPage(items=items, total=total, limit=limit, offset=offset, summary=summary)


@router.patch("/{source_id}", response_model=SourceListRecordOut)
def update_source(source_id: int, payload: SourceUpdate) -> SourceListRecordOut:
    session_factory = get_session_factory()
    with session_factory() as session:
        record = _get_or_404(session, source_id)
        if payload.enabled is not None:
            record.enabled = payload.enabled

        if payload.increment_start is not None or payload.increment_stop is not None:
            if "{id}" not in record.url:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="非自增模板采集源不支持修改 ID 范围",
                )
            new_start = (
                payload.increment_start
                if payload.increment_start is not None
                else record.increment_start
            )
            new_stop = (
                payload.increment_stop
                if payload.increment_stop is not None
                else record.increment_stop
            )
            if new_start is None or new_stop is None or new_start >= new_stop:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="起始 ID 必须小于结束 ID",
                )
            record.increment_start = new_start
            record.increment_stop = new_stop
            if record.increment_cursor is not None and record.increment_cursor > new_stop:
                record.increment_cursor = None

        if payload.reset_increment_cursor:
            record.increment_cursor = None

        session.commit()
        session.refresh(record)
        return SourceListRecordOut.model_validate(record)


@router.delete("/{source_id}", status_code=status.HTTP_204_NO_CONTENT, response_model=None)
def delete_source(source_id: int) -> None:
    session_factory = get_session_factory()
    with session_factory() as session:
        session.delete(_get_or_404(session, source_id))
        session.commit()


@router.post(
    "/{source_id}/reset-cursor",
    status_code=status.HTTP_204_NO_CONTENT,
    response_model=None,
)
def reset_source_cursor(source_id: int) -> None:
    session_factory = get_session_factory()
    with session_factory() as session:
        record = _get_or_404(session, source_id)
        record.last_queried_at = datetime(2000, 1, 1)
        record.consecutive_failures = 0
        record.last_error = None
        record.increment_cursor = None
        session.commit()


@router.post("/{source_id}/collect", response_model=CollectReport)
def collect_source(source_id: int) -> CollectReport:
    session_factory = get_session_factory()
    with session_factory() as session:
        record = _get_or_404(session, source_id)
        record.last_queried_at = utcnow()
        try:
            payloads = fetch_source_list_data(record)
            SourceRegistry(source_type=record.source_type).ingest(
                payloads, origin_label=f"collect:{record.id}"
            )
            _invalidate_registry(record.source_type)
            record.source_count = count_source_payloads(payloads)
            record.last_success_at = record.last_queried_at
            record.consecutive_failures = 0
            record.last_error = None
            report = CollectReport(source_id=record.id, ok=True, source_count=record.source_count)
        except Exception as exc:
            record.consecutive_failures += 1
            record.last_error = str(exc)[:2048]
            report = CollectReport(
                source_id=record.id,
                ok=False,
                source_count=record.source_count,
                error=record.last_error,
            )
        session.commit()
        return report


def _run_collect_source_async(
    task_id: str,
    source_id: int,
    params: SourceCollectAsyncIn,
) -> None:
    tracker = get_source_collect_tracker()
    session_factory = get_session_factory()
    try:
        with session_factory() as session:
            record = session.get(SourceListRecord, source_id)
            if record is None:
                tracker.fail(task_id, "采集源已被删除")
                return
            snapshot = SourceListRecord(
                id=record.id,
                url=record.url,
                source_type=record.source_type,
                source_count=record.source_count,
                increment_start=record.increment_start,
                increment_stop=record.increment_stop,
                increment_cursor=record.increment_cursor,
            )

        if is_incremental_source(snapshot):
            registry = SourceRegistry(source_type=snapshot.source_type)
            origin = f"collect:{source_id}"
            persisted_items = 0
            tracker.progress(task_id, done=0, failed=0, detail="开始两阶段采集：阶段 1 增量追新…")

            def _on_batch(batch: list[object], new_stop: int, new_cursor: int | None) -> None:
                nonlocal persisted_items
                batch_items = count_source_payloads(batch) if batch else 0
                if batch:
                    registry.ingest(batch, origin_label=origin)
                    _invalidate_registry(snapshot.source_type)
                now_batch = utcnow()
                with session_factory() as s:
                    rec = s.get(SourceListRecord, source_id)
                    if rec is not None:
                        rec.increment_stop = new_stop
                        rec.increment_cursor = new_cursor
                        rec.last_queried_at = now_batch
                        if batch_items > 0:
                            rec.source_count = max(0, rec.source_count) + batch_items
                            rec.last_success_at = now_batch
                            persisted_items += batch_items
                        s.commit()

            def _on_progress(done: int, total: int, detail: str) -> None:
                tracker.progress(task_id, done=done, failed=0, detail=detail, total=total)

            result = collect_incremental_source_list(
                snapshot,
                mode=params.mode,
                history_limit=params.history_limit,
                max_new_ids=params.max_new_ids,
                max_consecutive_misses=params.max_consecutive_misses,
                on_batch=_on_batch,
                on_progress=_on_progress,
            )

            now = utcnow()
            remaining_items = max(0, result.total_items - persisted_items)
            first_err = result.sample_errors[0] if result.sample_errors else "未知网络或源站异常"
            cursor_note = (
                "历史已回刷至起点"
                if result.history_done
                else f"回刷游标 {result.new_cursor if result.new_cursor is not None else result.new_stop}"
            )

            with session_factory() as s:
                rec = s.get(SourceListRecord, source_id)
                if rec is not None:
                    rec.increment_stop = result.new_stop
                    rec.increment_cursor = result.new_cursor
                    rec.last_queried_at = now
                    if remaining_items > 0:
                        rec.source_count = max(0, rec.source_count) + remaining_items
                    if result.aborted_by_errors:
                        rec.consecutive_failures += 1
                        rec.last_error = (
                            f"连续请求异常中止（共 {result.total_errors} 次，已暂停推进游标）："
                            f"{first_err}"
                        )[:2048]
                    elif result.total_errors > 0:
                        rec.last_success_at = now
                        rec.consecutive_failures = 0
                        rec.last_error = (
                            f"本次采集有 {result.total_errors} 次请求异常（游标已保护，可重试）："
                            f"{first_err}"
                        )[:2048]
                    else:
                        rec.last_success_at = now
                        rec.consecutive_failures = 0
                        rec.last_error = None
                    s.commit()

            if result.aborted_by_errors:
                abort_detail = (
                    f"因连续请求异常中止（共 {result.total_errors} 次，已保护游标防止漏采）：{first_err} · "
                    f"本次已入库 {result.total_items} 条（{cursor_note}）"
                )
                tracker.fail(task_id, abort_detail)
                return

            err_note = (
                f" · 异常 {result.total_errors} 次（{first_err}，游标已保护）"
                if result.total_errors > 0
                else ""
            )
            summary = (
                f"完成：增量命中 {result.new_hits}（{result.new_items} 条，上界 {result.new_stop}） · "
                f"历史回刷命中 {result.history_hits}（{result.history_items} 条，{cursor_note}）"
                f"{err_note}"
            )
            task = tracker.get(task_id)
            final_total = (
                task.total
                if task is not None
                else max(1, result.new_probed + result.history_probed)
            )
            tracker.finish(task_id, done=final_total, failed=result.total_errors, detail=summary)
            return

        # Plain single-URL source fallback
        tracker.progress(task_id, done=0, failed=0, detail=f"正在拉取 {snapshot.url}…", total=1)
        payloads = fetch_source_list_data(snapshot)
        SourceRegistry(source_type=snapshot.source_type).ingest(
            payloads, origin_label=f"collect:{source_id}"
        )
        _invalidate_registry(snapshot.source_type)
        count = count_source_payloads(payloads)
        now = utcnow()
        with session_factory() as s:
            rec = s.get(SourceListRecord, source_id)
            if rec is not None:
                rec.source_count = count
                rec.last_queried_at = now
                rec.last_success_at = now
                rec.consecutive_failures = 0
                rec.last_error = None
                s.commit()
        tracker.finish(task_id, done=1, failed=0, detail=f"完成：获取 {count} 条源")
    except Exception as exc:  # noqa: BLE001 — 后台任务异常必须回写 tracker 与 DB
        logger.exception("后台采集源 id=%s 失败", source_id)
        now = utcnow()
        try:
            with session_factory() as s:
                rec = s.get(SourceListRecord, source_id)
                if rec is not None:
                    rec.last_queried_at = now
                    rec.consecutive_failures += 1
                    rec.last_error = str(exc)[:2048]
                    s.commit()
        except Exception:
            logger.exception("回写采集失败状态出错")
        tracker.fail(task_id, f"{type(exc).__name__}: {exc}")


@router.post(
    "/{source_id}/collect-async",
    response_model=SourceCollectTaskAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
def collect_source_async(
    source_id: int,
    payload: SourceCollectAsyncIn | None = None,
) -> SourceCollectTaskAccepted:
    """后台异步采集指定采集源（自增模板默认先追增量、再倒序回刷历史）。"""
    session_factory = get_session_factory()
    with session_factory() as session:
        _get_or_404(session, source_id)

    params = payload or SourceCollectAsyncIn()
    tracker = get_source_collect_tracker()
    scope = f"source:{source_id}"
    active = tracker.active_for(scope, 0)
    if active is not None:
        return SourceCollectTaskAccepted(
            task_id=active.task_id,
            source_id=source_id,
            state=active.state,
        )

    task = tracker.start(scope=scope, user_id=0, total=1)
    threading.Thread(
        target=_run_collect_source_async,
        args=(task.task_id, source_id, params),
        name=f"source-collect-{source_id}-{task.task_id[:8]}",
        daemon=True,
    ).start()
    return SourceCollectTaskAccepted(task_id=task.task_id, source_id=source_id, state=task.state)
