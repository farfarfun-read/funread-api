"""B 端候选合并中心接口：待合并队列、候选 Diff、L1 实测赛马、L2 安全补全、L3 诊断 AI 合并与批量自动收敛。"""

from __future__ import annotations

import json
import logging
import threading
from typing import Any
from urllib.parse import urlsplit

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import func, select
from sqlalchemy.orm import defer

from funread.legado.engine import load_source
from funread.legado.reader import (
    ReaderSourceCandidate,
    ReaderSourcePref,
    ai_merge_candidates,
    compute_candidate_diff,
    compute_candidate_quality,
    compute_merge_queue_diffs,
    compute_semantic_md5,
    get_source_candidate,
    is_ai_merge_configured,
    list_source_candidates,
    load_merge_site_previews,
    probe_source_rules,
    promote_source_rules,
    query_merge_queue,
    race_candidate_rules,
    record_candidate_probe,
    safe_merge_rules,
    set_candidate_status,
    set_source_manual_lock,
    strip_storage_bloat,
    summarize_merge_queue,
)
from funread.legado.reader.storage import get_session_factory, get_source_json
from funread_api.security import CurrentUser, require_reader_admin

from .deps import get_merge_task_tracker, get_reader_service, get_rss_service

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/merge", tags=["merge"])


def _validate_source_type(source_type: str) -> str:
    if source_type not in ("book", "rss"):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="source_type 只能是 book 或 rss",
        )
    return source_type


def _service(source_type: str):
    return get_rss_service() if source_type == "rss" else get_reader_service()


def _database_url(source_type: str) -> str | None:
    return _service(source_type).database_url


def _iso(value: Any) -> str:
    return value.isoformat() if value else ""


def _domain_from_url(url: str) -> str:
    if not url:
        return ""
    try:
        return urlsplit(url).hostname or ""
    except ValueError:
        return ""


def _domain(raw_rules: dict[str, Any] | None, source_type: str) -> str:
    if not isinstance(raw_rules, dict):
        return ""
    key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    return _domain_from_url(str(raw_rules.get(key) or ""))


def _format_preview(value: Any, max_len: int = 160) -> str:
    if value is None or value == "":
        return ""
    if isinstance(value, str):
        text = value.strip()
    else:
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return f"{text[:max_len]}…" if len(text) > max_len else text


def _source_url(raw_rules: dict[str, Any] | None, source_type: str) -> str:
    if not isinstance(raw_rules, dict):
        return ""
    key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    return str(raw_rules.get(key) or "")


class MergeQueueItemOut(BaseModel):
    source_type: str
    url_id: int
    name: str
    domain: str
    enabled: bool
    manual_locked: bool
    last_ok_at: str
    last_test_ok: bool | None
    fail_count: int
    candidate_count: int
    pending_count: int
    probed_ok_count: int
    diff_fields: list[str]
    latest_at: str


class MergeQueueSummary(BaseModel):
    total_sites: int
    conflict_sites: int
    pending_candidates: int
    locked_sites: int


class MergeQueuePage(BaseModel):
    items: list[MergeQueueItemOut]
    total: int
    limit: int
    offset: int
    summary: MergeQueueSummary


class CandidateOut(BaseModel):
    id: int
    source_type: str
    url_id: int
    semantic_md5: str
    name: str
    origin_label: str
    status: str
    is_active: bool
    is_complete: bool
    needs_js: bool
    has_explore: bool
    quality_score: int
    probe_ok: bool | None
    probe_stage: str
    probe_elapsed_ms: int
    probe_summary: str
    probe_error: str
    probed_at: str
    created_at: str
    rules: dict[str, Any] = Field(default_factory=dict)
    field_previews: dict[str, str] = Field(default_factory=dict)
    rules_bytes: int = 0
    explore_bytes: int = 0


class CandidateRulesOut(BaseModel):
    id: int
    source_type: str
    url_id: int
    semantic_md5: str
    rules: dict[str, Any]
    rules_bytes: int
    explore_bytes: int


class MergeSiteActiveOut(BaseModel):
    source_type: str
    url_id: int
    name: str
    source_url: str
    domain: str
    enabled: bool
    manual_locked: bool
    active_md5: str
    last_ok_at: str
    last_test_ok: bool | None
    fail_count: int


class MergeSiteDetailOut(BaseModel):
    source: MergeSiteActiveOut
    diff_fields: list[str]
    candidates: list[CandidateOut]


class MergeRaceIn(BaseModel):
    keyword: str = Field(default="斗破", min_length=1, max_length=64)
    candidate_ids: list[int] | None = Field(default=None, min_length=1, max_length=50)


class MergeRaceResultOut(BaseModel):
    candidate_id: int
    ok: bool
    stage: str
    stages_passed: int
    elapsed_ms: int
    summary: str
    error: str


class MergeRaceOut(BaseModel):
    source_type: str
    url_id: int
    keyword: str
    winner_id: int | None
    results: list[MergeRaceResultOut]


class MergePromoteIn(BaseModel):
    candidate_id: int = Field(ge=1)
    lock: bool | None = None


class SafeMergeIn(BaseModel):
    base_candidate_id: int = Field(ge=1)
    donor_candidate_ids: list[int] | None = None
    verify: bool = False
    keyword: str = Field(default="斗破", min_length=1, max_length=64)
    lock: bool | None = None


class SafeMergeOut(BaseModel):
    ok: bool
    promoted: bool
    filled_fields: list[str]
    merged_candidate_id: int | None = None
    probe_summary: str = ""
    probe_error: str = ""
    merged_rules: dict[str, Any]


class MergeLockIn(BaseModel):
    locked: bool


class MergeLockOut(BaseModel):
    source_type: str
    url_id: int
    manual_locked: bool


class MergeCapabilitiesOut(BaseModel):
    ai_merge_enabled: bool


class AiMergeIn(BaseModel):
    keyword: str = Field(default="斗破", min_length=1, max_length=64)
    verify: bool = True
    lock: bool | None = None


class AiMergeOut(BaseModel):
    ok: bool
    promoted: bool
    verified: bool
    reason: str
    merged_candidate_id: int | None = None
    probe_stage: str = ""
    probe_elapsed_ms: int = 0
    probe_summary: str = ""
    probe_error: str = ""
    merged_rules: dict[str, Any]


class AutoMergeIn(BaseModel):
    source_type: str = Field(default="book", pattern="^(book|rss)$")
    limit: int = Field(default=20, ge=1, le=200)
    keyword: str = Field(default="斗破", min_length=1, max_length=64)
    reject_failed: bool = True
    lock_winners: bool = False


class AutoMergeAccepted(BaseModel):
    task_id: str
    queued: int


class AutoMergeProgress(BaseModel):
    task_id: str
    state: str
    total: int
    done: int
    failed: int
    detail: str = ""


def _promote_cleaned_rules(
    source_type: str,
    url_id: int,
    raw_rules: dict[str, Any],
    *,
    fallback_name: str = "",
    origin_label: str,
    lock: bool | None = None,
    database_url: str | None = None,
) -> ReaderSourceCandidate:
    with get_session_factory(database_url)() as session:
        prev = session.get(ReaderSourcePref, (source_type, int(url_id)))
        prev_md5 = (
            compute_semantic_md5(prev.source_json, source_type=source_type)
            if (prev and isinstance(prev.source_json, dict))
            else None
        )

    cleaned = strip_storage_bloat(raw_rules)
    spec = load_source(cleaned, source_type=source_type)
    has_explore = bool(
        any(kind.url for kind in spec.explore_kinds())
        and (spec.has_rule("ruleExplore", "bookList") or spec.has_rule("ruleSearch", "bookList"))
    )
    merged_md5 = compute_semantic_md5(cleaned, source_type=source_type)
    _, promoted_cand = promote_source_rules(
        source_type,
        url_id,
        cleaned,
        name=(spec.name or fallback_name or "")[:255],
        is_complete=bool(spec.is_complete),
        needs_js=bool(spec.needs_js()),
        has_explore=has_explore,
        quality_score=compute_candidate_quality(spec),
        semantic_md5=merged_md5,
        origin_label=origin_label,
        lock=lock,
        previous_md5=prev_md5,
        database_url=database_url,
    )
    _service(source_type).registry.invalidate(url_id)
    return promoted_cand


def _candidate_to_out(
    row: ReaderSourceCandidate,
    active_md5: str,
    *,
    include_rules: bool = True,
    field_previews: dict[str, str] | None = None,
    rules_bytes: int = 0,
    explore_bytes: int = 0,
) -> CandidateOut:
    raw_rules = row.source_json if (include_rules and isinstance(row.source_json, dict)) else {}
    if include_rules and raw_rules and rules_bytes == 0:
        explore_key = "exploreUrl" if row.source_type == "book" else "sortUrl"
        rules_bytes = len(
            json.dumps(raw_rules, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        )
        explore_bytes = len(str(raw_rules.get(explore_key) or "").encode("utf-8"))
    return CandidateOut(
        id=int(row.id),
        source_type=row.source_type,
        url_id=int(row.url_id),
        semantic_md5=row.semantic_md5,
        name=row.name or "",
        origin_label=row.origin_label or "",
        status=row.status or "pending",
        is_active=bool(active_md5 and row.semantic_md5 == active_md5),
        is_complete=bool(row.is_complete),
        needs_js=bool(row.needs_js),
        has_explore=bool(row.has_explore),
        quality_score=int(row.quality_score or 0),
        probe_ok=row.probe_ok,
        probe_stage=row.probe_stage or "",
        probe_elapsed_ms=int(row.probe_elapsed_ms or 0),
        probe_summary=row.probe_summary or "",
        probe_error=row.probe_error or "",
        probed_at=_iso(row.probed_at),
        created_at=_iso(row.created_at),
        rules=raw_rules,
        field_previews=field_previews or {},
        rules_bytes=rules_bytes,
        explore_bytes=explore_bytes,
    )


def _load_site_detail(
    source_type: str,
    url_id: int,
    *,
    include_rules: bool = True,
) -> MergeSiteDetailOut:
    db_url = _database_url(source_type)
    url_key = "bookSourceUrl" if source_type == "book" else "sourceUrl"

    if not include_rules:
        # 轻量极速路径：不把数 MB source_json 拖出数据库，直接在 PG 侧算 diff 与截断预览
        with get_session_factory(db_url)() as session:
            dialect = session.bind.dialect.name if session.bind is not None else ""
            if dialect == "postgresql":
                url_col = func.coalesce(ReaderSourcePref.source_json.op("->>")(url_key), "")
            else:
                url_col = func.coalesce(
                    func.json_extract(ReaderSourcePref.source_json, f"$.{url_key}"), ""
                )
            pref_row = session.execute(
                select(ReaderSourcePref, url_col)
                .options(defer(ReaderSourcePref.source_json))
                .where(
                    ReaderSourcePref.source_type == source_type,
                    ReaderSourcePref.url_id == int(url_id),
                )
            ).first()
            pref = pref_row[0] if pref_row else None
            pref_url = str(pref_row[1] or "") if pref_row else ""

        candidates = list_source_candidates(
            source_type, url_id, include_rejected=True, load_json=False, database_url=db_url
        )
        if pref is None and not candidates:
            raise HTTPException(status_code=404, detail="未找到该站点的候选记录")

        preview_bundle = load_merge_site_previews(source_type, url_id, database_url=db_url)
        diff_fields: list[str] = preview_bundle["diff_fields"]
        previews_by_cand: dict[int, dict[str, str]] = preview_bundle["previews_by_cand"]
        sizes_by_cand: dict[int, tuple[int, int]] = preview_bundle["sizes_by_cand"]

        promoted = next((c for c in candidates if c.status == "promoted"), None)
        if promoted is not None:
            active_md5 = promoted.semantic_md5
        elif pref is not None:
            active_rules = get_source_json(source_type, url_id, database_url=db_url)
            active_md5 = (
                compute_semantic_md5(active_rules, source_type=source_type)
                if isinstance(active_rules, dict)
                else ""
            )
        else:
            active_md5 = ""

        resolved_url = pref_url or str(preview_bundle.get("fallback_source_url") or "")
        return MergeSiteDetailOut(
            source=MergeSiteActiveOut(
                source_type=source_type,
                url_id=int(url_id),
                name=(pref.name if pref else candidates[0].name) or f"源 {url_id}",
                source_url=resolved_url,
                domain=_domain_from_url(resolved_url),
                enabled=bool(pref.enabled) if pref else False,
                manual_locked=bool(pref.manual_locked) if pref else False,
                active_md5=active_md5,
                last_ok_at=_iso(pref.last_ok_at) if pref else "",
                last_test_ok=pref.last_test_ok if pref else None,
                fail_count=int(pref.fail_count or 0) if pref else 0,
            ),
            diff_fields=diff_fields,
            candidates=[
                _candidate_to_out(
                    c,
                    active_md5,
                    include_rules=False,
                    field_previews=previews_by_cand.get(int(c.id), {}),
                    rules_bytes=sizes_by_cand.get(int(c.id), (0, 0))[0],
                    explore_bytes=sizes_by_cand.get(int(c.id), (0, 0))[1],
                )
                for c in candidates
            ],
        )

    with get_session_factory(db_url)() as session:
        pref = session.get(ReaderSourcePref, (source_type, int(url_id)))
    candidates = list_source_candidates(
        source_type, url_id, include_rejected=True, database_url=db_url
    )
    if pref is None and not candidates:
        raise HTTPException(status_code=404, detail="未找到该站点的候选记录")

    active_rules = pref.source_json if (pref and isinstance(pref.source_json, dict)) else None
    active_md5 = compute_semantic_md5(active_rules, source_type=source_type) if active_rules else ""
    fallback_rules = active_rules or (candidates[0].source_json if candidates else {})
    non_rejected_rules = [
        c.source_json
        for c in candidates
        if c.status != "rejected" and isinstance(c.source_json, dict)
    ]
    diff_fields = compute_candidate_diff(non_rejected_rules, source_type=source_type)

    return MergeSiteDetailOut(
        source=MergeSiteActiveOut(
            source_type=source_type,
            url_id=int(url_id),
            name=(pref.name if pref else candidates[0].name) or f"源 {url_id}",
            source_url=_source_url(fallback_rules, source_type),
            domain=_domain(fallback_rules, source_type),
            enabled=bool(pref.enabled) if pref else False,
            manual_locked=bool(pref.manual_locked) if pref else False,
            active_md5=active_md5,
            last_ok_at=_iso(pref.last_ok_at) if pref else "",
            last_test_ok=pref.last_test_ok if pref else None,
            fail_count=int(pref.fail_count or 0) if pref else 0,
        ),
        diff_fields=diff_fields,
        candidates=[
            _candidate_to_out(
                c,
                active_md5,
                include_rules=True,
                field_previews=(
                    {
                        field: _format_preview(c.source_json.get(field))
                        for field in diff_fields
                        if c.source_json.get(field) not in (None, "", {}, [])
                    }
                    if isinstance(c.source_json, dict) and c.status != "rejected"
                    else {}
                ),
            )
            for c in candidates
        ],
    )


@router.get("/queue", response_model=MergeQueuePage)
def list_merge_queue(
    source_type: str = Query("book", pattern="^(book|rss)$"),
    q: str = Query(""),
    only_conflicts: bool = Query(True),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
) -> MergeQueuePage:
    db_url = _database_url(source_type)
    raw_items, total = query_merge_queue(
        source_type,
        q=q,
        only_conflicts=only_conflicts,
        limit=limit,
        offset=offset,
        database_url=db_url,
    )
    summary = MergeQueueSummary(**summarize_merge_queue(source_type, database_url=db_url))

    # 在数据库侧按页聚合差异字段摘要（避免把整页数 MB source_json 拖过网络）
    page_ids = [int(item["url_id"]) for item in raw_items]
    diffs_by_url, fallback_urls = compute_merge_queue_diffs(
        source_type, page_ids, database_url=db_url
    )

    out_items: list[MergeQueueItemOut] = []
    for item in raw_items:
        url_id = int(item["url_id"])
        pref: ReaderSourcePref | None = item["pref"]
        src_url = str(item.get("source_url") or "") or fallback_urls.get(url_id, "")
        out_items.append(
            MergeQueueItemOut(
                source_type=source_type,
                url_id=url_id,
                name=(pref.name if pref else "") or f"源 {url_id}",
                domain=_domain_from_url(src_url),
                enabled=bool(pref.enabled) if pref else False,
                manual_locked=bool(pref.manual_locked) if pref else False,
                last_ok_at=_iso(pref.last_ok_at) if pref else "",
                last_test_ok=pref.last_test_ok if pref else None,
                fail_count=int(pref.fail_count or 0) if pref else 0,
                candidate_count=int(item["candidate_count"]),
                pending_count=int(item["pending_count"]),
                probed_ok_count=int(item["probed_ok_count"]),
                diff_fields=diffs_by_url.get(url_id, []),
                latest_at=_iso(item["latest_at"]),
            )
        )
    return MergeQueuePage(
        items=out_items,
        total=total,
        limit=limit,
        offset=offset,
        summary=summary,
    )


@router.get("/capabilities", response_model=MergeCapabilitiesOut)
def get_merge_capabilities() -> MergeCapabilitiesOut:
    """查询当前实例支持的合并能力（如 L3 AI 诊断合并是否已配置模型服务）。"""
    return MergeCapabilitiesOut(ai_merge_enabled=is_ai_merge_configured())


def _run_auto_merge(
    task_id: str,
    source_type: str,
    url_ids: list[int],
    keyword: str,
    reject_failed: bool,
    lock_winners: bool,
    database_url: str | None,
) -> None:
    """后台逐站执行 L1 赛马 + L2 安全补全与实测验收，自动收敛冲突队列。"""
    tracker = get_merge_task_tracker()
    done = 0
    failed = 0
    promoted_l1 = 0
    merged_l2 = 0
    unresolved = 0
    skipped_locked = 0

    def _summary() -> str:
        return (
            f"L1 晋升 {promoted_l1} · L2 补全 {merged_l2} · "
            f"未解决 {unresolved} · 跳过锁定 {skipped_locked}"
        )

    try:
        for url_id in url_ids:
            with get_session_factory(database_url)() as session:
                pref = session.get(ReaderSourcePref, (source_type, int(url_id)))
            if pref is not None and pref.manual_locked:
                skipped_locked += 1
                done += 1
                tracker.progress(task_id, done=done, failed=failed, detail=_summary())
                continue

            candidates = list_source_candidates(
                source_type, url_id, include_rejected=False, database_url=database_url
            )
            if len(candidates) < 2:
                done += 1
                tracker.progress(task_id, done=done, failed=failed, detail=_summary())
                continue

            pool_cands = candidates[:6]
            by_id = {int(c.id): c for c in pool_cands}
            ranked = race_candidate_rules(
                [(int(c.id), c.source_json, int(c.quality_score or 0)) for c in pool_cands],
                source_type=source_type,
                keyword=keyword,
                max_workers=min(4, len(pool_cands)),
            )
            for cid, res in ranked:
                record_candidate_probe(
                    cid,
                    ok=res.ok,
                    stage=res.stage,
                    elapsed_ms=res.elapsed_ms,
                    summary=res.summary,
                    error=res.error,
                    database_url=database_url,
                )

            if ranked and ranked[0][1].ok:
                winner_id = ranked[0][0]
                winner_cand = by_id[winner_id]
                donors = [c.source_json for c in pool_cands if int(c.id) != winner_id]
                merged_rules, filled_fields = safe_merge_rules(
                    winner_cand.source_json, donors, source_type=source_type
                )
                use_l2 = False
                if filled_fields:
                    l2_probe = probe_source_rules(
                        merged_rules, source_type=source_type, keyword=keyword
                    )
                    use_l2 = bool(l2_probe.ok)

                if use_l2:
                    promoted_cand = _promote_cleaned_rules(
                        source_type,
                        url_id,
                        merged_rules,
                        fallback_name=winner_cand.name or "",
                        origin_label="auto:L2",
                        lock=True if lock_winners else None,
                        database_url=database_url,
                    )
                    merged_l2 += 1
                else:
                    promoted_cand = _promote_cleaned_rules(
                        source_type,
                        url_id,
                        winner_cand.source_json,
                        fallback_name=winner_cand.name or "",
                        origin_label="auto:L1",
                        lock=True if lock_winners else None,
                        database_url=database_url,
                    )
                    promoted_l1 += 1

                if reject_failed:
                    for cid, res in ranked:
                        if not res.ok and cid != int(promoted_cand.id):
                            set_candidate_status(cid, "rejected", database_url=database_url)
            else:
                unresolved += 1
                failed += 1

            done += 1
            tracker.progress(task_id, done=done, failed=failed, detail=_summary())

        tracker.finish(task_id, done=done, failed=failed, detail=_summary())
    except Exception as exc:  # noqa: BLE001 — 后台任务异常必须回写 tracker
        logger.exception("批量自动合并任务异常中断")
        tracker.fail(task_id, f"{type(exc).__name__}: {exc}")


@router.post("/auto", response_model=AutoMergeAccepted, status_code=status.HTTP_202_ACCEPTED)
def start_auto_merge(
    payload: AutoMergeIn,
    actor: CurrentUser = Depends(require_reader_admin),
) -> AutoMergeAccepted:
    """后台一键批量自动收敛：跳过人工锁定站点，依次执行 L1 赛马 + L2 补全与实测验收。"""
    tracker = get_merge_task_tracker()
    scope = f"auto-merge:{payload.source_type}"
    active = tracker.active_for(scope, actor.user_id)
    if active is not None:
        return AutoMergeAccepted(task_id=active.task_id, queued=active.total)

    db_url = _database_url(payload.source_type)
    raw_items, _ = query_merge_queue(
        payload.source_type,
        only_conflicts=True,
        limit=payload.limit,
        offset=0,
        database_url=db_url,
    )
    url_ids = [int(item["url_id"]) for item in raw_items]
    if not url_ids:
        task = tracker.start(scope, actor.user_id, total=0)
        tracker.finish(task.task_id, done=0, failed=0, detail="当前没有待合并冲突站点")
        return AutoMergeAccepted(task_id=task.task_id, queued=0)

    task = tracker.start(scope, actor.user_id, total=len(url_ids))
    worker = threading.Thread(
        target=_run_auto_merge,
        args=(
            task.task_id,
            payload.source_type,
            url_ids,
            payload.keyword,
            payload.reject_failed,
            payload.lock_winners,
            db_url,
        ),
        name=f"auto-merge-{task.task_id[:8]}",
        daemon=True,
    )
    worker.start()
    return AutoMergeAccepted(task_id=task.task_id, queued=len(url_ids))


@router.get("/auto/{task_id}", response_model=AutoMergeProgress)
def get_auto_merge_progress(
    task_id: str,
    actor: CurrentUser = Depends(require_reader_admin),
) -> AutoMergeProgress:
    """查询批量自动收敛后台任务的实时进度与统计摘要。"""
    task = get_merge_task_tracker().get(task_id)
    if task is None or task.user_id != actor.user_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="没有这个合并任务")
    return AutoMergeProgress(
        task_id=task.task_id,
        state=task.state,
        total=task.total,
        done=task.done,
        failed=task.failed,
        detail=task.detail or "",
    )


@router.get("/{source_type}/{url_id}", response_model=MergeSiteDetailOut)
def get_merge_site(
    source_type: str,
    url_id: int,
    include_rules: bool = Query(True),
) -> MergeSiteDetailOut:
    _validate_source_type(source_type)
    return _load_site_detail(source_type, url_id, include_rules=include_rules)


@router.get("/candidates/{candidate_id}/rules", response_model=CandidateRulesOut)
def get_merge_candidate_rules(candidate_id: int) -> CandidateRulesOut:
    """按需懒加载单条候选版本的完整 JSON 规则，避免打开对比工作台时一次拖全站数 MB JSON。"""
    db_url = _database_url("book")
    row = get_source_candidate(candidate_id, database_url=db_url)
    if row is None:
        raise HTTPException(status_code=404, detail="候选版本不存在")
    rules = row.source_json if isinstance(row.source_json, dict) else {}
    explore_key = "exploreUrl" if row.source_type == "book" else "sortUrl"
    return CandidateRulesOut(
        id=int(row.id),
        source_type=row.source_type,
        url_id=int(row.url_id),
        semantic_md5=row.semantic_md5,
        rules=rules,
        rules_bytes=len(
            json.dumps(rules, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        ),
        explore_bytes=len(str(rules.get(explore_key) or "").encode("utf-8")),
    )


@router.post("/{source_type}/{url_id}/race", response_model=MergeRaceOut)
def race_merge_site(source_type: str, url_id: int, payload: MergeRaceIn) -> MergeRaceOut:
    """L1 候选赛马：并发实测同一站点的全部（或指定）候选版本并写回探测结果。"""
    _validate_source_type(source_type)
    db_url = _database_url(source_type)
    candidates = list_source_candidates(
        source_type, url_id, include_rejected=bool(payload.candidate_ids), database_url=db_url
    )
    if payload.candidate_ids:
        wanted = set(payload.candidate_ids)
        candidates = [c for c in candidates if int(c.id) in wanted]
    if not candidates:
        raise HTTPException(status_code=404, detail="没有可供赛马的候选版本")

    ranked = race_candidate_rules(
        [(int(c.id), c.source_json, int(c.quality_score or 0)) for c in candidates],
        source_type=source_type,
        keyword=payload.keyword,
        max_workers=min(4, len(candidates)),
    )
    results_out: list[MergeRaceResultOut] = []
    winner_id: int | None = None
    for cid, res in ranked:
        record_candidate_probe(
            cid,
            ok=res.ok,
            stage=res.stage,
            elapsed_ms=res.elapsed_ms,
            summary=res.summary,
            error=res.error,
            database_url=db_url,
        )
        if res.ok and winner_id is None:
            winner_id = cid
        results_out.append(
            MergeRaceResultOut(
                candidate_id=cid,
                ok=res.ok,
                stage=res.stage,
                stages_passed=res.stages_passed,
                elapsed_ms=res.elapsed_ms,
                summary=res.summary,
                error=res.error,
            )
        )
    return MergeRaceOut(
        source_type=source_type,
        url_id=int(url_id),
        keyword=payload.keyword,
        winner_id=winner_id,
        results=results_out,
    )


@router.post("/{source_type}/{url_id}/promote", response_model=MergeSiteDetailOut)
def promote_merge_candidate(
    source_type: str,
    url_id: int,
    payload: MergePromoteIn,
    include_rules: bool = Query(True),
) -> MergeSiteDetailOut:
    """将指定候选版本晋升为生效规则（自动保留原版本快照以便一键回滚）。"""
    _validate_source_type(source_type)
    db_url = _database_url(source_type)
    cand = get_source_candidate(payload.candidate_id, database_url=db_url)
    if cand is None or cand.source_type != source_type or int(cand.url_id) != int(url_id):
        raise HTTPException(status_code=404, detail="候选版本不存在")

    with get_session_factory(db_url)() as session:
        prev = session.get(ReaderSourcePref, (source_type, int(url_id)))
        prev_md5 = (
            compute_semantic_md5(prev.source_json, source_type=source_type)
            if (prev and isinstance(prev.source_json, dict))
            else None
        )

    cleaned = strip_storage_bloat(cand.source_json)
    spec = load_source(cleaned, source_type=source_type)
    has_explore = bool(
        any(kind.url for kind in spec.explore_kinds())
        and (spec.has_rule("ruleExplore", "bookList") or spec.has_rule("ruleSearch", "bookList"))
    )
    promote_source_rules(
        source_type,
        url_id,
        cleaned,
        name=(spec.name or cand.name or "")[:255],
        is_complete=bool(spec.is_complete),
        needs_js=bool(spec.needs_js()),
        has_explore=has_explore,
        quality_score=compute_candidate_quality(spec),
        semantic_md5=cand.semantic_md5,
        origin_label=cand.origin_label or "promote",
        lock=payload.lock,
        previous_md5=prev_md5,
        database_url=db_url,
    )
    _service(source_type).registry.invalidate(url_id)
    return _load_site_detail(source_type, url_id, include_rules=include_rules)


@router.post("/{source_type}/{url_id}/safe-merge", response_model=SafeMergeOut)
def safe_merge_site(source_type: str, url_id: int, payload: SafeMergeIn) -> SafeMergeOut:
    """L2 安全字段级补全合并：以指定 Base 为主，只补齐缺失的发现页与展示元数据字段。

    若 `verify=True`，合完后自动执行一次实测验收，未通过则自动放弃晋升、不污染线上源池。
    """
    _validate_source_type(source_type)
    db_url = _database_url(source_type)
    candidates = list_source_candidates(
        source_type, url_id, include_rejected=False, database_url=db_url
    )
    by_id = {int(c.id): c for c in candidates}
    base = by_id.get(payload.base_candidate_id)
    if base is None:
        raise HTTPException(status_code=404, detail="基准候选版本不存在")

    if payload.donor_candidate_ids is not None:
        donors = [
            by_id[cid].source_json
            for cid in payload.donor_candidate_ids
            if cid in by_id and cid != payload.base_candidate_id
        ]
    else:
        donors = [c.source_json for c in candidates if int(c.id) != payload.base_candidate_id]

    merged_rules, filled_fields = safe_merge_rules(
        base.source_json, donors, source_type=source_type
    )

    probe_summary = ""
    probe_error = ""
    if payload.verify:
        probe = probe_source_rules(merged_rules, source_type=source_type, keyword=payload.keyword)
        probe_summary = probe.summary
        probe_error = probe.error
        if not probe.ok:
            return SafeMergeOut(
                ok=False,
                promoted=False,
                filled_fields=filled_fields,
                merged_candidate_id=None,
                probe_summary=probe_summary,
                probe_error=probe_error,
                merged_rules=merged_rules,
            )

    with get_session_factory(db_url)() as session:
        prev = session.get(ReaderSourcePref, (source_type, int(url_id)))
        prev_md5 = (
            compute_semantic_md5(prev.source_json, source_type=source_type)
            if (prev and isinstance(prev.source_json, dict))
            else None
        )

    spec = load_source(merged_rules, source_type=source_type)
    has_explore = bool(
        any(kind.url for kind in spec.explore_kinds())
        and (spec.has_rule("ruleExplore", "bookList") or spec.has_rule("ruleSearch", "bookList"))
    )
    merged_md5 = compute_semantic_md5(merged_rules, source_type=source_type)
    _, promoted_cand = promote_source_rules(
        source_type,
        url_id,
        merged_rules,
        name=(spec.name or base.name or "")[:255],
        is_complete=bool(spec.is_complete),
        needs_js=bool(spec.needs_js()),
        has_explore=has_explore,
        quality_score=compute_candidate_quality(spec),
        semantic_md5=merged_md5,
        origin_label="merge:L2",
        lock=payload.lock,
        previous_md5=prev_md5,
        database_url=db_url,
    )
    _service(source_type).registry.invalidate(url_id)
    return SafeMergeOut(
        ok=True,
        promoted=True,
        filled_fields=filled_fields,
        merged_candidate_id=int(promoted_cand.id),
        probe_summary=probe_summary,
        probe_error=probe_error,
        merged_rules=merged_rules,
    )


@router.post("/{source_type}/{url_id}/ai-merge", response_model=AiMergeOut)
def ai_merge_site(source_type: str, url_id: int, payload: AiMergeIn) -> AiMergeOut:
    """L3 诊断式 AI 合并：结合 L1 实测诊断日志由大模型合成最优规则，并通过实测门禁后才晋升。"""
    _validate_source_type(source_type)
    if not is_ai_merge_configured():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="尚未配置 AI 合并模型服务（请在 config.toml 的 [llm] 段配置 api_key / base_url / model）",
        )

    db_url = _database_url(source_type)
    candidates = list_source_candidates(
        source_type, url_id, include_rejected=False, database_url=db_url
    )
    if len(candidates) < 2:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="至少需要 2 个未忽略的候选版本才能执行 AI 诊断合并",
        )

    with get_session_factory(db_url)() as session:
        pref = session.get(ReaderSourcePref, (source_type, int(url_id)))
    sample_rules = (
        pref.source_json
        if (pref and isinstance(pref.source_json, dict))
        else candidates[0].source_json
    )
    expected_host = _domain(sample_rules, source_type)

    cand_inputs = [
        {
            "id": int(c.id),
            "rules": c.source_json,
            "probe_ok": c.probe_ok,
            "probe_stage": c.probe_stage or "",
            "probe_summary": c.probe_summary or "",
            "probe_error": c.probe_error or "",
        }
        for c in candidates
    ]

    try:
        res = ai_merge_candidates(
            cand_inputs,
            source_type=source_type,
            expected_hostname=expected_host,
            keyword=payload.keyword,
            verify=payload.verify,
        )
    except RuntimeError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=str(exc)
        ) from exc
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(exc)
        ) from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY, detail=f"AI 合并服务调用失败：{exc}"
        ) from exc

    if not res.ok:
        return AiMergeOut(
            ok=False,
            promoted=False,
            verified=res.verified,
            reason=res.reason,
            merged_candidate_id=None,
            probe_stage=res.probe_stage,
            probe_elapsed_ms=res.probe_elapsed_ms,
            probe_summary=res.probe_summary,
            probe_error=res.probe_error,
            merged_rules=res.merged_rules,
        )

    promoted_cand = _promote_cleaned_rules(
        source_type,
        url_id,
        res.merged_rules,
        fallback_name=(pref.name if pref else candidates[0].name) or "",
        origin_label="merge:L3",
        lock=payload.lock,
        database_url=db_url,
    )
    return AiMergeOut(
        ok=True,
        promoted=True,
        verified=res.verified,
        reason=res.reason,
        merged_candidate_id=int(promoted_cand.id),
        probe_stage=res.probe_stage,
        probe_elapsed_ms=res.probe_elapsed_ms,
        probe_summary=res.probe_summary,
        probe_error=res.probe_error,
        merged_rules=res.merged_rules,
    )


@router.patch("/{source_type}/{url_id}/lock", response_model=MergeLockOut)
def lock_merge_site(source_type: str, url_id: int, payload: MergeLockIn) -> MergeLockOut:
    """锁定 / 解锁某站点的当前生效规则，防止后续采集自动覆盖。"""
    _validate_source_type(source_type)
    row = set_source_manual_lock(
        source_type, url_id, payload.locked, database_url=_database_url(source_type)
    )
    if row is None:
        raise HTTPException(status_code=404, detail="没有这个源")
    return MergeLockOut(
        source_type=source_type,
        url_id=int(url_id),
        manual_locked=bool(row.manual_locked),
    )


@router.post("/candidates/{candidate_id}/reject", response_model=CandidateOut)
def reject_merge_candidate(candidate_id: int) -> CandidateOut:
    """将无用/残缺候选标记为已忽略，移出待合并冲突队列。"""
    db_url = _database_url("book")
    existing = get_source_candidate(candidate_id, database_url=db_url)
    if existing is None:
        raise HTTPException(status_code=404, detail="候选版本不存在")
    if existing.status == "promoted":
        raise HTTPException(status_code=409, detail="不能忽略当前正在生效的版本")
    updated = set_candidate_status(candidate_id, "rejected", database_url=db_url)
    if updated is None:
        raise HTTPException(status_code=404, detail="候选版本不存在")
    return _candidate_to_out(updated, active_md5="")


__all__ = ["router"]
