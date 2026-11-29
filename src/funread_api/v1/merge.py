"""B 端候选合并中心接口：待合并队列、候选 Diff、L1 实测赛马、L2 安全补全合并、晋升与锁定。"""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Query, status
from pydantic import BaseModel, Field
from sqlalchemy import select

from funread.legado.engine import load_source
from funread.legado.reader import (
    ReaderSourceCandidate,
    ReaderSourcePref,
    compute_candidate_diff,
    compute_candidate_quality,
    compute_semantic_md5,
    get_source_candidate,
    list_source_candidates,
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
from funread.legado.reader.storage import get_session_factory

from .deps import get_reader_service, get_rss_service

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


def _domain(raw_rules: dict[str, Any] | None, source_type: str) -> str:
    if not isinstance(raw_rules, dict):
        return ""
    key = "bookSourceUrl" if source_type == "book" else "sourceUrl"
    url = str(raw_rules.get(key) or "")
    try:
        return urlsplit(url).hostname or ""
    except ValueError:
        return ""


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
    rules: dict[str, Any]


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


def _candidate_to_out(row: ReaderSourceCandidate, active_md5: str) -> CandidateOut:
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
        rules=row.source_json if isinstance(row.source_json, dict) else {},
    )


def _load_site_detail(source_type: str, url_id: int) -> MergeSiteDetailOut:
    db_url = _database_url(source_type)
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
        candidates=[_candidate_to_out(c, active_md5) for c in candidates],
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

    # 批量加载当前页站点的候选规则，计算差异字段摘要
    page_ids = [item["url_id"] for item in raw_items]
    cands_by_url: dict[int, list[dict[str, Any]]] = {uid: [] for uid in page_ids}
    if page_ids:
        with get_session_factory(db_url)() as session:
            for url_id, rules in session.execute(
                select(ReaderSourceCandidate.url_id, ReaderSourceCandidate.source_json).where(
                    ReaderSourceCandidate.source_type == source_type,
                    ReaderSourceCandidate.url_id.in_(page_ids),
                    ReaderSourceCandidate.status != "rejected",
                )
            ).all():
                if isinstance(rules, dict):
                    cands_by_url.setdefault(int(url_id), []).append(rules)

    out_items: list[MergeQueueItemOut] = []
    for item in raw_items:
        url_id = int(item["url_id"])
        pref: ReaderSourcePref | None = item["pref"]
        rules_list = cands_by_url.get(url_id, [])
        sample_rules = (
            pref.source_json
            if (pref and isinstance(pref.source_json, dict))
            else (rules_list[0] if rules_list else None)
        )
        out_items.append(
            MergeQueueItemOut(
                source_type=source_type,
                url_id=url_id,
                name=(pref.name if pref else "") or f"源 {url_id}",
                domain=_domain(sample_rules, source_type),
                enabled=bool(pref.enabled) if pref else False,
                manual_locked=bool(pref.manual_locked) if pref else False,
                last_ok_at=_iso(pref.last_ok_at) if pref else "",
                last_test_ok=pref.last_test_ok if pref else None,
                fail_count=int(pref.fail_count or 0) if pref else 0,
                candidate_count=int(item["candidate_count"]),
                pending_count=int(item["pending_count"]),
                probed_ok_count=int(item["probed_ok_count"]),
                diff_fields=compute_candidate_diff(rules_list, source_type=source_type),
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


@router.get("/{source_type}/{url_id}", response_model=MergeSiteDetailOut)
def get_merge_site(source_type: str, url_id: int) -> MergeSiteDetailOut:
    _validate_source_type(source_type)
    return _load_site_detail(source_type, url_id)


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
    source_type: str, url_id: int, payload: MergePromoteIn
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
    return _load_site_detail(source_type, url_id)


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
