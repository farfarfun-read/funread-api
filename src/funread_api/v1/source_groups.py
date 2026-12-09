"""Administrator endpoints for the source group catalog and memberships."""

from __future__ import annotations

import re
import unicodedata
from typing import Literal

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import delete, insert, literal, select

from funread.legado.reader.source_groups import (
    SourceGroup,
    SourceGroupLink,
    backfill_source_groups,
    lock_source_groups,
    source_group_counts,
)
from funread.legado.reader.storage import ReaderSourcePref, get_session_factory

from .deps import get_reader_service, get_rss_service

router = APIRouter(prefix="/pool/groups", tags=["pool"])

SourceType = Literal["book", "rss"]


class GroupOut(BaseModel):
    id: str
    name: str
    count: int
    description: str | None


class GroupNameIn(BaseModel):
    name: str = Field(max_length=64)


class GroupMergeIn(BaseModel):
    target_id: int = Field(gt=0)


class MembershipIn(BaseModel):
    url_ids: list[int] = Field(min_length=1, max_length=1000)
    group_ids: list[int] = Field(max_length=100)
    replace: bool = False


def _db(source_type: SourceType):
    service = get_reader_service() if source_type == "book" else get_rss_service()
    backfill_source_groups(service.database_url)
    return get_session_factory(service.database_url)


def _group(session, source_type: str, group_id: int) -> SourceGroup:
    group = session.get(SourceGroup, group_id)
    if group is None or group.source_type != source_type:
        raise HTTPException(404, "分组不存在")
    return group


def _unique_name(session, source_type: str, raw: str, group_id: int | None = None) -> str:
    name = unicodedata.normalize("NFKC", raw).strip()
    if (
        not name
        or len(name) > 64
        or name.casefold().startswith("funread·")
        or name == "未归类"
        or re.search(r"[,;\x00-\x1f\x7f\ud800-\udfff]", name)
    ):
        raise HTTPException(422, "分组名不能为空，也不能包含分隔符或使用系统分组名")
    existing = session.scalar(
        select(SourceGroup.id).where(
            SourceGroup.source_type == source_type, SourceGroup.name == name
        )
    )
    if existing is not None and existing != group_id:
        raise HTTPException(409, "分组名已存在")
    return name


@router.get("/{source_type}")
def list_groups(source_type: SourceType) -> list[GroupOut]:
    with _db(source_type)() as session:
        return [
            GroupOut(id=key, name=name, count=count, description=description)
            for key, name, count, description in source_group_counts(session, source_type)
        ]


@router.post("/{source_type}", status_code=201)
def add_group(source_type: SourceType, payload: GroupNameIn) -> GroupOut:
    with _db(source_type)() as session:
        lock_source_groups(session)
        group = SourceGroup(
            source_type=source_type, name=_unique_name(session, source_type, payload.name)
        )
        session.add(group)
        session.flush()
        result = GroupOut(id=str(group.id), name=group.name, count=0, description=None)
        session.commit()
        return result


@router.put("/{source_type}/members")
def set_members(source_type: SourceType, payload: MembershipIn) -> dict[str, int]:
    link = SourceGroupLink
    pref = ReaderSourcePref
    with _db(source_type)() as session:
        lock_source_groups(session)
        group_ids = set(payload.group_ids)
        for group_id in group_ids:
            _group(session, source_type, group_id)
        url_ids = set(payload.url_ids)
        found = set(
            session.scalars(
                select(pref.url_id).where(
                    pref.source_type == source_type,
                    pref.source_json.is_not(None),
                    pref.url_id.in_(url_ids),
                )
            )
        )
        if found != url_ids:
            raise HTTPException(404, "有源不存在或类型不匹配，请刷新列表")
        scope = (link.source_type == source_type, link.url_id.in_(url_ids))
        if payload.replace:
            session.execute(delete(link).where(*scope))
        existing = set(session.execute(select(link.url_id, link.group_id).where(*scope)).all())
        links = [
            {"source_type": source_type, "url_id": url_id, "group_id": group_id}
            for url_id in url_ids
            for group_id in group_ids
            if (url_id, group_id) not in existing
        ]
        if links:
            session.execute(insert(link), links)
        session.commit()
        return {"updated": len(url_ids)}


@router.patch("/{source_type}/{group_id}")
def rename_group(source_type: SourceType, group_id: int, payload: GroupNameIn) -> dict[str, str]:
    with _db(source_type)() as session:
        lock_source_groups(session)
        group = _group(session, source_type, group_id)
        name = _unique_name(session, source_type, payload.name, group_id)
        group.name = name
        session.commit()
        return {"name": name}


@router.post("/{source_type}/{group_id}/merge")
def merge_groups(source_type: SourceType, group_id: int, payload: GroupMergeIn) -> dict[str, int]:
    if group_id == payload.target_id:
        raise HTTPException(422, "请选择另一个分组")
    link = SourceGroupLink
    with _db(source_type)() as session:
        lock_source_groups(session)
        source = _group(session, source_type, group_id)
        target = _group(session, source_type, payload.target_id)
        members = select(link.url_id).where(link.group_id == target.id)
        session.execute(
            insert(link).from_select(
                ["source_type", "url_id", "group_id"],
                select(link.source_type, link.url_id, literal(target.id)).where(
                    link.group_id == source.id,
                    link.url_id.not_in(members),
                ),
            )
        )
        target.classifier_labels = sorted(
            set(target.classifier_labels) | set(source.classifier_labels)
        )
        removed = session.execute(delete(link).where(link.group_id == source.id))
        session.delete(source)
        session.commit()
        return {"updated": removed.rowcount}


@router.delete("/{source_type}/{group_id}")
def remove_group(source_type: SourceType, group_id: int) -> dict[str, int]:
    with _db(source_type)() as session:
        lock_source_groups(session)
        group = _group(session, source_type, group_id)
        removed = session.execute(
            delete(SourceGroupLink).where(SourceGroupLink.group_id == group.id)
        )
        session.delete(group)
        session.commit()
        return {"updated": removed.rowcount}
