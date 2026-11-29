"""Tests for /api/v1/merge B-side candidate merge workbench endpoints."""

from __future__ import annotations

from fastapi.testclient import TestClient

from funread.legado.reader import CandidateProbeResult
from funread_api.app import create_app
from funread_api.v1 import merge as merge_v1

BOOK_V1 = {
    "bookSourceName": "测试小说站-简版",
    "bookSourceUrl": "https://novel-merge.example.com",
    "searchUrl": "/search?q={{key}}",
    "ruleSearch": {
        "bookList": "class.item",
        "name": "tag.h3@text",
        "bookUrl": "tag.a@href",
    },
    "ruleBookInfo": {"tocUrl": "id.toc@href"},
    "ruleToc": {"chapterList": "class.chap", "chapterName": "text", "chapterUrl": "href"},
    "ruleContent": {"content": "id.content@text"},
}

BOOK_V2 = {
    **BOOK_V1,
    "bookSourceName": "测试小说站-带发现",
    "searchUrl": "/v2/search?q={{key}}",
    "ruleSearch": {
        **BOOK_V1["ruleSearch"],
        "coverUrl": "img.cover@src",
    },
    "exploreUrl": "玄幻::/xuanhuan",
    "ruleExplore": {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"},
}


def _client() -> TestClient:
    return TestClient(create_app())


def test_merge_queue_detail_race_safe_merge_lock_and_reject(monkeypatch):
    client = _client()

    # 1. 导入两个实质不同的同站书源版本
    res = client.post(
        "/api/v1/pool/import",
        json={"source_type": "book", "sources": [BOOK_V1, BOOK_V2]},
    )
    assert res.status_code == 201

    # 2. 合并队列应发现 1 个冲突站点，列出差异字段
    q = client.get("/api/v1/merge/queue", params={"source_type": "book"})
    assert q.status_code == 200
    body = q.json()
    assert body["total"] == 1
    assert body["summary"]["conflict_sites"] == 1
    item = body["items"][0]
    url_id = item["url_id"]
    assert item["candidate_count"] == 2
    assert "searchUrl" in item["diff_fields"]
    assert "exploreUrl" in item["diff_fields"]

    # 3. 站点详情返回全部候选与差异字段
    detail = client.get(f"/api/v1/merge/book/{url_id}")
    assert detail.status_code == 200
    detail_data = detail.json()
    assert len(detail_data["candidates"]) == 2
    v1_cand = next(
        c for c in detail_data["candidates"] if c["rules"]["searchUrl"] == "/search?q={{key}}"
    )
    v2_cand = next(
        c for c in detail_data["candidates"] if c["rules"]["searchUrl"] == "/v2/search?q={{key}}"
    )

    # 4. L1 候选赛马：模拟 V1 全链路通过，V2 失败
    def fake_race(candidates, source_type="book", keyword="斗破", max_workers=4):
        out = []
        for cid, raw, _ in candidates:
            if raw["searchUrl"] == "/search?q={{key}}":
                out.append(
                    (
                        cid,
                        CandidateProbeResult(
                            ok=True,
                            stage="content",
                            elapsed_ms=150,
                            summary="正文 1200 字",
                            stages_passed=4,
                        ),
                    )
                )
            else:
                out.append(
                    (
                        cid,
                        CandidateProbeResult(
                            ok=False,
                            stage="search",
                            elapsed_ms=400,
                            error="搜索返回空列表",
                            stages_passed=0,
                        ),
                    )
                )
        out.sort(key=lambda pair: (0 if pair[1].ok else 1, pair[1].elapsed_ms))
        return out

    monkeypatch.setattr(merge_v1, "race_candidate_rules", fake_race)
    race = client.post(f"/api/v1/merge/book/{url_id}/race", json={"keyword": "斗破"})
    assert race.status_code == 200
    race_data = race.json()
    assert race_data["winner_id"] == v1_cand["id"]
    assert len(race_data["results"]) == 2

    # 5. L2 安全补全合并（验证不通过时应自动阻止晋升）
    monkeypatch.setattr(
        merge_v1,
        "probe_source_rules",
        lambda raw, source_type="book", keyword="斗破": CandidateProbeResult(
            ok=False, stage="toc", elapsed_ms=90, error="目录为空", stages_passed=2
        ),
    )
    failed_merge = client.post(
        f"/api/v1/merge/book/{url_id}/safe-merge",
        json={"base_candidate_id": v1_cand["id"], "verify": True, "keyword": "斗破"},
    )
    assert failed_merge.status_code == 200
    assert failed_merge.json()["ok"] is False
    assert failed_merge.json()["promoted"] is False

    # 6. L2 安全补全合并（验证通过时晋升，并补齐 V2 的 exploreUrl 与 coverUrl，同时保留 V1 的 searchUrl）
    monkeypatch.setattr(
        merge_v1,
        "probe_source_rules",
        lambda raw, source_type="book", keyword="斗破": CandidateProbeResult(
            ok=True, stage="content", elapsed_ms=110, summary="验证通过", stages_passed=4
        ),
    )
    ok_merge = client.post(
        f"/api/v1/merge/book/{url_id}/safe-merge",
        json={"base_candidate_id": v1_cand["id"], "verify": True, "lock": True},
    )
    assert ok_merge.status_code == 200
    merged_out = ok_merge.json()
    assert merged_out["ok"] is True
    assert merged_out["promoted"] is True
    assert "exploreUrl+ruleExplore" in merged_out["filled_fields"]
    assert "ruleSearch.coverUrl" in merged_out["filled_fields"]
    assert merged_out["merged_rules"]["searchUrl"] == "/search?q={{key}}"

    # 7. 验证锁定状态生效，并支持忽略无用候选 + 回滚晋升
    after = client.get(f"/api/v1/merge/book/{url_id}").json()
    assert after["source"]["manual_locked"] is True

    rej = client.post(f"/api/v1/merge/candidates/{v2_cand['id']}/reject")
    assert rej.status_code == 200
    assert rej.json()["status"] == "rejected"

    unlock = client.patch(f"/api/v1/merge/book/{url_id}/lock", json={"locked": False})
    assert unlock.status_code == 200
    assert unlock.json()["manual_locked"] is False

    # 回滚到 V1
    rollback = client.post(
        f"/api/v1/merge/book/{url_id}/promote",
        json={"candidate_id": v1_cand["id"], "lock": True},
    )
    assert rollback.status_code == 200
    assert rollback.json()["source"]["manual_locked"] is True
