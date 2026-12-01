"""Tests for /api/v1/merge B-side candidate merge workbench endpoints."""

from __future__ import annotations

import time

from fastapi.testclient import TestClient

from funread.legado.reader import AiMergeResult, CandidateProbeResult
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

    # 3. 站点详情返回全部候选与差异字段（共享发现页已在入库自动收敛上提至主源）
    detail = client.get(f"/api/v1/merge/book/{url_id}")
    assert detail.status_code == 200
    detail_data = detail.json()
    assert detail_data["master"] is not None
    assert "exploreUrl" in detail_data["master"]["consolidated_fields"]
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
    assert "exploreUrl" in merged_out["merged_rules"]
    assert merged_out["merged_rules"]["ruleSearch"]["coverUrl"] == "img.cover@src"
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


def test_merge_capabilities_and_ai_merge_gate(monkeypatch):
    client = _client()
    assert (
        client.post(
            "/api/v1/pool/import",
            json={"source_type": "book", "sources": [BOOK_V1, BOOK_V2]},
        ).status_code
        == 201
    )
    url_id = client.get("/api/v1/merge/queue", params={"source_type": "book"}).json()["items"][0][
        "url_id"
    ]

    # 未配置 LLM 时 capabilities 返回 False，调用 ai-merge 返回 503
    monkeypatch.setattr(merge_v1, "is_ai_merge_configured", lambda: False)
    caps_off = client.get("/api/v1/merge/capabilities")
    assert caps_off.status_code == 200
    assert caps_off.json() == {"ai_merge_enabled": False}
    unconfigured = client.post(f"/api/v1/merge/book/{url_id}/ai-merge", json={})
    assert unconfigured.status_code == 503

    # 开启后：验证门禁不通过 -> ok=False, promoted=False，不污染生效规则
    monkeypatch.setattr(merge_v1, "is_ai_merge_configured", lambda: True)
    assert client.get("/api/v1/merge/capabilities").json() == {"ai_merge_enabled": True}

    combined = {**BOOK_V1, "bookSourceName": "AI 合成版", "exploreUrl": "玄幻::/xuanhuan"}
    monkeypatch.setattr(
        merge_v1,
        "ai_merge_candidates",
        lambda *_a, **_kw: AiMergeResult(
            ok=False,
            verified=False,
            reason="尝试组合规则",
            merged_rules=combined,
            probe_stage="toc",
            probe_elapsed_ms=120,
            probe_error="目录解析为空",
        ),
    )
    gate_fail = client.post(
        f"/api/v1/merge/book/{url_id}/ai-merge", json={"verify": True, "lock": True}
    )
    assert gate_fail.status_code == 200
    gate_body = gate_fail.json()
    assert gate_body["ok"] is False
    assert gate_body["promoted"] is False
    assert gate_body["verified"] is False
    assert gate_body["probe_error"] == "目录解析为空"
    assert client.get(f"/api/v1/merge/book/{url_id}").json()["source"]["manual_locked"] is False

    # 验证门禁通过 -> 晋升并锁定
    monkeypatch.setattr(
        merge_v1,
        "ai_merge_candidates",
        lambda *_a, **_kw: AiMergeResult(
            ok=True,
            verified=True,
            reason="组合 V1 搜索与 V2 发现页",
            merged_rules=combined,
            probe_stage="content",
            probe_elapsed_ms=95,
            probe_summary="正文 800 字",
        ),
    )
    gate_ok = client.post(
        f"/api/v1/merge/book/{url_id}/ai-merge", json={"verify": True, "lock": True}
    )
    assert gate_ok.status_code == 200
    ok_body = gate_ok.json()
    assert ok_body["ok"] is True
    assert ok_body["promoted"] is True
    assert ok_body["verified"] is True
    assert ok_body["merged_candidate_id"] is not None
    after = client.get(f"/api/v1/merge/book/{url_id}").json()
    assert after["source"]["manual_locked"] is True
    assert after["source"]["name"] == "AI 合成版"


def test_auto_merge_background_batch_convergence(monkeypatch):
    client = _client()
    # 准备 2 个冲突站点：站点 1 未锁定，站点 2 人工锁定
    site2_v1 = {
        **BOOK_V1,
        "bookSourceName": "锁定站-V1",
        "bookSourceUrl": "https://locked-site.example.com",
    }
    site2_v2 = {
        **BOOK_V2,
        "bookSourceName": "锁定站-V2",
        "bookSourceUrl": "https://locked-site.example.com",
    }
    assert (
        client.post(
            "/api/v1/pool/import",
            json={"source_type": "book", "sources": [BOOK_V1, BOOK_V2, site2_v1, site2_v2]},
        ).status_code
        == 201
    )

    queue_items = client.get("/api/v1/merge/queue", params={"source_type": "book"}).json()["items"]
    assert len(queue_items) == 2
    site1_id = next(i["url_id"] for i in queue_items if i["domain"] == "novel-merge.example.com")
    site2_id = next(i["url_id"] for i in queue_items if i["domain"] == "locked-site.example.com")

    # 锁定站点 2
    assert (
        client.patch(f"/api/v1/merge/book/{site2_id}/lock", json={"locked": True}).status_code
        == 200
    )

    def fake_race(candidates, source_type="book", keyword="斗破", max_workers=4):
        out = []
        for cid, raw, _ in candidates:
            ok = raw["searchUrl"] == "/search?q={{key}}"
            out.append(
                (
                    cid,
                    CandidateProbeResult(
                        ok=ok,
                        stage="content" if ok else "search",
                        elapsed_ms=80 if ok else 300,
                        summary="正文 900 字" if ok else "",
                        error="" if ok else "搜索空",
                        stages_passed=4 if ok else 0,
                    ),
                )
            )
        out.sort(key=lambda pair: (0 if pair[1].ok else 1, pair[1].elapsed_ms))
        return out

    monkeypatch.setattr(merge_v1, "race_candidate_rules", fake_race)
    monkeypatch.setattr(
        merge_v1,
        "probe_source_rules",
        lambda raw, source_type="book", keyword="斗破": CandidateProbeResult(
            ok=True, stage="content", elapsed_ms=100, summary="L2 验收通过", stages_passed=4
        ),
    )

    accepted = client.post(
        "/api/v1/merge/auto",
        json={"source_type": "book", "limit": 10, "reject_failed": True, "lock_winners": False},
    )
    assert accepted.status_code == 202
    acc_body = accepted.json()
    assert acc_body["queued"] == 2
    task_id = acc_body["task_id"]

    # 轮询直到任务完成
    progress = None
    for _ in range(50):
        resp = client.get(f"/api/v1/merge/auto/{task_id}")
        assert resp.status_code == 200
        progress = resp.json()
        if progress["state"] != "running":
            break
        time.sleep(0.05)

    assert progress is not None
    assert progress["state"] == "done"
    assert progress["total"] == 2
    assert progress["done"] == 2
    assert progress["failed"] == 0
    assert "L1 晋升 1" in progress["detail"]
    assert "跳过锁定 1" in progress["detail"]

    # 站点 1 的失败候选应已被自动忽略，仅留生效版本且已自动带主源发现页
    site1_detail = client.get(f"/api/v1/merge/book/{site1_id}").json()
    rejected = [c for c in site1_detail["candidates"] if c["status"] == "rejected"]
    assert len(rejected) >= 1
    active = next(c for c in site1_detail["candidates"] if c["is_active"])
    assert "/xuanhuan" in str(active["rules"].get("exploreUrl") or "")

    # 站点 2 保持锁定未被动过
    site2_detail = client.get(f"/api/v1/merge/book/{site2_id}").json()
    assert site2_detail["source"]["manual_locked"] is True
    assert not any(c["origin_label"].startswith("auto:") for c in site2_detail["candidates"])


def test_merge_lightweight_detail_and_lazy_candidate_rules():
    client = _client()
    assert (
        client.post(
            "/api/v1/pool/import",
            json={"source_type": "book", "sources": [BOOK_V1, BOOK_V2]},
        ).status_code
        == 201
    )
    url_id = client.get("/api/v1/merge/queue", params={"source_type": "book"}).json()["items"][0][
        "url_id"
    ]

    # include_rules=false 时不下发完整 rules，只返回截断预览和字节体积
    light = client.get(f"/api/v1/merge/book/{url_id}", params={"include_rules": False})
    assert light.status_code == 200
    body = light.json()
    assert "searchUrl" in body["diff_fields"]
    assert body["master"] is not None
    assert "exploreUrl" in body["master"]["consolidated_fields"]
    assert len(body["candidates"]) == 2
    for cand in body["candidates"]:
        assert cand["rules"] == {}
        assert cand["rules_bytes"] > 0
        assert "searchUrl" in cand["field_previews"]

    # 点击「查看 JSON」时按需懒加载单条候选完整规则
    cid = body["candidates"][0]["id"]
    rules_resp = client.get(f"/api/v1/merge/candidates/{cid}/rules")
    assert rules_resp.status_code == 200
    rules_body = rules_resp.json()
    assert rules_body["id"] == cid
    assert rules_body["rules"]["bookSourceUrl"] == "https://novel-merge.example.com"
    assert rules_body["rules_bytes"] > 0

    assert client.get("/api/v1/merge/candidates/999999999/rules").status_code == 404


def test_merge_field_consolidation_master_overlay_and_batch():
    client = _client()
    v1 = {
        **BOOK_V1,
        "bookSourceName": "✨ 测试站 [by.张三]",
        "exploreUrl": "玄幻::/xuanhuan",
        "ruleExplore": {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"},
    }
    v2 = {
        **BOOK_V2,
        "bookSourceName": "🍅 测试站 #2",
        "exploreUrl": "[{'title':'玄幻','url':'/xuanhuan'},{'title':'仙侠','url':'/xianxia'}]",
    }
    assert (
        client.post(
            "/api/v1/pool/import",
            json={"source_type": "book", "sources": [v1, v2]},
        ).status_code
        == 201
    )
    url_id = client.get("/api/v1/merge/queue", params={"source_type": "book"}).json()["items"][0][
        "url_id"
    ]

    # 单站逐字段抽取合并：生成站点主源，exploreUrl 统一转 JSON 数组并置空副源
    cons = client.post(f"/api/v1/merge/book/{url_id}/consolidate", json={"dry_run": False})
    assert cons.status_code == 200
    c_body = cons.json()
    assert c_body["master_name"] == "测试站"
    assert c_body["explore_items"] == 2
    assert "exploreUrl" in c_body["master_fields"]

    # 轻量详情应返回 master 摘要与 is_delta=True 副源
    detail = client.get(f"/api/v1/merge/book/{url_id}", params={"include_rules": False}).json()
    assert detail["master"] is not None
    assert "exploreUrl" in detail["master"]["consolidated_fields"]
    active = [c for c in detail["candidates"] if c["status"] not in ("rejected", "merged")]
    assert len(active) == 2
    assert all(c["is_delta"] is True for c in active)

    # 懒加载主源完整 JSON 与单副源拼装后的完整 JSON（副源虽置空了 exploreUrl，但拼装后自动从主源补齐！）
    m_rules = client.get(f"/api/v1/merge/book/{url_id}/master/rules")
    assert m_rules.status_code == 200
    assert m_rules.json()["master_json"]["bookSourceName"] == "测试站"

    sub_rules = client.get(f"/api/v1/merge/candidates/{active[0]['id']}/rules").json()
    assert sub_rules["is_delta"] is True
    assert "exploreUrl" not in sub_rules["delta_rules"]
    assert "exploreUrl" in sub_rules["rules"]
    assert sub_rules["rules"]["bookSourceName"] == "测试站"

    # 晋升任意增量副源时自动从主源补齐 exploreUrl 写入生效池
    prom = client.post(
        f"/api/v1/merge/book/{url_id}/promote",
        params={"include_rules": True},
        json={"candidate_id": active[1]["id"], "lock": False},
    )
    assert prom.status_code == 200

    # 批量后台字段收敛接口
    batch = client.post(
        "/api/v1/merge/consolidate/batch",
        json={"source_type": "book", "limit": 10, "dry_run": True},
    )
    assert batch.status_code == 202
    task_id = batch.json()["task_id"]
    prog = None
    for _ in range(50):
        resp = client.get(f"/api/v1/merge/consolidate/{task_id}")
        assert resp.status_code == 200
        prog = resp.json()
        if prog["state"] != "running":
            break
        time.sleep(0.05)
    assert prog is not None and prog["state"] == "done"
