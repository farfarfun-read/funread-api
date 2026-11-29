"""Tests for /api/v1/publish B-side static subscription snapshot endpoints."""

from __future__ import annotations

import time

from fastapi.testclient import TestClient

from funread.legado.manage.publish import PublishReport
from funread_api.app import create_app
from funread_api.v1 import publish as publish_v1

BOOK_SAMPLE = {
    "bookSourceName": "发布测试书源",
    "bookSourceUrl": "https://pub-book.example.com",
    "searchUrl": "/search?q={{key}}",
    "ruleSearch": {
        "bookList": "class.item",
        "name": "tag.h3@text",
        "bookUrl": "tag.a@href",
    },
    "ruleBookInfo": {"tocUrl": "id.toc@href"},
    "ruleToc": {"chapterList": "class.chap", "chapterName": "text", "chapterUrl": "href"},
    "ruleContent": {"content": "id.content@text"},
    "exploreUrl": "排行::/rank",
    "ruleExplore": {"bookList": "class.exp", "name": "a@text", "bookUrl": "a@href"},
}


def _client() -> TestClient:
    return TestClient(create_app())


def test_publish_preview_and_background_snapshot_task(monkeypatch):
    client = _client()

    # 导入一条书源
    assert (
        client.post(
            "/api/v1/pool/import",
            json={"source_type": "book", "sources": [BOOK_SAMPLE]},
        ).status_code
        == 201
    )

    # 未配置 GitHub 发布凭证时：preview 正常返回统计，snapshot 返回 503
    monkeypatch.setattr(publish_v1, "is_github_publish_configured", lambda: False)
    preview_resp = client.get("/api/v1/publish/preview")
    assert preview_resp.status_code == 200
    preview = preview_resp.json()
    assert preview["total_book_sources"] == 1
    assert preview["entry_url"].endswith("/dist/entry.json")
    assert "pages" in preview["mirrors"]
    assert "jsdelivr" in preview["mirrors"]
    assert "raw" in preview["mirrors"]
    bucket_map = {b["key"]: b["source_count"] for b in preview["buckets"]}
    assert bucket_map["book_all"] == 1
    assert bucket_map["book_explore"] == 1

    unconfigured = client.post("/api/v1/publish/snapshot", json={})
    assert unconfigured.status_code == 503

    # 配置可用后：mock GitHubPublisher 并验证异步发布与轮询
    monkeypatch.setattr(publish_v1, "is_github_publish_configured", lambda: True)

    class _FakePublisher:
        def publish(self, bundle, *, force=False, cleanup_legacy=False, on_progress=None):
            if on_progress:
                on_progress(1, 2, "已上传 1/2")
                on_progress(2, 2, "已上传 2/2")
            return PublishReport(
                repo="farfarfun-read/funread-cache",
                branch="master",
                dist_dir="dist",
                release_id="2026.11.29-1800",
                entry_url="https://farfarfun-read.github.io/funread-cache/dist/entry.json",
                portal_url="https://farfarfun-read.github.io/funread-cache/dist/index.html",
                total_files=len(bundle.files),
                uploaded=2,
                skipped=max(0, len(bundle.files) - 2),
                deleted=1,
                legacy_deleted=3 if cleanup_legacy else 0,
            )

    monkeypatch.setattr(publish_v1, "GitHubPublisher", _FakePublisher)

    accepted = client.post(
        "/api/v1/publish/snapshot",
        json={"force": False, "cleanup_legacy": True, "max_items_per_part": 100},
    )
    assert accepted.status_code == 202
    task_id = accepted.json()["task_id"]

    progress = None
    for _ in range(50):
        resp = client.get(f"/api/v1/publish/tasks/{task_id}")
        assert resp.status_code == 200
        progress = resp.json()
        if progress["state"] != "running":
            break
        time.sleep(0.05)

    assert progress is not None
    assert progress["state"] == "done"
    assert "版本 2026.11.29-1800" in progress["detail"]
    assert "上传 2" in progress["detail"]
    assert "清理旧目录 3" in progress["detail"]

    assert client.get("/api/v1/publish/tasks/nonexistent-id").status_code == 404
