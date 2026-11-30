"""API tests for `{id}` incrementing source templates and async two-phase collection."""

from __future__ import annotations

import json
import time

from fastapi.testclient import TestClient

from funread.legado.manage.source import storage as source_storage
from funread.legado.reader.storage import iter_source_json
from funread_api.app import create_app
from funread_api.v1 import sources as sources_module


def _wait_task(client: TestClient, task_id: str, timeout: float = 5.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = client.get(f"/api/v1/sources/collect-tasks/{task_id}")
        assert resp.status_code == 200
        body = resp.json()
        if body["state"] in ("done", "error", "cancelled"):
            return body
        time.sleep(0.02)
    raise AssertionError(f"task {task_id} did not finish within {timeout}s")


def test_create_update_and_validate_incremental_template_source(monkeypatch) -> None:
    monkeypatch.setattr(sources_module, "validate_public_url", lambda _url: None)

    with TestClient(create_app()) as client:
        # 1. Explicit source_type creates immediately without blocking on range downloads
        create_resp = client.post(
            "/api/v1/sources",
            json={
                "url": "https://www.yckceo.com/yuedu/rss/json/id/{id}.json",
                "source_type": "rss",
                "increment_start": 0,
                "increment_stop": 100,
            },
        )
        assert create_resp.status_code == 201, create_resp.text
        created = create_resp.json()
        assert created["url"] == "https://www.yckceo.com/yuedu/rss/json/id/{id}.json"
        assert created["source_type"] == "rss"
        assert created["increment_start"] == 0
        assert created["increment_stop"] == 100
        assert created["increment_cursor"] is None
        source_id = created["id"]

        # 2. Duplicate returns 409
        dup_resp = client.post(
            "/api/v1/sources",
            json={
                "url": "https://www.yckceo.com/yuedu/rss/json/id/{id}.json",
                "source_type": "rss",
                "increment_start": 0,
                "increment_stop": 100,
            },
        )
        assert dup_resp.status_code == 409

        # 3. Invalid range returns 422
        bad_range = client.post(
            "/api/v1/sources",
            json={
                "url": "https://example.com/{id}.json",
                "source_type": "book",
                "increment_start": 50,
                "increment_stop": 50,
            },
        )
        assert bad_range.status_code == 422

        # 4. PATCH updates range & enabled independently
        patch_resp = client.patch(
            f"/api/v1/sources/{source_id}",
            json={"increment_start": 10, "increment_stop": 200, "enabled": False},
        )
        assert patch_resp.status_code == 200
        patched = patch_resp.json()
        assert patched["increment_start"] == 10
        assert patched["increment_stop"] == 200
        assert patched["enabled"] is False


def test_create_incremental_source_auto_detects_type(monkeypatch) -> None:
    monkeypatch.setattr(sources_module, "validate_public_url", lambda _url: None)

    def _fake_download(url: str):
        if url.endswith("/9.json"):
            return [{"bookSourceUrl": "https://book9.example", "bookSourceName": "书源9"}]
        raise json.JSONDecodeError("html", "<html></html>", 0)

    monkeypatch.setattr(sources_module, "_download", _fake_download)

    with TestClient(create_app()) as client:
        resp = client.post(
            "/api/v1/sources",
            json={
                "url": "https://www.yckceo.com/yuedu/shuyuan/json/id/{id}.json",
                "increment_start": 0,
                "increment_stop": 10,
            },
        )
        assert resp.status_code == 201, resp.text
        body = resp.json()
        assert body["source_type"] == "book"
        assert body["source_count"] == 1


def test_async_two_phase_collect_advances_stop_and_resumes_history_cursor(monkeypatch) -> None:
    monkeypatch.setattr(sources_module, "validate_public_url", lambda _url: None)

    repo = {
        0: [{"sourceUrl": "https://rss0.example", "sourceName": "R0"}],
        2: [{"sourceUrl": "https://rss2.example", "sourceName": "R2"}],
        4: [{"sourceUrl": "https://rss4.example", "sourceName": "R4"}],
        5: [{"sourceUrl": "https://rss5.example", "sourceName": "R5"}],
        7: [{"sourceUrl": "https://rss7.example", "sourceName": "R7"}],
    }

    def _fake_download_url(url: str, timeout: int = 15, **_kwargs):
        sid = int(url.rsplit("/", 1)[-1].removesuffix(".json"))
        if sid not in repo:
            raise json.JSONDecodeError("html", "<html>跳转提示</html>", 0)
        return repo[sid]

    monkeypatch.setattr(source_storage, "download_source_list_url", _fake_download_url)
    monkeypatch.setattr(source_storage, "YCKCEO_DEFAULT_INTERVAL", 0.0)

    # Mock yckceo index page so the API test exercises live-ID index discovery with zero network!
    from funread.legado.manage.source import YckceoIndexPage

    monkeypatch.setattr(
        source_storage,
        "fetch_yckceo_index_page",
        lambda _tpl, _page, **_kw: YckceoIndexPage(
            page=1, ids=(7, 5, 4, 2, 0), total_count=5, total_pages=1
        ),
    )

    with TestClient(create_app()) as client:
        create_resp = client.post(
            "/api/v1/sources",
            json={
                "url": "https://www.yckceo.com/yuedu/rss/json/id/{id}.json",
                "source_type": "rss",
                "increment_start": 0,
                "increment_stop": 5,
            },
        )
        assert create_resp.status_code == 201
        source_id = create_resp.json()["id"]

        # Run 1: index page yields live new IDs [5, 7] -> stop=8;
        #        and live history IDs [4, 2, 0], history_limit=2 -> fetches [4, 2] -> cursor=2
        start_resp = client.post(
            f"/api/v1/sources/{source_id}/collect-async",
            json={
                "mode": "incremental_and_history",
                "history_limit": 2,
                "max_new_ids": 20,
                "max_consecutive_misses": 3,
            },
        )
        assert start_resp.status_code == 202
        task_id = start_resp.json()["task_id"]
        done_body = _wait_task(client, task_id)
        assert done_body["state"] == "done", done_body
        assert "增量命中 2" in done_body["detail"]
        assert "上界 8" in done_body["detail"]

        listed = client.get("/api/v1/sources").json()["items"][0]
        assert listed["increment_stop"] == 8
        assert listed["increment_cursor"] == 2
        assert listed["source_count"] == 4  # ids 5, 7, 4, 2
        assert listed["last_success_at"] is not None

        # Verify rules actually landed in SourceRegistry (rss)
        ingested_urls = {raw["sourceUrl"] for _uid, raw in iter_source_json("rss")}
        assert {
            "https://rss2.example",
            "https://rss4.example",
            "https://rss5.example",
            "https://rss7.example",
        }.issubset(ingested_urls)

        # Run 2: resume history backfill from cursor=2 -> sweeps 1, 0 -> cursor=0
        start_resp2 = client.post(
            f"/api/v1/sources/{source_id}/collect-async",
            json={
                "mode": "history_only",
                "history_limit": 5,
            },
        )
        assert start_resp2.status_code == 202
        done_body2 = _wait_task(client, start_resp2.json()["task_id"])
        assert done_body2["state"] == "done", done_body2
        assert "历史已回刷至起点" in done_body2["detail"]

        listed2 = client.get("/api/v1/sources").json()["items"][0]
        assert listed2["increment_cursor"] == 0
        ingested_urls2 = {raw["sourceUrl"] for _uid, raw in iter_source_json("rss")}
        assert "https://rss0.example" in ingested_urls2

        # Reset cursor clears increment_cursor back to None
        reset_resp = client.post(f"/api/v1/sources/{source_id}/reset-cursor")
        assert reset_resp.status_code == 204
        listed3 = client.get("/api/v1/sources").json()["items"][0]
        assert listed3["increment_cursor"] is None


def test_collect_task_progress_404_for_unknown_task() -> None:
    with TestClient(create_app()) as client:
        resp = client.get("/api/v1/sources/collect-tasks/nonexistent-task")
        assert resp.status_code == 404


def test_async_collect_aborts_and_preserves_cursor_on_persistent_network_errors(
    monkeypatch,
) -> None:
    import requests

    monkeypatch.setattr(sources_module, "validate_public_url", lambda _url: None)

    def _always_fail(url: str, timeout: int = 30, **_kwargs):
        raise requests.ConnectionError("proxy fake-ip blocked")

    monkeypatch.setattr(source_storage, "download_source_list_url", _always_fail)
    monkeypatch.setattr(
        source_storage,
        "fetch_yckceo_index_page",
        lambda _tpl, _page, **_kw: (_ for _ in ()).throw(
            requests.ConnectionError("proxy fake-ip blocked")
        ),
    )
    # Speed up test by disabling retries/sleep inside collect_incremental_source_list
    orig_collect = source_storage.collect_incremental_source_list

    def _fast_collect(*args, **kwargs):
        kwargs["max_retries"] = 0
        kwargs["retry_backoff_base"] = 0.0
        kwargs["request_interval"] = 0.0
        kwargs["max_consecutive_errors"] = 4
        return orig_collect(*args, **kwargs)

    monkeypatch.setattr(sources_module, "collect_incremental_source_list", _fast_collect)

    with TestClient(create_app()) as client:
        create_resp = client.post(
            "/api/v1/sources",
            json={
                "url": "https://www.yckceo.com/yuedu/rsss/json/id/{id}.json",
                "source_type": "rss",
                "increment_start": 0,
                "increment_stop": 200,
            },
        )
        assert create_resp.status_code == 201
        source_id = create_resp.json()["id"]

        start_resp = client.post(
            f"/api/v1/sources/{source_id}/collect-async",
            json={"mode": "history_only", "history_limit": 50},
        )
        assert start_resp.status_code == 202
        done_body = _wait_task(client, start_resp.json()["task_id"])
        assert done_body["state"] == "error"
        assert "已保护游标" in done_body["detail"]
        assert "ConnectionError" in done_body["detail"]

        listed = client.get("/api/v1/sources").json()["items"][0]
        assert listed["increment_cursor"] is None  # cursor was NOT skipped past failures!
        assert listed["last_error"] is not None
        assert listed["consecutive_failures"] == 1
