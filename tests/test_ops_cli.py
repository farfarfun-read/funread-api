"""Tests for funread-api ops CLI commands (collect, consolidate, patrol, publish, stats)."""

from __future__ import annotations

import json
from pathlib import Path

from funread.base import config as shared_config
from funread.legado.manage.source.storage import (
    IncrementalCollectResult,
    SourceListRecord,
)
from funread.legado.manage.source.storage import (
    get_session_factory as get_source_session_factory,
)
from funread.legado.reader import CandidateProbeResult, patrol
from funread_api import ops_cli
from funread_api.cli import main


def _write_config(tmp_path: Path) -> tuple[Path, str]:
    db_path = tmp_path / "ops-cli.db"
    db_url = f"sqlite:///{db_path}"
    cfg = tmp_path / "ops.toml"
    cfg.write_text(f'[database]\nurl = "{db_url}"\n', encoding="utf-8")
    return cfg, db_url


def _sample_book(name: str, search_url: str = "/search?q={{key}}") -> dict:
    return {
        "bookSourceName": name,
        "bookSourceUrl": "https://ops-demo.example.com",
        "searchUrl": search_url,
        "ruleSearch": {"bookList": ".item", "name": "h3@text", "bookUrl": "a@href"},
        "ruleBookInfo": {"tocUrl": "#toc@href"},
        "ruleToc": {"chapterList": ".chap", "chapterName": "a@text", "chapterUrl": "a@href"},
        "ruleContent": {"content": "#content@text"},
    }


def test_ops_cli_stats_collect_consolidate_patrol_and_publish_preview(
    tmp_path: Path, monkeypatch, capsys
):
    shared_config.clear_overrides()
    cfg, db_url = _write_config(tmp_path)
    summary_md = tmp_path / "summary.md"

    # 1. Seed 1 enabled source list and mock fetch_source_list_data
    with get_source_session_factory(db_url)() as session:
        session.add(
            SourceListRecord(
                url="https://feed.example.com/books.json",
                source_type="book",
                enabled=True,
                source_count=0,
            )
        )
        session.commit()

    monkeypatch.setattr(
        ops_cli,
        "fetch_source_list_data",
        lambda _rec: [
            _sample_book("✨ 演示站 [by.张三]", "/search?q={{key}}"),
            _sample_book("演示站 #2", "/v2/search?q={{key}}"),
        ],
    )

    rc = main(
        ["collect", "--source-type", "book", "--config", str(cfg), "--summary-md", str(summary_md)]
    )
    assert rc == 0
    collect_out = json.loads(capsys.readouterr().out)
    assert collect_out["total_sources"] == 1
    assert collect_out["ok"] == 1
    assert collect_out["ingested_items"] == 2

    # 2. stats (json & markdown)
    rc = main(
        ["stats", "--source-type", "book", "--config", str(cfg), "--summary-md", str(summary_md)]
    )
    assert rc == 0
    stats_out = json.loads(capsys.readouterr().out)
    assert stats_out["book"]["pool"]["total"] == 1
    assert stats_out["book"]["merge"]["conflict_sites"] == 1

    # 3. consolidate --dry-run
    rc = main(
        [
            "consolidate",
            "--source-type",
            "book",
            "--limit",
            "10",
            "--dry-run",
            "--config",
            str(cfg),
            "--summary-md",
            str(summary_md),
        ]
    )
    assert rc == 0
    cons_out = json.loads(capsys.readouterr().out)
    assert cons_out["book"]["processed"] == 1
    assert cons_out["book"]["dry_run"] is True

    # 4. patrol --mode all (mock probe + race)
    monkeypatch.setattr(
        patrol,
        "probe_source_rules",
        lambda raw, source_type="book", keyword="斗破": CandidateProbeResult(
            ok=True, stage="content", elapsed_ms=70, summary="ok", stages_passed=4
        ),
    )
    monkeypatch.setattr(
        patrol,
        "race_candidate_rules",
        lambda cands, source_type="book", keyword="斗破", max_workers=4: [
            (
                cid,
                CandidateProbeResult(
                    ok=(raw.get("searchUrl") == "/search?q={{key}}"),
                    stage="content" if raw.get("searchUrl") == "/search?q={{key}}" else "search",
                    elapsed_ms=60 if raw.get("searchUrl") == "/search?q={{key}}" else 300,
                    summary="ok" if raw.get("searchUrl") == "/search?q={{key}}" else "",
                    error="" if raw.get("searchUrl") == "/search?q={{key}}" else "empty",
                    stages_passed=4 if raw.get("searchUrl") == "/search?q={{key}}" else 0,
                ),
            )
            for cid, raw, _ in cands
        ],
    )
    rc = main(
        [
            "patrol",
            "--mode",
            "all",
            "--source-type",
            "book",
            "--limit",
            "10",
            "--workers",
            "2",
            "--domain-cooldown",
            "0",
            "--config",
            str(cfg),
            "--summary-md",
            str(summary_md),
        ]
    )
    assert rc == 0
    patrol_out = json.loads(capsys.readouterr().out)
    assert patrol_out["book"]["pool"]["passed"] == 1
    assert patrol_out["book"]["conflicts"]["resolved_l1"] == 1

    # 5. publish --preview-only
    rc = main(
        [
            "publish",
            "--preview-only",
            "--max-items-per-part",
            "1000",
            "--config",
            str(cfg),
            "--summary-md",
            str(summary_md),
        ]
    )
    assert rc == 0
    pub_out = json.loads(capsys.readouterr().out)
    assert pub_out["preview_only"] is True
    assert pub_out["total_book_sources"] == 1
    book_all = next(b for b in pub_out["buckets"] if b["key"] == "book_all")
    assert book_all["source_count"] == 1

    # Markdown summary file received all 5 sections cleanly
    md_text = summary_md.read_text(encoding="utf-8")
    assert "采集入库汇总" in md_text
    assert "源池健康度总览" in md_text
    assert "主源字段收敛汇总" in md_text
    assert "并发巡检 / 赛马汇总" in md_text
    assert "发布中心预览" in md_text


def test_ops_cli_collect_incremental_source(tmp_path: Path, monkeypatch, capsys):
    shared_config.clear_overrides()
    cfg, db_url = _write_config(tmp_path)

    with get_source_session_factory(db_url)() as session:
        session.add(
            SourceListRecord(
                url="https://feed.example.com/item/{id}.json",
                source_type="book",
                enabled=True,
                source_count=0,
                increment_start=1,
                increment_stop=10,
                increment_cursor=10,
            )
        )
        session.commit()

    def _fake_inc(snapshot, *, on_batch=None, **_kwargs):
        batch = [_sample_book("增量测试站")]
        if on_batch is not None:
            on_batch(batch, 12, 10)
        return IncrementalCollectResult(
            new_probed=2,
            new_hits=1,
            new_items=1,
            history_probed=0,
            history_hits=0,
            history_items=0,
            original_stop=10,
            new_stop=12,
            new_cursor=10,
            history_done=False,
        )

    monkeypatch.setattr(ops_cli, "collect_incremental_source_list", _fake_inc)

    rc = main(["collect", "--source-type", "book", "--config", str(cfg)])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] == 1
    assert out["failed"] == 0
    assert out["ingested_items"] == 1
    assert out["results"][0]["new_stop"] == 12
    assert out["results"][0]["probed_ids"] == 2
