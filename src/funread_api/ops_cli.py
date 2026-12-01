"""B 端运维批处理 CLI 命令组（供本地定时任务与 GitHub Actions 调度调用）。

所有命令统一支持 ``--config PATH`` 注册配置文件（``.toml`` / ``.json`` / ``.env``），
并支持 ``--summary-md PATH`` 把简洁 Markdown 汇总追加写入 GitHub Actions ``$GITHUB_STEP_SUMMARY``。
"""

from __future__ import annotations

import json
import sys
import time
from collections.abc import Callable
from dataclasses import asdict
from pathlib import Path
from typing import Annotated, Any

import typer
from sqlalchemy import select

from funread.legado.manage.publish import (
    GitHubPublisher,
    build_publish_snapshot,
    is_github_publish_configured,
    preview_publish_snapshot,
)
from funread.legado.manage.source.storage import (
    SourceListRecord,
    collect_incremental_source_list,
    count_source_payloads,
    fetch_source_list_data,
    is_incremental_source,
    utcnow,
)
from funread.legado.manage.source.storage import (
    get_session_factory as get_source_session_factory,
)
from funread.legado.reader import (
    SourceRegistry,
    consolidate_site_candidates,
    patrol_conflict_sites,
    patrol_source_pool,
    query_merge_queue,
    summarize_merge_queue,
    summarize_source_prefs,
)

ConfigOption = Annotated[
    str | None,
    typer.Option(
        "--config",
        metavar="PATH",
        help="配置文件路径（.toml/.json/.env），留空走默认配置链。",
    ),
]
SummaryMdOption = Annotated[
    str | None,
    typer.Option(
        "--summary-md",
        metavar="PATH",
        help="可选：将 Markdown 汇总报告追加写入该文件（适合 $GITHUB_STEP_SUMMARY）。",
    ),
]


def _append_summary(path: str | None, markdown: str) -> None:
    if not path or not markdown.strip():
        return
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a", encoding="utf-8") as fh:
        fh.write(markdown.rstrip() + "\n\n")


def _parse_source_types(source_type: str) -> tuple[str, ...]:
    st = (source_type or "all").strip().lower()
    if st == "all":
        return ("book", "rss")
    if st in ("book", "rss"):
        return (st,)
    raise typer.BadParameter("source-type 只能是 book / rss / all")


def _render_stats_markdown(stats_data: dict[str, Any]) -> str:
    lines = [
        "### 📊 源池健康度总览",
        "",
        "| 类型 | 总源数 | 启用 | 实测通过 | 最近失败(启用) | 连续失败 | 人工锁定 | 冲突站点 | 待审候选 |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for st, item in stats_data.items():
        pool = item["pool"]
        merge = item["merge"]
        lines.append(
            f"| `{st}` | {pool['total']} | {pool['enabled']} | "
            f"**{pool['proven']}** | {pool['last_test_failed_enabled']} | {pool['failing']} | "
            f"{merge['locked_sites']} | {merge['conflict_sites']} | {merge['pending_candidates']} |"
        )
    return "\n".join(lines)


def _format_mb(num_bytes: int) -> str:
    return f"{num_bytes / 1048576:.2f} MB"


def register_ops_commands(
    app: typer.Typer,
    register_config: Callable[[str | None], Path],
) -> None:
    """将 collect / consolidate / patrol / publish / stats 挂载到根 CLI。"""

    def _prepare_config(config: str | None) -> None:
        cfg_path = register_config(config)
        if config is not None and not cfg_path.exists():
            print(f"error: config file not found: {cfg_path}", file=sys.stderr)
            raise typer.Exit(1)

    @app.command("stats")
    def stats_cmd(
        source_type: Annotated[
            str, typer.Option("--source-type", help="源类型：book / rss / all")
        ] = "all",
        output_format: Annotated[
            str, typer.Option("--format", help="输出格式：json / markdown")
        ] = "json",
        config: ConfigOption = None,
        summary_md: SummaryMdOption = None,
    ) -> None:
        """输出当前源池健康漏斗与合并冲突队列统计。"""
        _prepare_config(config)
        types = _parse_source_types(source_type)
        out: dict[str, Any] = {}
        for st in types:
            pool_s = summarize_source_prefs(st)
            merge_s = summarize_merge_queue(st)
            out[st] = {
                "pool": {
                    "total": int(pool_s.get("total", 0)),
                    "enabled": int(pool_s.get("enabled", 0)),
                    "proven": int(pool_s.get("proven", 0)),
                    "last_test_failed_enabled": int(pool_s.get("last_test_failed_enabled", 0)),
                    "failing": int(pool_s.get("failing", 0)),
                    "complete": int(pool_s.get("complete", 0)),
                    "has_explore": int(pool_s.get("has_explore", 0)),
                },
                "merge": {
                    "total_sites": int(merge_s.get("total_sites", 0)),
                    "conflict_sites": int(merge_s.get("conflict_sites", 0)),
                    "pending_candidates": int(merge_s.get("pending_candidates", 0)),
                    "locked_sites": int(merge_s.get("locked_sites", 0)),
                },
            }

        md = _render_stats_markdown(out)
        _append_summary(summary_md, md)
        if output_format.strip().lower() == "markdown":
            print(md)
        else:
            print(json.dumps(out, ensure_ascii=False, indent=2))

    @app.command("collect")
    def collect_cmd(
        source_type: Annotated[
            str, typer.Option("--source-type", help="采集源类型：book / rss / all")
        ] = "all",
        source_id: Annotated[
            int | None, typer.Option("--source-id", help="仅采集指定 ID 的采集源")
        ] = None,
        incremental_mode: Annotated[
            str,
            typer.Option(
                "--mode",
                help="{id} 增量源采集模式：incremental(追新) / history(回刷历史) / both",
            ),
        ] = "incremental",
        max_new_ids: Annotated[
            int, typer.Option("--max-new-ids", help="单源增量追新最多探测的新 ID 数")
        ] = 200,
        history_limit: Annotated[
            int, typer.Option("--history-limit", help="单源历史回刷最多探测的 ID 数")
        ] = 50,
        max_consecutive_misses: Annotated[
            int, typer.Option("--max-misses", help="追新阶段连续空号熔断阈值")
        ] = 20,
        config: ConfigOption = None,
        summary_md: SummaryMdOption = None,
    ) -> None:
        """批量采集已启用的采集源并入库（入库自动执行主源增量收敛）。"""
        _prepare_config(config)
        types = _parse_source_types(source_type)
        t0 = time.monotonic()
        session_factory = get_source_session_factory()

        with session_factory() as session:
            stmt = select(SourceListRecord).order_by(SourceListRecord.id.asc())
            if source_id is not None:
                stmt = stmt.where(SourceListRecord.id == int(source_id))
            else:
                stmt = stmt.where(
                    SourceListRecord.enabled.is_(True),
                    SourceListRecord.source_type.in_(types),
                )
            records = list(session.execute(stmt).scalars().all())

        results: list[dict[str, Any]] = []
        ok_count = 0
        fail_count = 0
        total_items = 0

        for rec in records:
            rec_id = int(rec.id)
            st = str(rec.source_type)
            origin = f"collect:{rec_id}"
            registry = SourceRegistry(source_type=st)
            item_t0 = time.monotonic()

            if is_incremental_source(rec):
                snapshot = SourceListRecord(
                    id=rec.id,
                    url=rec.url,
                    source_type=rec.source_type,
                    source_count=rec.source_count,
                    increment_start=rec.increment_start,
                    increment_stop=rec.increment_stop,
                    increment_cursor=rec.increment_cursor,
                )
                persisted = 0

                def _on_batch(
                    batch: list[object],
                    new_stop: int,
                    new_cursor: int | None,
                    *,
                    _reg: SourceRegistry = registry,
                    _origin: str = origin,
                    _rid: int = rec_id,
                ) -> None:
                    nonlocal persisted
                    batch_items = count_source_payloads(batch) if batch else 0
                    if batch:
                        _reg.ingest(batch, origin_label=_origin)
                    now_b = utcnow()
                    with session_factory() as s:
                        db_rec = s.get(SourceListRecord, _rid)
                        if db_rec is not None:
                            db_rec.increment_stop = new_stop
                            db_rec.increment_cursor = new_cursor
                            db_rec.last_queried_at = now_b
                            if batch_items > 0:
                                db_rec.source_count = max(0, db_rec.source_count) + batch_items
                                db_rec.last_success_at = now_b
                                persisted += batch_items
                            s.commit()

                try:
                    inc_res = collect_incremental_source_list(
                        snapshot,
                        mode=incremental_mode,
                        history_limit=history_limit,
                        max_new_ids=max_new_ids,
                        max_consecutive_misses=max_consecutive_misses,
                        on_batch=_on_batch,
                    )
                    now = utcnow()
                    remaining_items = max(0, inc_res.total_items - persisted)
                    first_err = (
                        inc_res.sample_errors[0] if inc_res.sample_errors else "未知网络或源站异常"
                    )
                    with session_factory() as s:
                        db_rec = s.get(SourceListRecord, rec_id)
                        if db_rec is not None:
                            db_rec.increment_stop = inc_res.new_stop
                            db_rec.increment_cursor = inc_res.new_cursor
                            db_rec.last_queried_at = now
                            if remaining_items > 0:
                                db_rec.source_count = max(0, db_rec.source_count) + remaining_items
                            if inc_res.aborted_by_errors:
                                db_rec.consecutive_failures += 1
                                db_rec.last_error = (
                                    f"连续请求异常中止（共 {inc_res.total_errors} 次）：{first_err}"
                                )[:2048]
                            elif inc_res.total_errors > 0:
                                db_rec.last_success_at = now
                                db_rec.consecutive_failures = 0
                                db_rec.last_error = (
                                    f"本次采集有 {inc_res.total_errors} 次请求异常（游标已保护）："
                                    f"{first_err}"
                                )[:2048]
                            else:
                                db_rec.last_success_at = now
                                db_rec.consecutive_failures = 0
                                db_rec.last_error = None
                            s.commit()
                    item_ok = not inc_res.aborted_by_errors
                    if item_ok:
                        ok_count += 1
                    else:
                        fail_count += 1
                    final_items = max(persisted, inc_res.total_items)
                    total_items += final_items
                    results.append(
                        {
                            "source_id": rec_id,
                            "source_type": st,
                            "incremental": True,
                            "ok": item_ok,
                            "items": final_items,
                            "probed_ids": inc_res.new_probed + inc_res.history_probed,
                            "hits": inc_res.total_hits,
                            "errors": inc_res.total_errors,
                            "new_stop": inc_res.new_stop,
                            "elapsed_s": round(time.monotonic() - item_t0, 2),
                        }
                    )
                except Exception as exc:
                    fail_count += 1
                    with session_factory() as s:
                        db_rec = s.get(SourceListRecord, rec_id)
                        if db_rec is not None:
                            db_rec.last_queried_at = utcnow()
                            db_rec.consecutive_failures += 1
                            db_rec.last_error = str(exc)[:2048]
                            s.commit()
                    results.append(
                        {
                            "source_id": rec_id,
                            "source_type": st,
                            "incremental": True,
                            "ok": False,
                            "error": str(exc)[:300],
                            "elapsed_s": round(time.monotonic() - item_t0, 2),
                        }
                    )
                continue

            # 普通单 URL 采集源
            try:
                payloads = fetch_source_list_data(rec)
                registry.ingest(payloads, origin_label=origin)
                cnt = count_source_payloads(payloads)
                now = utcnow()
                with session_factory() as s:
                    db_rec = s.get(SourceListRecord, rec_id)
                    if db_rec is not None:
                        db_rec.last_queried_at = now
                        db_rec.last_success_at = now
                        db_rec.source_count = cnt
                        db_rec.consecutive_failures = 0
                        db_rec.last_error = None
                        s.commit()
                ok_count += 1
                total_items += cnt
                results.append(
                    {
                        "source_id": rec_id,
                        "source_type": st,
                        "incremental": False,
                        "ok": True,
                        "items": cnt,
                        "elapsed_s": round(time.monotonic() - item_t0, 2),
                    }
                )
            except Exception as exc:
                fail_count += 1
                with session_factory() as s:
                    db_rec = s.get(SourceListRecord, rec_id)
                    if db_rec is not None:
                        db_rec.last_queried_at = utcnow()
                        db_rec.consecutive_failures += 1
                        db_rec.last_error = str(exc)[:2048]
                        s.commit()
                results.append(
                    {
                        "source_id": rec_id,
                        "source_type": st,
                        "incremental": False,
                        "ok": False,
                        "error": str(exc)[:300],
                        "elapsed_s": round(time.monotonic() - item_t0, 2),
                    }
                )

        summary = {
            "total_sources": len(records),
            "ok": ok_count,
            "failed": fail_count,
            "ingested_items": total_items,
            "elapsed_s": round(time.monotonic() - t0, 2),
            "results": results,
        }
        md = (
            "### 📥 采集入库汇总\n\n"
            f"- 采集源数：**{len(records)}**（成功 **{ok_count}** / 失败 **{fail_count}**）\n"
            f"- 入库规则条数：**{total_items}**\n"
            f"- 耗时：**{summary['elapsed_s']}s**"
        )
        _append_summary(summary_md, md)
        print(json.dumps(summary, ensure_ascii=False, indent=2))

    @app.command("consolidate")
    def consolidate_cmd(
        source_type: Annotated[
            str, typer.Option("--source-type", help="源类型：book / rss / all")
        ] = "all",
        limit: Annotated[int, typer.Option("--limit", help="每种类型最多处理的冲突站数量")] = 500,
        dry_run: Annotated[bool, typer.Option("--dry-run", help="仅预演不写库")] = False,
        config: ConfigOption = None,
        summary_md: SummaryMdOption = None,
    ) -> None:
        """批量对冲突站点执行主源字段抽取与冗余副源淘汰（纯本地、零网络）。"""
        _prepare_config(config)
        types = _parse_source_types(source_type)
        t0 = time.monotonic()
        summary: dict[str, Any] = {}
        md_lines = [
            "### 🧩 主源字段收敛汇总",
            "",
            "| 类型 | 处理站点 | 彻底消解 | 淘汰副源 | 节省空间 | 异常 |",
            "| :--- | ---: | ---: | ---: | ---: | ---: |",
        ]

        for st in types:
            items, _ = query_merge_queue(
                source_type=st,
                only_conflicts=True,
                limit=max(1, int(limit)),
                offset=0,
            )
            processed = 0
            resolved = 0
            eliminated = 0
            saved_bytes = 0
            errors = 0
            for it in items:
                uid = int(it["url_id"])
                try:
                    res = consolidate_site_candidates(
                        st, uid, dry_run=dry_run, apply_to_active=True
                    )
                    processed += 1
                    if res.after_candidates <= 1:
                        resolved += 1
                    eliminated += res.eliminated_count
                    saved_bytes += res.saved_bytes
                except Exception as exc:
                    errors += 1
                    print(f"warn: consolidate {st}/{uid} failed: {exc}", file=sys.stderr)

            summary[st] = {
                "processed": processed,
                "resolved": resolved,
                "eliminated": eliminated,
                "saved_bytes": saved_bytes,
                "errors": errors,
                "dry_run": dry_run,
            }
            md_lines.append(
                f"| `{st}` | {processed} | **{resolved}** | {eliminated} | "
                f"{_format_mb(saved_bytes)} | {errors} |"
            )

        summary["elapsed_s"] = round(time.monotonic() - t0, 2)
        _append_summary(summary_md, "\n".join(md_lines))
        print(json.dumps(summary, ensure_ascii=False, indent=2))

    @app.command("patrol")
    def patrol_cmd(
        mode: Annotated[
            str,
            typer.Option("--mode", help="巡检模式：pool(源池测活) / conflicts(冲突站赛马) / all"),
        ] = "pool",
        source_type: Annotated[
            str,
            typer.Option("--source-type", help="源类型：book / rss / all"),
        ] = "book",
        limit: Annotated[int, typer.Option("--limit", help="单轮最多处理的源或冲突站数量")] = 100,
        workers: Annotated[int, typer.Option("--workers", help="并发线程数")] = 12,
        keyword: Annotated[str, typer.Option("--keyword", help="书源探测关键词")] = "斗破",
        domain_cooldown: Annotated[
            float, typer.Option("--domain-cooldown", help="同域名探测最小间隔（秒）")
        ] = 3.0,
        include_tested: Annotated[
            bool,
            typer.Option("--include-tested", help="pool 模式下复巡最久未测源（默认仅测未测源）"),
        ] = False,
        disable_after: Annotated[
            int | None,
            typer.Option("--disable-after", help="连续失败达到 N 次且从未成功时自动停用"),
        ] = None,
        keep_failed: Annotated[
            bool,
            typer.Option(
                "--keep-failed", help="conflicts 模式下保留失败候选（默认自动标记 rejected）"
            ),
        ] = False,
        lock_winners: Annotated[
            bool,
            typer.Option("--lock-winners", help="conflicts 模式下晋升胜者后自动加锁"),
        ] = False,
        config: ConfigOption = None,
        summary_md: SummaryMdOption = None,
    ) -> None:
        """run independent concurrent source-pool patrol and conflict L1 racing"""
        _prepare_config(config)
        types = _parse_source_types(source_type)
        summary: dict[str, dict[str, Any]] = {}
        md_sections: list[str] = []

        for st in types:
            st_out: dict[str, Any] = {}
            if mode in ("pool", "all"):
                rep = patrol_source_pool(
                    st,
                    limit=limit,
                    workers=workers,
                    untested_only=not include_tested,
                    keyword=keyword,
                    domain_cooldown_s=domain_cooldown,
                    disable_after_failures=disable_after,
                )
                st_out["pool"] = asdict(rep)
                md_sections.append(
                    f"- **`{st}` 源池测活**：探测 **{rep.probed}** · 通过 **{rep.passed}** · "
                    f"失败 {rep.failed} · 自动停用 {rep.disabled}（{rep.elapsed_s}s）"
                )
            if mode in ("conflicts", "all"):
                crep = patrol_conflict_sites(
                    st,
                    limit=limit,
                    workers=min(workers, 6),
                    keyword=keyword,
                    reject_failed=not keep_failed,
                    lock_winners=lock_winners,
                )
                st_out["conflicts"] = asdict(crep)
                md_sections.append(
                    f"- **`{st}` 冲突站赛马**：处理 **{crep.sites_processed}** 站 · "
                    f"L1 胜出消解 **{crep.resolved_l1}** · 未解决 {crep.unresolved} · "
                    f"跳过锁定 {crep.skipped_locked} · 淘汰候选 {crep.rejected_candidates}（{crep.elapsed_s}s）"
                )
            summary[st] = st_out

        if md_sections:
            _append_summary(summary_md, "### 🏁 并发巡检 / 赛马汇总\n\n" + "\n".join(md_sections))
        print(json.dumps(summary, ensure_ascii=False, indent=2))

    @app.command("publish")
    def publish_cmd(
        max_items_per_part: Annotated[
            int, typer.Option("--max-items-per-part", min=20, max=2000, help="单片最大条数")
        ] = 1000,
        exclude_failed: Annotated[
            bool,
            typer.Option(
                "--exclude-failed/--include-failed",
                help="默认剔除实测失败死源（人工锁定源保留）",
            ),
        ] = True,
        force: Annotated[
            bool, typer.Option("--force", help="忽略 SHA256 增量对比，强制全量覆盖推送")
        ] = False,
        cleanup_legacy: Annotated[
            bool, typer.Option("--cleanup-legacy", help="同步清理远端历史旧目录（funread/）")
        ] = False,
        preview_only: Annotated[
            bool, typer.Option("--preview-only", help="仅预览分桶与分片体积，不推送到 GitHub")
        ] = False,
        config: ConfigOption = None,
        summary_md: SummaryMdOption = None,
    ) -> None:
        """构建静态分片快照并增量发布到 GitHub（farfarfun-read/funread-cache）。"""
        _prepare_config(config)
        t0 = time.monotonic()

        if preview_only:
            prev = preview_publish_snapshot(
                max_items_per_part=max_items_per_part,
                exclude_failed=exclude_failed,
            )
            out = {
                "preview_only": True,
                "repo": prev.repo,
                "branch": prev.branch,
                "entry_url": prev.entry_url,
                "github_configured": prev.github_configured,
                "total_book_sources": prev.total_book_sources,
                "total_rss_sources": prev.total_rss_sources,
                "buckets": [asdict(b) for b in prev.buckets],
                "elapsed_s": round(time.monotonic() - t0, 2),
            }
            lines = [
                "### 🚀 发布中心预览（未推送）",
                "",
                "| 分桶 | 源数 | 分片数 | 总大小 |",
                "| :--- | ---: | ---: | ---: |",
            ]
            for b in prev.buckets:
                lines.append(
                    f"| `{b.key}` | {b.source_count} | {b.part_count} | {_format_mb(b.total_bytes)} |"
                )
            _append_summary(summary_md, "\n".join(lines))
            print(json.dumps(out, ensure_ascii=False, indent=2))
            return

        if not is_github_publish_configured():
            print(
                "error: 尚未检测到 GitHub 发布凭证（需安装 funread[publish] 并在 config.toml [publish] 配置 github_token）",
                file=sys.stderr,
            )
            raise typer.Exit(1)

        bundle = build_publish_snapshot(
            max_items_per_part=max_items_per_part,
            exclude_failed=exclude_failed,
        )
        report = GitHubPublisher().publish(
            bundle,
            force=force,
            cleanup_legacy=cleanup_legacy,
        )
        out = {
            "preview_only": False,
            "release_id": report.release_id,
            "uploaded": report.uploaded,
            "skipped": report.skipped,
            "deleted": report.deleted,
            "legacy_deleted": report.legacy_deleted,
            "commit_sha": report.commit_sha,
            "elapsed_s": round(time.monotonic() - t0, 2),
        }
        md = (
            "### 🚀 静态快照发布完成\n\n"
            f"- 版本：`{report.release_id}`\n"
            f"- 变更：上传 **{report.uploaded}** · 跳过 {report.skipped} · 清理过期 {report.deleted}"
            + (f" · 清理旧目录 {report.legacy_deleted}" if report.legacy_deleted else "")
            + f"\n- Commit：`{report.commit_sha or '-'}`（耗时 {out['elapsed_s']}s）"
        )
        _append_summary(summary_md, md)
        print(json.dumps(out, ensure_ascii=False, indent=2))


__all__ = ["register_ops_commands"]
