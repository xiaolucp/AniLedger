# 处理报告生成
import json
from datetime import datetime, timezone
from pathlib import Path

from loguru import logger
from rich.console import Console
from rich.table import Table
from sqlalchemy import text
from sqlalchemy.orm import Session

from pipeline.config import Config


def _build_match_block(session: Session, where: str = "") -> dict:
    # rank=1 只看最佳候选，避免多候选重复计数
    base = "rank = 1" if not where else f"rank = 1 AND {where}"
    rows = session.execute(
        text(f"SELECT match_status, COUNT(*) FROM anime_matches WHERE {base} GROUP BY match_status")
    ).fetchall()
    m = {row[0]: row[1] for row in rows}
    matched = m.get("matched", 0)
    matched_fuzzy = m.get("matched_fuzzy", 0)
    review = m.get("review", 0)
    unmatched = m.get("unmatched", 0)
    total = matched + matched_fuzzy + review + unmatched
    rate = (matched + matched_fuzzy) / total * 100 if total else 0
    return {
        "matched_exact": matched,
        "matched_fuzzy": matched_fuzzy,
        "review": review,
        "unmatched": unmatched,
        "total_processed": total,
        "match_rate": round(rate, 1),
    }


def _query_stats(session: Session, run_id: str | None = None) -> dict:
    """从各表收集统计数据，支持按 run_id 区分本轮/累计"""

    def scalar(sql, params=None):
        return session.execute(text(sql), params or {}).scalar() or 0

    total = scalar("SELECT COUNT(*) FROM raw_anime")
    rejected = scalar("SELECT COUNT(*) FROM rejected_anime")
    pending = scalar("SELECT COUNT(*) FROM raw_anime WHERE status = 'pending'")
    validated = scalar("SELECT COUNT(*) FROM raw_anime WHERE status = 'validated'")
    qc_passed = total - rejected - pending

    # 累计匹配统计
    cumulative = _build_match_block(session)

    # 本轮各阶段增量
    current = None
    if run_id:
        current = {
            "run_id": run_id,
            "fetched": scalar(
                "SELECT COUNT(*) FROM raw_anime WHERE fetch_run_id = :rid",
                {"rid": run_id},
            ),
            "validated": scalar(
                "SELECT COUNT(*) FROM raw_anime WHERE validate_run_id = :rid "
                "AND status != 'rejected'",
                {"rid": run_id},
            ),
            "rejected": scalar(
                "SELECT COUNT(*) FROM rejected_anime WHERE validate_run_id = :rid",
                {"rid": run_id},
            ),
            "match": _build_match_block(session, f"run_id = '{run_id}'"),
        }

    return {
        "total": total,
        "pending": pending,
        "qc_passed": qc_passed,
        "rejected": rejected,
        "validated_remaining": validated,
        "wikidata_cache": scalar("SELECT COUNT(*) FROM wikidata_cache"),
        "cumulative": cumulative,
        "current": current,
    }


def _add_match_rows(table: Table, block: dict, total_label: str = "已处理"):
    total = block["total_processed"]
    table.add_row(total_label, f"{total:,}")
    if total:
        def pct(n):
            return f"{n:,}  ({n / total * 100:.1f}%)"
        table.add_row("  精确匹配 (confidence=1.0)", pct(block["matched_exact"]))
        table.add_row("  模糊匹配 (≥0.85)", pct(block["matched_fuzzy"]))
        table.add_row("  待审查 (0.70-0.84)", pct(block["review"]))
        table.add_row("  未匹配", pct(block["unmatched"]))
    table.add_row("  匹配成功率", f"{block['match_rate']}%")


def get_latest_run_id(session: Session) -> str | None:
    """获取最近一次 match 的 run_id"""
    row = session.execute(
        text("SELECT run_id FROM anime_matches ORDER BY matched_at DESC LIMIT 1")
    ).fetchone()
    return row[0] if row else None


def report(
    session: Session,
    config: Config,
    run_id: str | None = None,
    save_json: bool = True,
) -> dict:
    """
    生成处理报告：控制台 rich 表格 + 可选 JSON 文件。
    run_id 为 None 时自动取最近一次 match 的 run_id。
    """
    if run_id is None:
        run_id = get_latest_run_id(session)

    stats = _query_stats(session, run_id)
    console = Console()

    # ── 本轮报告 ──
    cur = stats.get("current")
    if cur:
        has_data = cur["fetched"] + cur["validated"] + cur["rejected"] + cur["match"]["total_processed"]
        if has_data:
            t1 = Table(title=f"本轮 (run_id: {cur['run_id'][:8]}...)", show_header=False, min_width=50)
            t1.add_column("Item", style="bold green", min_width=30)
            t1.add_column("Value", justify="right", min_width=15)

            if cur["fetched"]:
                t1.add_row("新增获取", f"{cur['fetched']:,}")
            if cur["validated"] or cur["rejected"]:
                t1.add_row("验证通过", f"{cur['validated']:,}")
                t1.add_row("验证拒绝", f"{cur['rejected']:,}")
            if cur["match"]["total_processed"]:
                t1.add_section()
                _add_match_rows(t1, cur["match"], total_label="本轮匹配")

            console.print(t1)
            console.print()

    # ── 累计报告 ──
    t2 = Table(title="AniLedger 累计报告", show_header=False, min_width=50)
    t2.add_column("Item", style="bold cyan", min_width=30)
    t2.add_column("Value", justify="right", min_width=15)

    t2.add_row("总条目", f"{stats['total']:,}")
    t2.add_row("待处理 (pending)", f"{stats['pending']:,}")
    t2.add_section()

    t2.add_row("质量检查通过", f"{stats['qc_passed']:,}")
    rejected_pct = stats['rejected'] / stats['total'] * 100 if stats['total'] else 0
    t2.add_row("质量检查未通过", f"{stats['rejected']:,}  ({rejected_pct:.1f}%)")
    t2.add_section()

    _add_match_rows(t2, stats["cumulative"], total_label="累计已匹配")
    t2.add_section()

    t2.add_row("待匹配 (validated)", f"{stats['validated_remaining']:,}")
    t2.add_row("Wikidata 缓存实体", f"{stats['wikidata_cache']:,}")

    console.print(t2)

    # 保存 JSON
    if save_json:
        report_dir = Path("reports")
        report_dir.mkdir(exist_ok=True)
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        report_path = report_dir / f"report_{ts}.json"
        with open(report_path, "w") as f:
            json.dump(stats, f, indent=2)
        logger.info("Report saved to {}", report_path)

    return stats
