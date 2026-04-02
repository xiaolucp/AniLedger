# 处理报告生成
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from loguru import logger
from rich.console import Console
from rich.table import Table
from sqlalchemy import text
from sqlalchemy.orm import Session

from pipeline.config import Config


def _query_stats(session: Session) -> dict:
    """从各表收集统计数据"""

    def scalar(sql):
        return session.execute(text(sql)).scalar() or 0

    total = scalar("SELECT COUNT(*) FROM raw_anime")
    rejected = scalar("SELECT COUNT(*) FROM rejected_anime")

    # raw_anime status 分布
    status_rows = session.execute(
        text("SELECT status, COUNT(*) FROM raw_anime GROUP BY status")
    ).fetchall()
    status_map = {row[0]: row[1] for row in status_rows}

    # anime_matches 分布
    match_rows = session.execute(
        text("SELECT match_status, COUNT(*) FROM anime_matches GROUP BY match_status")
    ).fetchall()
    match_map = {row[0]: row[1] for row in match_rows}

    validated = status_map.get("validated", 0)
    pending = status_map.get("pending", 0)

    matched = match_map.get("matched", 0)
    matched_fuzzy = match_map.get("matched_fuzzy", 0)
    review = match_map.get("review", 0)
    unmatched = match_map.get("unmatched", 0)
    total_matched = matched + matched_fuzzy + review + unmatched

    qc_passed = total - rejected - pending
    match_rate = (matched + matched_fuzzy) / total_matched * 100 if total_matched else 0

    return {
        "total": total,
        "pending": pending,
        "qc_passed": qc_passed,
        "rejected": rejected,
        "validated_remaining": validated,
        "matched_exact": matched,
        "matched_fuzzy": matched_fuzzy,
        "review": review,
        "unmatched": unmatched,
        "total_matched": total_matched,
        "match_rate": round(match_rate, 1),
        "wikidata_cache": scalar("SELECT COUNT(*) FROM wikidata_cache"),
    }


def report(session: Session, config: Config, save_json: bool = True) -> dict:
    """
    生成处理报告：控制台 rich 表格 + 可选 JSON 文件。
    """
    stats = _query_stats(session)

    console = Console()

    table = Table(title="AniLedger Report", show_header=False, min_width=50)
    table.add_column("Item", style="bold cyan", min_width=30)
    table.add_column("Value", justify="right", min_width=15)

    # 总览
    table.add_row("总条目", f"{stats['total']:,}")
    table.add_row("待处理 (pending)", f"{stats['pending']:,}")
    table.add_section()

    # 质量检查
    table.add_row("质量检查通过", f"{stats['qc_passed']:,}")
    rejected_pct = stats['rejected'] / stats['total'] * 100 if stats['total'] else 0
    table.add_row("质量检查未通过", f"{stats['rejected']:,}  ({rejected_pct:.1f}%)")
    table.add_section()

    # 匹配结果
    table.add_row("已匹配 (总计)", f"{stats['total_matched']:,}")

    if stats['total_matched']:
        exact_pct = stats['matched_exact'] / stats['total_matched'] * 100
        fuzzy_pct = stats['matched_fuzzy'] / stats['total_matched'] * 100
        review_pct = stats['review'] / stats['total_matched'] * 100
        unmatched_pct = stats['unmatched'] / stats['total_matched'] * 100

        table.add_row("  精确匹配 (confidence=1.0)", f"{stats['matched_exact']:,}  ({exact_pct:.1f}%)")
        table.add_row("  模糊匹配 (≥0.85)", f"{stats['matched_fuzzy']:,}  ({fuzzy_pct:.1f}%)")
        table.add_row("  待审查 (0.70-0.84)", f"{stats['review']:,}  ({review_pct:.1f}%)")
        table.add_row("  未匹配", f"{stats['unmatched']:,}  ({unmatched_pct:.1f}%)")
    table.add_section()

    table.add_row("匹配成功率", f"{stats['match_rate']}%")
    table.add_row("待匹配 (validated)", f"{stats['validated_remaining']:,}")
    table.add_row("Wikidata 缓存实体", f"{stats['wikidata_cache']:,}")

    console.print(table)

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
