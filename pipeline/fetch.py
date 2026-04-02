# Stage 1: 数据获取 + 增量游标
import csv
import re
import time
import uuid
from datetime import datetime, timezone

from loguru import logger
from sqlalchemy import func, text
from sqlalchemy.orm import Session

from pipeline.config import Config
from pipeline.models import RawAnime


def _parse_year(aired_string: str) -> int | None:
    """从 aired_string 提取起始年份，如 'Jan 13, 2012 to ...' → 2012"""
    if not aired_string:
        return None
    m = re.search(r"\b(\d{4})\b", aired_string)
    return int(m.group(1)) if m else None


def _parse_int(value: str) -> int | None:
    if not value or value.strip().lower() in ("", "unknown"):
        return None
    try:
        return int(value)
    except ValueError:
        return None


def _parse_float(value: str) -> float | None:
    if not value or value.strip().lower() in ("", "unknown"):
        return None
    try:
        return float(value)
    except ValueError:
        return None


def _get_last_row_index(session: Session) -> int:
    """获取已 fetch 的最大 row_index，无数据时返回 0"""
    result = session.scalar(func.coalesce(func.max(RawAnime.row_index), 0))
    return result


def fetch(session: Session, config: Config, limit: int | None = None) -> int:
    """
    从 CSV 增量读取数据写入 raw_anime 表。

    - 用 MAX(row_index) 作为游标，断点恢复时跳过已处理的行
    - 每条记录间 sleep 1 秒，模拟慢处理
    - INSERT OR IGNORE 保证幂等
    - 返回本次新增的条目数
    """
    run_id = str(uuid.uuid4())
    last_index = _get_last_row_index(session)
    logger.info("Fetch [run={}]: last row_index={}, resuming from row {}", run_id[:8], last_index, last_index + 1)

    now = datetime.now(timezone.utc).isoformat()
    inserted = 0

    with open(config.MAL_CSV_PATH, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)

        for row_num, row in enumerate(reader, start=1):
            # 跳过已处理的行
            if row_num <= last_index:
                continue

            # 到达 limit 上限
            if limit is not None and inserted >= limit:
                break

            mal_id = _parse_int(row.get("anime_id"))
            title = row.get("title", "").strip()
            if mal_id is None or not title:
                logger.warning("Row {}: skipping invalid anime_id or empty title", row_num)
                continue

            record = RawAnime(
                mal_id=mal_id,
                row_index=row_num,
                title=title,
                title_japanese=row.get("title_japanese", "").strip() or None,
                title_english=row.get("title_english", "").strip() or None,
                score=_parse_float(row.get("score")),
                episodes=_parse_int(row.get("episodes")),
                aired_year=_parse_year(row.get("aired_string", "")),
                genres=row.get("genre", "").strip() or None,
                studios=row.get("studio", "").strip() or None,
                status="pending",
                fetched_at=now,
                updated_at=now,
            )

            # INSERT OR IGNORE: 重复 mal_id 时跳过
            session.execute(
                text(
                    "INSERT OR IGNORE INTO raw_anime "
                    "(mal_id, row_index, title, title_japanese, title_english, "
                    "score, episodes, aired_year, genres, studios, "
                    "status, fetch_run_id, fetched_at, updated_at) "
                    "VALUES (:mal_id, :row_index, :title, :title_japanese, :title_english, "
                    ":score, :episodes, :aired_year, :genres, :studios, "
                    ":status, :fetch_run_id, :fetched_at, :updated_at)"
                ),
                {
                    "mal_id": record.mal_id,
                    "row_index": record.row_index,
                    "title": record.title,
                    "title_japanese": record.title_japanese,
                    "title_english": record.title_english,
                    "score": record.score,
                    "episodes": record.episodes,
                    "aired_year": record.aired_year,
                    "genres": record.genres,
                    "studios": record.studios,
                    "status": record.status,
                    "fetch_run_id": run_id,
                    "fetched_at": record.fetched_at,
                    "updated_at": record.updated_at,
                },
            )
            session.commit()

            inserted += 1
            logger.info(
                "Fetched row {} | mal_id={} | title={} | ({}/{})",
                row_num,
                mal_id,
                title[:40],
                inserted,
                limit or "∞",
            )

            # 每条 sleep 1 秒，模拟慢处理
            time.sleep(1)

    logger.info("Fetch complete: {} new rows inserted", inserted)
    return inserted
