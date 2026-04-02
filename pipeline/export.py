# JSONL 导出
import os
from pathlib import Path

import orjson
from loguru import logger
from sqlalchemy import text
from sqlalchemy.orm import Session

from pipeline.config import Config


def export(
    session: Session,
    config: Config,
    output_path: str = "./output/results.jsonl",
    status_filter: str | None = None,
    min_confidence: float = 0.0,
    limit: int | None = None,
) -> int:
    """
    将 anime_matches + raw_anime + wikidata_cache 联合导出为 JSONL。

    参数:
        status_filter: 只导出指定 match_status (matched/matched_fuzzy/review/unmatched)
        min_confidence: 最低置信度过滤
        limit: 最大导出条数

    返回导出条数。
    """
    query = """
        SELECT
            r.mal_id,
            r.title AS mal_title,
            r.title_japanese AS mal_title_japanese,
            r.score AS mal_score,
            r.episodes AS mal_episodes,
            r.aired_year AS mal_aired_year,
            r.genres AS mal_genres,
            m.wd_id,
            w.wd_label_en,
            w.wd_label_ja,
            m.match_status,
            m.match_method,
            m.confidence,
            m.rank,
            m.matched_at
        FROM anime_matches m
        JOIN raw_anime r ON r.mal_id = m.mal_id
        LEFT JOIN wikidata_cache w ON w.wd_id = m.wd_id
        WHERE m.confidence >= :min_confidence
    """
    params: dict = {"min_confidence": min_confidence}

    if status_filter:
        query += " AND m.match_status = :status"
        params["status"] = status_filter

    query += " ORDER BY r.mal_id, m.rank"

    if limit:
        query += " LIMIT :limit"
        params["limit"] = limit

    rows = session.execute(text(query), params).fetchall()

    # 确保输出目录存在
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)

    count = 0
    with open(output_path, "wb") as f:
        for row in rows:
            record = {
                "mal_id": row[0],
                "mal_title": row[1],
                "mal_title_japanese": row[2],
                "mal_score": row[3],
                "mal_episodes": row[4],
                "mal_aired_year": row[5],
                "mal_genres": row[6].split(", ") if row[6] else [],
                "wd_id": row[7],
                "wd_label_en": row[8],
                "wd_label_ja": row[9],
                "match_status": row[10],
                "match_method": row[11],
                "confidence": row[12],
                "rank": row[13],
                "matched_at": row[14],
            }
            f.write(orjson.dumps(record))
            f.write(b"\n")
            count += 1

    logger.info("Exported {} records to {}", count, output_path)
    return count
