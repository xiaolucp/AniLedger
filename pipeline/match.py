# Stage 3: Wikidata 精确(SPARQL 批量) + 模糊匹配，含去重
import time
import uuid
import datetime
from dataclasses import dataclass

from loguru import logger
from rapidfuzz import fuzz
from sqlalchemy import text
from sqlalchemy.orm import Session

from pipeline.config import Config
from pipeline.models import RawAnime
from pipeline.wikidata_client import (
    batch_match_by_mal_id,
    search_entities,
    get_entity_claims,
    get_mal_id_from_claims,
    get_start_year_from_claims,
)


@dataclass
class MatchResult:
    wd_id: str | None
    confidence: float
    method: str       # "exact_mal_id" | "fuzzy_title" | "none"
    status: str       # "matched" | "matched_fuzzy" | "review" | "unmatched"


def _cache_entity(session: Session, wd_id: str, label_en: str = "",
                  label_ja: str = "", mal_id_wd: str | None = None,
                  start_year: int | None = None):
    """将 Wikidata 实体写入本地缓存"""
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    session.execute(
        text(
            "INSERT OR REPLACE INTO wikidata_cache "
            "(wd_id, wd_label_en, wd_label_ja, mal_id_wd, start_year, cached_at) "
            "VALUES (:wd_id, :wd_label_en, :wd_label_ja, :mal_id_wd, :start_year, :cached_at)"
        ),
        {
            "wd_id": wd_id,
            "wd_label_en": label_en,
            "wd_label_ja": label_ja,
            "mal_id_wd": mal_id_wd,
            "start_year": start_year,
            "cached_at": now,
        },
    )


def _fuzzy_match_one(
    session: Session,
    record: RawAnime,
    config: Config,
    used_wd_ids: set[str],
) -> MatchResult:
    """
    对单条 anime 做模糊匹配：
    1. 搜 Wikidata 找候选实体
    2. 对每个候选查 claims，跳过已被精确匹配占用的 wd_id（去重）
    3. 用 rapidfuzz 做标题模糊匹配
    """
    title = record.title
    title_ja = record.title_japanese or ""

    try:
        candidates = search_entities(title, lang="en", limit=5)
    except Exception as e:
        logger.warning("Search failed for mal_id={}: {}", record.mal_id, e)
        return MatchResult(wd_id=None, confidence=0.0, method="none", status="unmatched")

    if not candidates:
        return MatchResult(wd_id=None, confidence=0.0, method="none", status="unmatched")

    best_fuzzy_score = 0.0
    best_fuzzy_entity = None

    for candidate in candidates:
        qid = candidate["id"]

        # 去重：跳过已被其他记录占用的 wd_id
        if qid in used_wd_ids:
            logger.debug("Skipping {} (already used by another record)", qid)
            continue

        try:
            entity = get_entity_claims(qid)
        except Exception as e:
            logger.warning("Failed to get claims for {}: {}", qid, e)
            continue

        claims = entity.get("claims", {})
        wd_mal_id = get_mal_id_from_claims(claims)
        start_year = get_start_year_from_claims(claims)

        # 缓存实体
        _cache_entity(session, qid, entity.get("label_en", ""),
                      entity.get("label_ja", ""), wd_mal_id, start_year)

        # 如果这个实体有 P4086 指向别的 mal_id，说明不是我们要的
        if wd_mal_id and str(wd_mal_id) != str(record.mal_id):
            continue

        # 年份过滤：差 > 3 年的跳过
        if start_year and record.aired_year:
            if abs(start_year - record.aired_year) > 3:
                continue

        # 模糊匹配：英文标题 + 日文标题取最高分
        label_en = entity.get("label_en", "")
        label_ja = entity.get("label_ja", "")

        score_en = fuzz.token_sort_ratio(title.lower(), label_en.lower()) if label_en else 0
        score_ja = fuzz.token_sort_ratio(title_ja, label_ja) if (title_ja and label_ja) else 0
        best_score = max(score_en, score_ja)

        if best_score > best_fuzzy_score:
            best_fuzzy_score = best_score
            best_fuzzy_entity = qid

        # 避免 API 限流
        time.sleep(0.35)

    # 根据分数判定
    high = config.FUZZY_HIGH_THRESHOLD
    low = config.FUZZY_LOW_THRESHOLD

    if best_fuzzy_score >= high and best_fuzzy_entity:
        return MatchResult(
            wd_id=best_fuzzy_entity,
            confidence=round(best_fuzzy_score / 100, 2),
            method="fuzzy_title",
            status="matched_fuzzy",
        )
    elif best_fuzzy_score >= low and best_fuzzy_entity:
        return MatchResult(
            wd_id=best_fuzzy_entity,
            confidence=round(best_fuzzy_score / 100, 2),
            method="fuzzy_title",
            status="review",
        )
    else:
        return MatchResult(wd_id=None, confidence=0.0, method="none", status="unmatched")


def _save_match_result(session: Session, mal_id: int, result: MatchResult, run_id: str):
    """将匹配结果写入 anime_matches 表"""
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    session.execute(
        text(
            "INSERT OR REPLACE INTO anime_matches "
            "(mal_id, wd_id, match_status, match_method, confidence, matched_at, run_id) "
            "VALUES (:mal_id, :wd_id, :match_status, :match_method, :confidence, :matched_at, :run_id)"
        ),
        {
            "mal_id": mal_id,
            "wd_id": result.wd_id,
            "match_status": result.status,
            "match_method": result.method,
            "confidence": result.confidence,
            "matched_at": now,
            "run_id": run_id,
        },
    )


def match(session: Session, config: Config, batch_size: int | None = None) -> dict:
    """
    对 status='validated' 的 raw_anime 做 Wikidata 匹配。

    流程：
    1. 批量 SPARQL 查 P4086 精确匹配（高效，一次请求匹配数百条）
    2. 剩余未匹配的走搜索 + 模糊匹配
    3. 去重：一个 wd_id 只能匹配给一条记录，精确优先

    返回统计 {matched, matched_fuzzy, review, unmatched}
    """
    if batch_size is None:
        batch_size = config.MATCH_BATCH_SIZE

    stats = {"matched": 0, "matched_fuzzy": 0, "review": 0, "unmatched": 0}
    run_id = str(uuid.uuid4())

    # 收集所有 validated 的记录
    validated = (
        session.query(RawAnime)
        .filter(RawAnime.status == "validated")
        .all()
    )
    if not validated:
        logger.info("Match: no validated records to process")
        return stats

    logger.info("Match: {} validated records to process", len(validated))

    # ── 阶段 1: 分批 SPARQL 精确匹配，每批立即写入 DB ──
    # 建立 mal_id → record 索引
    record_map = {r.mal_id: r for r in validated}
    mal_ids = list(record_map.keys())
    used_wd_ids: set[str] = set()
    sparql_batch = 200

    for i in range(0, len(mal_ids), sparql_batch):
        batch_ids = mal_ids[i:i + sparql_batch]
        try:
            exact_map = batch_match_by_mal_id(batch_ids)
        except Exception as e:
            logger.warning("SPARQL batch {}-{} failed: {}, skipping to fuzzy",
                           i + 1, i + len(batch_ids), e)
            continue

        for mid in batch_ids:
            if mid not in exact_map:
                continue
            hit = exact_map[mid]
            wd_id = hit["wd_id"]

            if wd_id in used_wd_ids:
                logger.warning("Dedup: wd_id={} already used, skipping mal_id={}", wd_id, mid)
                continue

            used_wd_ids.add(wd_id)
            record = record_map[mid]
            record.status = "matched"
            exact_result = MatchResult(wd_id=wd_id, confidence=1.0,
                                       method="exact_mal_id", status="matched")
            _save_match_result(session, mid, exact_result, run_id)
            _cache_entity(session, wd_id, hit.get("label_en", ""),
                          hit.get("label_ja", ""), str(mid))
            session.commit()

            stats["matched"] += 1
            logger.info("Exact match: mal_id={} → {} ({})",
                        mid, wd_id, hit.get("label_en", ""))

        logger.info("Phase 1 batch {}-{}: {} total exact matches so far",
                     i + 1, min(i + sparql_batch, len(mal_ids)), stats["matched"])

    # ── 阶段 2: 模糊匹配（剩余 validated 的记录） ──
    remaining = (
        session.query(RawAnime)
        .filter(RawAnime.status == "validated")
        .all()
    )
    logger.info("Phase 2 (fuzzy): {} records remaining", len(remaining))

    for i, record in enumerate(remaining):
        result = _fuzzy_match_one(session, record, config, used_wd_ids)

        # 去重：模糊匹配到的 wd_id 也要占位
        if result.wd_id:
            if result.wd_id in used_wd_ids:
                logger.warning(
                    "Dedup: wd_id={} already used, marking mal_id={} as unmatched",
                    result.wd_id, record.mal_id,
                )
                result = MatchResult(wd_id=None, confidence=0.0,
                                     method="none", status="unmatched")
                record.status = "unmatched"
                _save_match_result(session, record.mal_id, result, run_id)
                session.commit()
                stats["unmatched"] += 1
                continue
            used_wd_ids.add(result.wd_id)

        record.status = result.status
        _save_match_result(session, record.mal_id, result, run_id)
        session.commit()

        stats[result.status] += 1
        logger.info(
            "Fuzzy [{}/{}] mal_id={} | {} | confidence={} | wd_id={}",
            i + 1, len(remaining), record.mal_id,
            result.status, result.confidence, result.wd_id,
        )

        # 搜索间隔
        time.sleep(0.5)

    logger.info("Match complete: {}", stats)
    return stats
