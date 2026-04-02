# Pipeline 编排器（状态机主循环）
from loguru import logger
from sqlalchemy.orm import Session

from pipeline.config import Config
from pipeline.fetch import fetch
from pipeline.validate import validate
from pipeline.match import match
from pipeline.report import report

ALL_STAGES = ["fetch", "validate", "match"]


def run_pipeline(
    session: Session,
    config: Config,
    stages: list[str] | None = None,
    limit: int | None = None,
) -> dict:
    """
    按顺序执行 pipeline 各阶段。

    - stages: 要执行的阶段列表，None 表示全部
    - limit: fetch 阶段的最大条数限制
    - 每个阶段内部自带断点恢复（只处理待处理的记录）
    - 返回各阶段统计
    """
    if stages is None:
        stages = ALL_STAGES

    results = {}
    logger.info("Pipeline start: stages={}", stages)

    for stage in stages:
        if stage not in ALL_STAGES:
            logger.warning("Unknown stage '{}', skipping", stage)
            continue

        logger.info("=== Stage: {} ===", stage)

        if stage == "fetch":
            count = fetch(session, config, limit=limit)
            results["fetch"] = {"inserted": count}

        elif stage == "validate":
            stats = validate(session, config)
            results["validate"] = stats

        elif stage == "match":
            stats = match(session, config)
            results["match"] = stats

    logger.info("Pipeline complete: {}", results)
    return results
