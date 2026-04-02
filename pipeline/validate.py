# Stage 2: 质量检查
import datetime
import uuid
import orjson
from loguru import logger
from sqlalchemy import text
from sqlalchemy.orm import Session

from pipeline.config import Config
from pipeline.models import RawAnime


CURRENT_YEAR = datetime.date.today().year

# 质量规则定义
RULES = [
    # (规则名, 字段, 检查函数, 严重度, 错误消息模板)
    ("QC-1", "title", lambda r: r.title and 1 <= len(r.title) <= 500,
     "ERROR", "title is empty or exceeds 500 chars"),
    ("QC-2", "episodes", lambda r: r.episodes is None or r.episodes > 0,
     "WARNING", "episodes is not a positive integer"),
    ("QC-3", "score", lambda r: r.score is None or 1.0 <= r.score <= 10.0,
     "ERROR", "score out of range [1.0, 10.0]"),
    ("QC-4", "aired_year", lambda r: r.aired_year is None or 1917 <= r.aired_year <= CURRENT_YEAR,
     "WARNING", "aired_year out of range [1917, current]"),
]


def validate(session: Session, config: Config, batch_size: int = 500) -> dict:
    """
    对 status='pending' 的 raw_anime 执行质量检查。

    - ERROR 级别：标记为 rejected，写入 rejected_anime
    - WARNING 级别：通过但在 quality_flags 中记录
    - 返回统计 {validated, rejected, skipped}
    """
    stats = {"validated": 0, "rejected": 0, "skipped": 0}
    run_id = str(uuid.uuid4())
    logger.info("Validate [run={}]: starting", run_id[:8])

    while True:
        pending = (
            session.query(RawAnime)
            .filter(RawAnime.status == "pending")
            .limit(batch_size)
            .all()
        )
        if not pending:
            break

        for record in pending:
            errors = []
            warnings = []

            for rule_name, field, check_fn, severity, msg in RULES:
                if not check_fn(record):
                    entry = {
                        "rule": rule_name,
                        "field": field,
                        "value": str(getattr(record, field, None)),
                        "message": msg,
                        "severity": severity,
                    }
                    if severity == "ERROR":
                        errors.append(entry)
                    else:
                        warnings.append(entry)

            if errors:
                # 写入 rejected_anime
                raw_data = {
                    "mal_id": record.mal_id,
                    "title": record.title,
                    "score": record.score,
                    "episodes": record.episodes,
                    "aired_year": record.aired_year,
                }
                session.execute(
                    text(
                        "INSERT OR IGNORE INTO rejected_anime "
                        "(mal_id, reject_reason, raw_data, validate_run_id, rejected_at) "
                        "VALUES (:mal_id, :reject_reason, :raw_data, :validate_run_id, :rejected_at)"
                    ),
                    {
                        "mal_id": record.mal_id,
                        "reject_reason": orjson.dumps(errors).decode(),
                        "raw_data": orjson.dumps(raw_data).decode(),
                        "validate_run_id": run_id,
                        "rejected_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    },
                )
                record.status = "rejected"
                record.validate_run_id = run_id
                stats["rejected"] += 1
                logger.debug("Rejected mal_id={}: {}", record.mal_id, [e["rule"] for e in errors])
            else:
                # 通过验证，记录 warnings
                if warnings:
                    record.quality_flags = orjson.dumps(warnings).decode()
                record.status = "validated"
                record.validate_run_id = run_id
                stats["validated"] += 1

        session.commit()
        logger.info(
            "Validate batch: validated={}, rejected={} (batch_size={})",
            stats["validated"], stats["rejected"], len(pending),
        )

    logger.info(
        "Validate complete: validated={}, rejected={}",
        stats["validated"], stats["rejected"],
    )
    return stats
