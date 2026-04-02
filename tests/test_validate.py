# test_validate.py
import json
from datetime import datetime, timezone
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from pipeline.config import Config
from pipeline.models import Base, RawAnime, RejectedAnime
from pipeline.validate import validate


def _make_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)()


def _insert_raw(session, mal_id, title="Test", score=8.0, episodes=12, aired_year=2020):
    now = datetime.now(timezone.utc).isoformat()
    session.add(RawAnime(
        mal_id=mal_id, row_index=mal_id, title=title,
        score=score, episodes=episodes, aired_year=aired_year,
        status="pending", fetched_at=now, updated_at=now,
    ))
    session.commit()


def test_validate_passes_good_record():
    session = _make_session()
    _insert_raw(session, 1, title="Good Anime", score=8.5, episodes=12, aired_year=2020)
    config = Config()

    stats = validate(session, config)

    assert stats["validated"] == 1
    assert stats["rejected"] == 0
    record = session.query(RawAnime).get(1)
    assert record.status == "validated"


def test_validate_rejects_bad_score():
    session = _make_session()
    _insert_raw(session, 2, score=0.0)  # score=0 out of [1.0, 10.0]
    config = Config()

    stats = validate(session, config)

    assert stats["rejected"] == 1
    record = session.query(RawAnime).get(2)
    assert record.status == "rejected"
    rejected = session.query(RejectedAnime).get(2)
    assert rejected is not None
    reasons = json.loads(rejected.reject_reason)
    assert reasons[0]["rule"] == "QC-3"


def test_validate_warns_bad_episodes():
    """episodes=0 是 WARNING，不拒绝但标记 quality_flags"""
    session = _make_session()
    _insert_raw(session, 3, episodes=0)
    config = Config()

    stats = validate(session, config)

    assert stats["validated"] == 1
    record = session.query(RawAnime).get(3)
    assert record.status == "validated"
    flags = json.loads(record.quality_flags)
    assert flags[0]["rule"] == "QC-2"


def test_validate_idempotent():
    """已 validated 的记录不会重复处理"""
    session = _make_session()
    _insert_raw(session, 4)
    config = Config()

    validate(session, config)
    stats = validate(session, config)

    assert stats["validated"] == 0
    assert stats["rejected"] == 0


def test_validate_null_score_passes():
    """score=None 应该通过（连载中可能无评分）"""
    session = _make_session()
    _insert_raw(session, 5, score=None)
    config = Config()

    stats = validate(session, config)

    assert stats["validated"] == 1
    assert session.query(RawAnime).get(5).status == "validated"
