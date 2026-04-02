# test_report.py
from datetime import datetime, timezone

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from pipeline.config import Config
from pipeline.models import Base, RawAnime
from pipeline.report import report, _query_stats


def _make_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)()


def _seed(session):
    now = datetime.now(timezone.utc).isoformat()
    for i, status in enumerate([
        "matched", "matched", "matched_fuzzy", "rejected", "validated"
    ], 1):
        session.add(RawAnime(
            mal_id=i, row_index=i, title=f"Anime {i}",
            score=8.0, episodes=12, aired_year=2020,
            status=status, fetched_at=now, updated_at=now,
        ))
    # anime_matches
    session.execute(text(
        "INSERT INTO anime_matches (mal_id, wd_id, match_status, match_method, confidence, matched_at, run_id) VALUES "
        "(1, 'Q1', 'matched', 'exact_mal_id', 1.0, :now, 'r'), "
        "(2, 'Q2', 'matched', 'exact_mal_id', 1.0, :now, 'r'), "
        "(3, 'Q3', 'matched_fuzzy', 'fuzzy_title', 0.9, :now, 'r')"
    ), {"now": now})
    # rejected_anime
    session.execute(text(
        "INSERT INTO rejected_anime (mal_id, reject_reason, raw_data, rejected_at) "
        "VALUES (4, '[]', '{}', :now)"
    ), {"now": now})
    session.commit()


def test_query_stats():
    session = _make_session()
    _seed(session)

    stats = _query_stats(session)

    assert stats["total"] == 5
    assert stats["rejected"] == 1
    assert stats["matched_exact"] == 2
    assert stats["matched_fuzzy"] == 1
    assert stats["validated_remaining"] == 1
    assert stats["total_matched"] == 3
    assert stats["match_rate"] == 100.0  # 2 matched + 1 fuzzy out of 3


def test_report_returns_stats():
    session = _make_session()
    _seed(session)

    stats = report(session, Config(), save_json=False)

    assert isinstance(stats, dict)
    assert stats["total"] == 5
