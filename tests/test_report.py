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
    # anime_matches: 2 runs
    session.execute(text(
        "INSERT INTO anime_matches (mal_id, wd_id, match_status, match_method, confidence, matched_at, run_id) VALUES "
        "(1, 'Q1', 'matched', 'exact_mal_id', 1.0, :now, 'run-old'), "
        "(2, 'Q2', 'matched', 'exact_mal_id', 1.0, :now, 'run-new'), "
        "(3, 'Q3', 'matched_fuzzy', 'fuzzy_title', 0.9, :now, 'run-new')"
    ), {"now": now})
    session.execute(text(
        "INSERT INTO rejected_anime (mal_id, reject_reason, raw_data, rejected_at) "
        "VALUES (4, '[]', '{}', :now)"
    ), {"now": now})
    session.commit()


def test_query_stats_cumulative():
    session = _make_session()
    _seed(session)

    stats = _query_stats(session)

    assert stats["total"] == 5
    assert stats["rejected"] == 1
    assert stats["cumulative"]["matched_exact"] == 2
    assert stats["cumulative"]["matched_fuzzy"] == 1
    assert stats["cumulative"]["total_processed"] == 3
    assert stats["cumulative"]["match_rate"] == 100.0


def test_query_stats_by_run_id():
    session = _make_session()
    _seed(session)

    stats = _query_stats(session, run_id="run-new")

    # run-new only has mal_id=2 (matched) and mal_id=3 (matched_fuzzy)
    cur = stats["current"]
    assert cur["matched_exact"] == 1
    assert cur["matched_fuzzy"] == 1
    assert cur["total_processed"] == 2
    assert cur["run_id"] == "run-new"

    # cumulative still has all 3
    assert stats["cumulative"]["total_processed"] == 3


def test_report_returns_stats():
    session = _make_session()
    _seed(session)

    stats = report(session, Config(), run_id="run-new", save_json=False)

    assert isinstance(stats, dict)
    assert stats["total"] == 5
    assert stats["current"]["total_processed"] == 2
    assert stats["cumulative"]["total_processed"] == 3
