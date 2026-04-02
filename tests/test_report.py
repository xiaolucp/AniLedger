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
    for i, (status, frid, vrid) in enumerate([
        ("matched", "fetch-1", "val-1"),
        ("matched", "fetch-1", "val-2"),
        ("matched_fuzzy", "fetch-2", "val-2"),
        ("rejected", "fetch-2", "val-2"),
        ("validated", "fetch-2", None),
    ], 1):
        session.add(RawAnime(
            mal_id=i, row_index=i, title=f"Anime {i}",
            score=8.0, episodes=12, aired_year=2020,
            status=status, fetch_run_id=frid, validate_run_id=vrid,
            fetched_at=now, updated_at=now,
        ))
    # anime_matches: 2 runs
    session.execute(text(
        "INSERT INTO anime_matches (mal_id, wd_id, match_status, match_method, confidence, rank, matched_at, run_id) VALUES "
        "(1, 'Q1', 'matched', 'exact_mal_id', 1.0, 1, :now, 'match-old'), "
        "(2, 'Q2', 'matched', 'exact_mal_id', 1.0, 1, :now, 'match-new'), "
        "(3, 'Q3', 'matched_fuzzy', 'fuzzy_title', 0.9, 1, :now, 'match-new')"
    ), {"now": now})
    session.execute(text(
        "INSERT INTO rejected_anime (mal_id, reject_reason, raw_data, validate_run_id, rejected_at) "
        "VALUES (4, '[]', '{}', 'val-2', :now)"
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

    stats = _query_stats(session, run_id="match-new")

    cur = stats["current"]
    assert cur["run_id"] == "match-new"
    # match-new has 2 match results
    assert cur["match"]["matched_exact"] == 1
    assert cur["match"]["matched_fuzzy"] == 1
    assert cur["match"]["total_processed"] == 2
    # fetch/validate run_ids are different, so 0 for this run_id
    assert cur["fetched"] == 0
    assert cur["validated"] == 0


def test_query_stats_fetch_run():
    session = _make_session()
    _seed(session)

    stats = _query_stats(session, run_id="fetch-2")

    cur = stats["current"]
    assert cur["fetched"] == 3  # mal_id 3,4,5 have fetch_run_id=fetch-2


def test_query_stats_validate_run():
    session = _make_session()
    _seed(session)

    stats = _query_stats(session, run_id="val-2")

    cur = stats["current"]
    assert cur["validated"] == 2  # mal_id 2,3 validated in val-2 (not rejected)
    assert cur["rejected"] == 1   # mal_id 4 rejected in val-2


def test_report_returns_stats():
    session = _make_session()
    _seed(session)

    stats = report(session, Config(), run_id="match-new", save_json=False)

    assert isinstance(stats, dict)
    assert stats["total"] == 5
    assert stats["current"]["match"]["total_processed"] == 2
    assert stats["cumulative"]["total_processed"] == 3
