# test_export.py
import json
import os
import tempfile
from datetime import datetime, timezone

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from pipeline.config import Config
from pipeline.models import Base, RawAnime
from pipeline.export import export


def _make_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)()


def _seed_data(session):
    now = datetime.now(timezone.utc).isoformat()
    # raw_anime
    for i, (title, score) in enumerate([(("Anime A", 9.0)), ("Anime B", 7.0), ("Anime C", 5.0)], 1):
        session.add(RawAnime(
            mal_id=i, row_index=i, title=title, score=score,
            episodes=12, aired_year=2020, genres="Action, Comedy",
            status="matched", fetched_at=now, updated_at=now,
        ))
    session.commit()
    # anime_matches
    session.execute(text(
        "INSERT INTO anime_matches (mal_id, wd_id, match_status, match_method, confidence, rank, matched_at, run_id) VALUES "
        "(1, 'Q1', 'matched', 'exact_mal_id', 1.0, 1, :now, 'run1'), "
        "(2, 'Q2', 'matched_fuzzy', 'fuzzy_title', 0.9, 1, :now, 'run1'), "
        "(3, '', 'unmatched', 'none', 0.0, 1, :now, 'run1')"
    ), {"now": now})
    # wikidata_cache
    session.execute(text(
        "INSERT INTO wikidata_cache (wd_id, wd_label_en, wd_label_ja, cached_at) VALUES "
        "('Q1', 'Anime A EN', 'アニメA', :now), "
        "('Q2', 'Anime B EN', 'アニメB', :now)"
    ), {"now": now})
    session.commit()


def test_export_all():
    session = _make_session()
    _seed_data(session)
    with tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False) as f:
        path = f.name

    count = export(session, Config(), output_path=path)
    assert count == 3

    with open(path) as f:
        lines = f.readlines()
    assert len(lines) == 3
    first = json.loads(lines[0])
    assert first["mal_id"] == 1
    assert first["wd_id"] == "Q1"
    assert first["mal_genres"] == ["Action", "Comedy"]
    os.unlink(path)


def test_export_status_filter():
    session = _make_session()
    _seed_data(session)
    with tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False) as f:
        path = f.name

    count = export(session, Config(), output_path=path, status_filter="matched")
    assert count == 1
    with open(path) as f:
        r = json.loads(f.readline())
    assert r["match_status"] == "matched"
    os.unlink(path)


def test_export_min_confidence():
    session = _make_session()
    _seed_data(session)
    with tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False) as f:
        path = f.name

    count = export(session, Config(), output_path=path, min_confidence=0.5)
    assert count == 2  # matched(1.0) + matched_fuzzy(0.9), excludes unmatched(0.0)
    os.unlink(path)


def test_export_limit():
    session = _make_session()
    _seed_data(session)
    with tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False) as f:
        path = f.name

    count = export(session, Config(), output_path=path, limit=1)
    assert count == 1
    os.unlink(path)
