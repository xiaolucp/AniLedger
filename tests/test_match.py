# test_match.py
from datetime import datetime, timezone
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from pipeline.config import Config
from pipeline.models import Base, RawAnime
from pipeline.match import match


def _make_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)()


def _insert_validated(session, mal_id, title="Test Anime", title_ja=None,
                      score=8.0, episodes=12, aired_year=2020):
    now = datetime.now(timezone.utc).isoformat()
    session.add(RawAnime(
        mal_id=mal_id, row_index=mal_id, title=title,
        title_japanese=title_ja,
        score=score, episodes=episodes, aired_year=aired_year,
        status="validated", fetched_at=now, updated_at=now,
    ))
    session.commit()


def test_match_exact_via_sparql():
    """批量 SPARQL 精确匹配"""
    session = _make_session()
    _insert_validated(session, 1, title="Cowboy Bebop")
    _insert_validated(session, 5, title="Cowboy Bebop: The Movie")

    mock_sparql = {
        1: {"wd_id": "Q101244908", "label_en": "Cowboy Bebop", "label_ja": ""},
        5: {"wd_id": "Q1334287", "label_en": "Cowboy Bebop: The Movie", "label_ja": ""},
    }

    config = Config()
    with patch("pipeline.match.batch_match_by_mal_id", return_value=mock_sparql):
        with patch("pipeline.match.time.sleep"):
            stats = match(session, config)

    assert stats["matched"] == 2
    assert session.get(RawAnime, 1).status == "matched"
    assert session.get(RawAnime, 5).status == "matched"


def test_match_dedup_exact():
    """精确匹配去重：同一 wd_id 不能匹配两条记录"""
    session = _make_session()
    _insert_validated(session, 10, title="Anime A")
    _insert_validated(session, 20, title="Anime B")

    # 两条记录精确匹配到同一个 wd_id
    mock_sparql = {
        10: {"wd_id": "Q999", "label_en": "Anime A", "label_ja": ""},
        20: {"wd_id": "Q999", "label_en": "Anime B", "label_ja": ""},
    }

    config = Config()
    with patch("pipeline.match.batch_match_by_mal_id", return_value=mock_sparql):
        with patch("pipeline.match.search_entities", return_value=[]):
            with patch("pipeline.match.time.sleep"):
                stats = match(session, config)

    # 一个 matched，另一个因去重被跳过后走模糊匹配 → unmatched
    assert stats["matched"] == 1


def test_match_fuzzy_fallback():
    """精确匹配不到时走模糊匹配"""
    session = _make_session()
    _insert_validated(session, 100, title="Attack on Titan", aired_year=2013)

    mock_entity = {
        "id": "Q777",
        "label_en": "Attack on Titan",
        "label_ja": "",
        "claims": {},
    }

    config = Config()
    with patch("pipeline.match.batch_match_by_mal_id", return_value={}):
        with patch("pipeline.match.search_entities", return_value=[{"id": "Q777", "label": "Attack on Titan", "description": ""}]):
            with patch("pipeline.match.get_entity_claims", return_value=mock_entity):
                with patch("pipeline.match.time.sleep"):
                    stats = match(session, config)

    assert stats["matched_fuzzy"] == 1
    assert session.get(RawAnime, 100).status == "matched_fuzzy"


def test_match_dedup_fuzzy_after_exact():
    """模糊匹配去重：wd_id 已被精确匹配占用时标记 unmatched"""
    session = _make_session()
    _insert_validated(session, 50, title="Exact Hit")
    _insert_validated(session, 60, title="Fuzzy Try")

    mock_sparql = {
        50: {"wd_id": "Q888", "label_en": "Exact Hit", "label_ja": ""},
    }
    mock_entity = {
        "id": "Q888",
        "label_en": "Fuzzy Try",
        "label_ja": "",
        "claims": {},
    }

    config = Config()
    with patch("pipeline.match.batch_match_by_mal_id", return_value=mock_sparql):
        with patch("pipeline.match.search_entities", return_value=[{"id": "Q888", "label": "Fuzzy Try", "description": ""}]):
            with patch("pipeline.match.get_entity_claims", return_value=mock_entity):
                with patch("pipeline.match.time.sleep"):
                    stats = match(session, config)

    assert stats["matched"] == 1
    assert session.get(RawAnime, 50).status == "matched"
    # Q888 已被 mal_id=50 占用，mal_id=60 模糊匹配到 Q888 后被去重
    assert session.get(RawAnime, 60).status == "unmatched"


def test_match_unmatched():
    """搜索无结果 → unmatched"""
    session = _make_session()
    _insert_validated(session, 200, title="Some Obscure OVA")

    config = Config()
    with patch("pipeline.match.batch_match_by_mal_id", return_value={}):
        with patch("pipeline.match.search_entities", return_value=[]):
            with patch("pipeline.match.time.sleep"):
                stats = match(session, config)

    assert stats["unmatched"] == 1
    assert session.get(RawAnime, 200).status == "unmatched"


def test_match_checkpoint_resume():
    """已 matched 的记录不会重复处理"""
    session = _make_session()
    _insert_validated(session, 300, title="Already Done")
    record = session.get(RawAnime, 300)
    record.status = "matched"
    session.commit()

    config = Config()
    with patch("pipeline.match.time.sleep"):
        stats = match(session, config)

    assert sum(stats.values()) == 0
