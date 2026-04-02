# test_fetch.py
import csv
import os
import tempfile
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from pipeline.config import Config
from pipeline.fetch import fetch, _parse_year, _get_last_row_index
from pipeline.models import Base, RawAnime


def _make_csv(rows, path):
    """写一个临时 CSV 文件"""
    header = [
        "anime_id", "title", "title_english", "title_japanese",
        "title_synonyms", "image_url", "type", "source",
        "episodes", "status", "airing", "aired_string", "aired",
        "duration", "rating", "score", "scored_by", "rank",
        "popularity", "members", "favorites", "background",
        "premiered", "broadcast", "related", "producer",
        "licensor", "studio", "genre", "opening_theme", "ending_theme",
    ]
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        for r in rows:
            row = [""] * len(header)
            for k, v in r.items():
                row[header.index(k)] = v
            writer.writerow(row)


def _make_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    return Session()


def test_parse_year():
    assert _parse_year("Jan 13, 2012 to Mar 30, 2012") == 2012
    assert _parse_year("Apr 2, 2007 to Oct 1, 2007") == 2007
    assert _parse_year("") is None
    assert _parse_year("Unknown") is None


def test_fetch_inserts_rows():
    """fetch 应该正确插入行并记录 row_index"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
        tmp_path = f.name

    _make_csv(
        [
            {"anime_id": "1", "title": "Test Anime 1", "score": "8.5",
             "episodes": "12", "aired_string": "Jan 1, 2020", "genre": "Action", "studio": "Studio A"},
            {"anime_id": "2", "title": "Test Anime 2", "score": "7.0",
             "episodes": "24", "aired_string": "Apr 5, 2021", "genre": "Comedy", "studio": "Studio B"},
            {"anime_id": "3", "title": "Test Anime 3", "score": "9.0",
             "episodes": "13", "aired_string": "Oct 10, 2019", "genre": "Drama", "studio": "Studio C"},
        ],
        tmp_path,
    )

    config = Config(MAL_CSV_PATH=tmp_path)

    # sleep 会让测试很慢，mock 掉
    with patch("pipeline.fetch.time.sleep"):
        count = fetch(session, config, limit=2)

    assert count == 2
    rows = session.query(RawAnime).order_by(RawAnime.row_index).all()
    assert len(rows) == 2
    assert rows[0].mal_id == 1
    assert rows[0].row_index == 1
    assert rows[0].title == "Test Anime 1"
    assert rows[0].aired_year == 2020
    assert rows[0].status == "pending"
    assert rows[1].mal_id == 2
    assert rows[1].row_index == 2

    os.unlink(tmp_path)


def test_fetch_checkpoint_resume():
    """断点恢复：第二次 fetch 应该从上次停下的位置继续"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
        tmp_path = f.name

    _make_csv(
        [
            {"anime_id": "10", "title": "Anime A", "score": "7.0", "aired_string": "2020"},
            {"anime_id": "20", "title": "Anime B", "score": "8.0", "aired_string": "2021"},
            {"anime_id": "30", "title": "Anime C", "score": "9.0", "aired_string": "2022"},
        ],
        tmp_path,
    )

    config = Config(MAL_CSV_PATH=tmp_path)

    with patch("pipeline.fetch.time.sleep"):
        count1 = fetch(session, config, limit=2)

    assert count1 == 2
    assert _get_last_row_index(session) == 2

    # 第二次 fetch 应该从 row 3 开始
    with patch("pipeline.fetch.time.sleep"):
        count2 = fetch(session, config, limit=10)

    assert count2 == 1
    assert _get_last_row_index(session) == 3
    assert session.query(RawAnime).count() == 3

    os.unlink(tmp_path)


def test_fetch_idempotent():
    """已经全部 fetch 完后再跑一次，不应该插入新数据"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
        tmp_path = f.name

    _make_csv(
        [{"anime_id": "100", "title": "Only One", "score": "5.0", "aired_string": "2023"}],
        tmp_path,
    )

    config = Config(MAL_CSV_PATH=tmp_path)

    with patch("pipeline.fetch.time.sleep"):
        fetch(session, config)

    with patch("pipeline.fetch.time.sleep"):
        count = fetch(session, config)

    assert count == 0
    assert session.query(RawAnime).count() == 1

    os.unlink(tmp_path)
