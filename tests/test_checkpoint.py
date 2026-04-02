# test_checkpoint.py - 断点恢复专项测试
"""
模拟 pipeline 中途中断后重启的场景，验证：
1. 各阶段只处理待处理的记录，不重复处理
2. 已完成的数据不丢失
3. 重启后结果与未中断时一致
"""
import csv
import os
import tempfile
from unittest.mock import patch

from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from pipeline.config import Config
from pipeline.models import Base, RawAnime
from pipeline.fetch import fetch
from pipeline.validate import validate
from pipeline.match import match
from pipeline.runner import run_pipeline


def _make_session():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine)()


def _make_csv(rows, path):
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


def _make_test_csv(path):
    """创建 10 条测试数据"""
    _make_csv(
        [
            {"anime_id": str(i), "title": f"Anime {i}", "score": "8.0",
             "episodes": "12", "aired_string": "Jan 1, 2020"}
            for i in range(1, 11)
        ],
        path,
    )


def test_fetch_checkpoint_after_interrupt():
    """Fetch 中断后重启：跳过已 fetch 的行，继续未完成的"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
        tmp = f.name
    _make_test_csv(tmp)
    config = Config(MAL_CSV_PATH=tmp)

    # 第一轮 fetch 5 条
    with patch("pipeline.fetch.time.sleep"):
        fetch(session, config, limit=5)
    assert session.query(RawAnime).count() == 5

    # 模拟中断后重启，继续 fetch
    with patch("pipeline.fetch.time.sleep"):
        fetch(session, config, limit=10)
    assert session.query(RawAnime).count() == 10

    # 第三次 fetch，全部完成，不重复
    with patch("pipeline.fetch.time.sleep"):
        count = fetch(session, config)
    assert count == 0
    assert session.query(RawAnime).count() == 10

    os.unlink(tmp)


def test_validate_checkpoint_after_interrupt():
    """Validate 中断后重启：只处理 pending 的，已 validated/rejected 的跳过"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
        tmp = f.name
    _make_test_csv(tmp)
    config = Config(MAL_CSV_PATH=tmp)

    with patch("pipeline.fetch.time.sleep"):
        fetch(session, config)

    # 第一轮 validate（全部处理）
    stats1 = validate(session, config)
    assert stats1["validated"] == 10

    # 模拟中断后重启：不应重复处理
    stats2 = validate(session, config)
    assert stats2["validated"] == 0
    assert stats2["rejected"] == 0


def test_match_checkpoint_after_interrupt():
    """Match 中断后重启：只处理 validated 的，已 matched 的跳过"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
        tmp = f.name
    _make_test_csv(tmp)
    config = Config(MAL_CSV_PATH=tmp)

    with patch("pipeline.fetch.time.sleep"):
        fetch(session, config)
    validate(session, config)

    # Mock SPARQL: 只精确匹配前 3 条
    mock_sparql = {
        i: {"wd_id": f"Q{i}", "label_en": f"Anime {i}", "label_ja": ""}
        for i in range(1, 4)
    }

    with patch("pipeline.match.batch_match_by_mal_id", return_value=mock_sparql):
        with patch("pipeline.match.search_entities", return_value=[]):
            with patch("pipeline.match.time.sleep"):
                stats1 = match(session, config)

    matched_count = stats1["matched"]
    unmatched_count = stats1["unmatched"]
    assert matched_count == 3
    assert matched_count + unmatched_count == 10

    # 模拟中断后重启：没有 validated 的了
    with patch("pipeline.match.batch_match_by_mal_id", return_value={}):
        with patch("pipeline.match.time.sleep"):
            stats2 = match(session, config)
    assert sum(stats2.values()) == 0


def test_full_pipeline_idempotent():
    """完整 pipeline 跑两次，第二次不应产生任何新增"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
        tmp = f.name
    _make_test_csv(tmp)
    config = Config(MAL_CSV_PATH=tmp)

    mock_sparql = {
        i: {"wd_id": f"Q{i}", "label_en": f"Anime {i}", "label_ja": ""}
        for i in range(1, 11)
    }

    with patch("pipeline.fetch.time.sleep"):
        with patch("pipeline.match.batch_match_by_mal_id", return_value=mock_sparql):
            with patch("pipeline.match.search_entities", return_value=[]):
                with patch("pipeline.match.time.sleep"):
                    results1 = run_pipeline(session, config)

    assert results1["fetch"]["inserted"] == 10
    assert results1["validate"]["validated"] == 10
    assert results1["match"]["matched"] == 10

    # 第二次运行：全部跳过
    with patch("pipeline.fetch.time.sleep"):
        with patch("pipeline.match.batch_match_by_mal_id", return_value={}):
            with patch("pipeline.match.time.sleep"):
                results2 = run_pipeline(session, config)

    assert results2["fetch"]["inserted"] == 0
    assert results2["validate"]["validated"] == 0
    assert sum(results2["match"].values()) == 0

    # 最终状态：10 条全 matched
    total = session.execute(text("SELECT COUNT(*) FROM anime_matches")).scalar()
    assert total == 10

    os.unlink(tmp)


def test_partial_pipeline_resume():
    """模拟 fetch 完成、validate 完成、match 中途中断后重启"""
    session = _make_session()
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as f:
        tmp = f.name
    _make_test_csv(tmp)
    config = Config(MAL_CSV_PATH=tmp)

    # 1. fetch + validate 完成
    with patch("pipeline.fetch.time.sleep"):
        run_pipeline(session, config, stages=["fetch", "validate"])

    assert session.query(RawAnime).filter(RawAnime.status == "validated").count() == 10

    # 2. match 只匹配前 5 条后"中断"
    mock_sparql_partial = {
        i: {"wd_id": f"Q{i}", "label_en": f"Anime {i}", "label_ja": ""}
        for i in range(1, 6)
    }
    with patch("pipeline.match.batch_match_by_mal_id", return_value=mock_sparql_partial):
        with patch("pipeline.match.search_entities", return_value=[]):
            with patch("pipeline.match.time.sleep"):
                match(session, config)

    matched = session.execute(text(
        "SELECT COUNT(*) FROM raw_anime WHERE status = 'matched'"
    )).scalar()
    assert matched == 5
    # 5 条还是 validated（被模糊搜到空结果标了 unmatched）或 unmatched
    remaining = session.execute(text(
        "SELECT COUNT(*) FROM raw_anime WHERE status IN ('validated', 'unmatched')"
    )).scalar()
    assert remaining == 5

    os.unlink(tmp)
