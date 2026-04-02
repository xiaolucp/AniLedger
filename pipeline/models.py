from sqlalchemy import Column, Float, Integer, Text
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


class RawAnime(Base):
    __tablename__ = "raw_anime"

    mal_id = Column(Integer, primary_key=True)
    row_index = Column(Integer, nullable=False, unique=True)  # CSV 行号，用于断点恢复游标
    title = Column(Text, nullable=False)
    title_japanese = Column(Text)
    title_english = Column(Text)
    score = Column(Float)
    episodes = Column(Integer)
    aired_year = Column(Integer)
    genres = Column(Text)           # JSON array string
    studios = Column(Text)          # JSON array string
    status = Column(Text, default="pending")
    quality_flags = Column(Text)    # JSON: [{rule, severity, message}]
    fetch_run_id = Column(Text)     # fetch 阶段的 run_id
    validate_run_id = Column(Text)  # validate 阶段的 run_id
    fetched_at = Column(Text, nullable=False)
    updated_at = Column(Text, nullable=False)


class RejectedAnime(Base):
    __tablename__ = "rejected_anime"

    mal_id = Column(Integer, primary_key=True)
    reject_reason = Column(Text, nullable=False)
    raw_data = Column(Text, nullable=False)
    validate_run_id = Column(Text)  # validate 阶段的 run_id
    rejected_at = Column(Text, nullable=False)


class WikidataCache(Base):
    __tablename__ = "wikidata_cache"

    wd_id = Column(Text, primary_key=True)
    wd_label_en = Column(Text)
    wd_label_ja = Column(Text)
    mal_id_wd = Column(Text)
    start_year = Column(Integer)
    cached_at = Column(Text, nullable=False)


class AnimeMatch(Base):
    __tablename__ = "anime_matches"

    mal_id = Column(Integer, primary_key=True)
    wd_id = Column(Text, primary_key=True)
    match_status = Column(Text, nullable=False)
    match_method = Column(Text)
    confidence = Column(Float, default=0.0)
    rank = Column(Integer, default=1)   # 候选排名，1=最佳
    matched_at = Column(Text, nullable=False)
    run_id = Column(Text, nullable=False)
