from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from pipeline.config import Config

_engine = None
_SessionFactory = None


def get_engine(config: Config | None = None):
    global _engine
    if _engine is None:
        if config is None:
            config = Config()
        _engine = create_engine(
            config.DATABASE_URL,
            echo=False,
            connect_args={"check_same_thread": False},
        )
    return _engine


def get_session(config: Config | None = None) -> Session:
    global _SessionFactory
    if _SessionFactory is None:
        _SessionFactory = sessionmaker(bind=get_engine(config))
    return _SessionFactory()


def reset_engine():
    global _engine, _SessionFactory
    if _engine is not None:
        _engine.dispose()
    _engine = None
    _SessionFactory = None
