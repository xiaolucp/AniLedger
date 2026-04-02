import sys

import typer
from loguru import logger

from pipeline.config import Config
from pipeline.db import get_engine, get_session
from pipeline.models import Base

app = typer.Typer(name="aniledger", help="动画元数据增量处理与跨源匹配 Pipeline")


def _setup(config: Config):
    """初始化日志和数据库"""
    logger.remove()
    logger.add(sys.stderr, level=config.LOG_LEVEL)
    logger.add(config.LOG_FILE, level=config.LOG_LEVEL, rotation="10 MB")

    engine = get_engine(config)
    Base.metadata.create_all(engine)
    return get_session(config)


@app.command()
def run(
    limit: int = typer.Option(0, help="最大处理条数，0 表示不限制"),
    stage: str = typer.Option("", help="只运行指定阶段: fetch/validate/match/store"),
):
    """运行 pipeline"""
    from pipeline.fetch import fetch
    from pipeline.validate import validate
    from pipeline.match import match

    config = Config()
    session = _setup(config)

    stages = [stage] if stage else ["fetch", "validate", "match"]
    effective_limit = limit if limit > 0 else None

    try:
        if "fetch" in stages:
            fetch(session, config, limit=effective_limit)
        if "validate" in stages:
            validate(session, config)
        if "match" in stages:
            match(session, config)
    finally:
        session.close()


@app.command()
def export(
    output: str = typer.Option("./output/results.jsonl", help="输出文件路径"),
    status: str = typer.Option("", help="过滤 match_status: matched/matched_fuzzy/review/unmatched"),
    min_confidence: float = typer.Option(0.0, help="最低置信度过滤"),
    limit: int = typer.Option(0, help="最大导出条数，0 表示不限制"),
):
    """导出结果为 JSONL"""
    from pipeline.export import export as do_export

    config = Config()
    session = _setup(config)
    try:
        do_export(
            session, config,
            output_path=output,
            status_filter=status or None,
            min_confidence=min_confidence,
            limit=limit if limit > 0 else None,
        )
    finally:
        session.close()


@app.command()
def report():
    """查看处理报告"""
    from pipeline.report import report as do_report

    config = Config()
    session = _setup(config)
    try:
        do_report(session, config)
    finally:
        session.close()


@app.command()
def reset(
    confirm: bool = typer.Option(False, "--confirm", help="确认重置"),
):
    """重置 checkpoint"""
    if not confirm:
        typer.echo("请添加 --confirm 确认重置")
        raise typer.Exit(1)
    typer.echo("Resetting checkpoint...")


if __name__ == "__main__":
    app()
