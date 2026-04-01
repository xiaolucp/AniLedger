import typer

app = typer.Typer(name="aniledger", help="动画元数据增量处理与跨源匹配 Pipeline")


@app.command()
def run(
    limit: int = typer.Option(None, help="最大处理条数"),
    stage: str = typer.Option(None, help="只运行指定阶段: fetch/validate/match/store"),
):
    """运行 pipeline"""
    typer.echo(f"Running pipeline (limit={limit}, stage={stage})")


@app.command()
def export(
    output: str = typer.Option("./output/results.jsonl", help="输出文件路径"),
):
    """导出结果为 JSONL"""
    typer.echo(f"Exporting to {output}")


@app.command()
def report():
    """查看处理报告"""
    typer.echo("Generating report...")


@app.command()
def reset(
    confirm: bool = typer.Option(False, help="确认重置"),
):
    """重置 checkpoint"""
    if not confirm:
        typer.echo("请添加 --confirm 确认重置")
        raise typer.Exit(1)
    typer.echo("Resetting checkpoint...")


if __name__ == "__main__":
    app()
