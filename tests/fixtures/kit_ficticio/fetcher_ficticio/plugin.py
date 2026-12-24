"""Plugin fictício: depende de ``typer`` (o host) como os plugins reais."""

from types import SimpleNamespace

import typer

from quantilica.core.lazy_convert import lazy_lake_convert
from quantilica.core.registry import FetcherInfo

app = typer.Typer()
fetcher = SimpleNamespace(
    info_declared=True,
    info=FetcherInfo(id="ficticio", nome="Fictício", orgao="Órgão Fictício"),
)
convert = lazy_lake_convert("fetcher_ficticio", install_name="ficticio")


@app.command("convert")
def _convert(
    input: str = typer.Option(".", "-i"),
    lake: str = typer.Option(".", "-o"),
) -> None:
    try:
        convert(input, lake)  # type: ignore[arg-type]
    except ImportError as exc:
        typer.echo(f"analysis: {exc}")
        raise SystemExit(1) from exc


@app.command("sync")
def _sync() -> None:
    typer.echo("sync")
