"""Função ``convert`` do plugin de um fetcher, que só importa o lake quando roda.

O ``plugin.py`` de cada fetcher tinha o mesmo ``convert`` de 17 linhas: importa
``<pacote>.lake`` (que exige o extra ``analysis``) só na hora de converter, traduz o
``ImportError`` numa instrução de instalação e chama ``lake.converter.convert``.
Importar no topo do plugin tornaria o extra obrigatório para coletar.

::

    from quantilica.core.lazy_convert import lazy_lake_convert

    convert = lazy_lake_convert("exemplo_fetcher", install_name="exemplo")
    fetcher.command_convert(convert)
    fetcher.command_pipeline(convert)

Este módulo não importa ``typer``, ``rich`` nem ``quantilica.analytics``.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from pathlib import Path
from typing import Any


def lazy_lake_convert(
    package: str, *, install_name: str, doc: str | None = None
) -> Callable[..., Any]:
    """Cria o ``convert(input_dir, lake_dir, *, dataset=None, force=False)`` do plugin.

    A função devolvida tem a assinatura que o ``FetcherApp.command_convert``
    inspeciona (``dataset`` e ``force`` entram no comando só porque ela os aceita) e
    chama ``<package>.lake.converter.convert(input_dir, lake_dir, datasets=dataset,
    force=force)``.

    Args:
        package: Pacote do fetcher (``"exemplo_fetcher"``); o módulo importado é
            ``<package>.lake``.
        install_name: Nome do fetcher em ``quantilica install <nome>``.
        doc: Docstring da função devolvida (aparece no ``help`` de quem a inspeciona).

    Returns:
        A função de conversão. Ao chamá-la, um ``ImportError`` ao importar o lake
        (extra ``analysis`` ausente) vira ``ImportError`` com a instrução
        ``quantilica install <nome> --extra analysis``, com o original em
        ``__cause__``.
    """

    def convert(
        input_dir: Path,
        lake_dir: Path,
        *,
        dataset: list[str] | None = None,
        force: bool = False,
    ) -> Any:
        try:
            lake = importlib.import_module(f"{package}.lake")
        except ImportError as exc:
            raise ImportError(
                "Conversão para o lake requer o extra 'analysis'. "
                f"Instale com: quantilica install {install_name} --extra analysis"
            ) from exc
        return lake.converter.convert(
            input_dir, lake_dir, datasets=dataset, force=force
        )

    convert.__doc__ = (
        doc or f"Converte o acervo bruto de {install_name} para o lake Hive."
    )
    return convert
