"""``manifests`` reexporta as marcas do sidecar de forma explícita (``X as X``).

Sem isso o pyright dos fetchers trata o nome como privado do módulo.
"""

from __future__ import annotations

import ast
from pathlib import Path

from quantilica.core import manifests


def test_marcas_do_sidecar_sao_reexportadas_explicitamente() -> None:
    arvore = ast.parse(Path(manifests.__file__).read_text(encoding="utf-8"))
    nomes = [
        alias
        for no in arvore.body
        if isinstance(no, ast.ImportFrom) and no.module == "sidecar"
        for alias in no.names
    ]
    assert nomes
    assert [a.name for a in nomes if a.asname != a.name] == []
