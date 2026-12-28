"""Regras puras de texto e de caminho do contrato do ledger (sem pydantic).

``check_json_text`` recusa o que o armazenamento do ledger não guarda direito: NUL,
substituto UTF-16 isolado, NaN e Infinity. ``versioned_path`` e ``is_versioned``
dão o caminho imutável do conteúdo desviado.
"""

from __future__ import annotations

import math
from pathlib import PurePosixPath
from typing import Any

#: Aninhamento máximo aceito em um JSON de entrada.
MAX_JSON_DEPTH = 32
#: Pasta imutável do destino do bruto para o conteúdo desviado (um objeto por SHA-256).
VERSIONS_DIR = "_versoes"


def _utf8_valido(texto: str) -> bool:
    """Texto que o armazenamento aceita: sem substituto isolado (``\\ud800``)."""
    try:
        texto.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def check_json_text(valor: Any) -> None:
    """Percorre um JSON de entrada do ledger e levanta `ValueError` se não couber.

    Sem NaN/Infinity, sem NUL em chave ou texto (``\\u0000``), sem substituto UTF-16
    isolado e sem aninhar além de ``MAX_JSON_DEPTH`` níveis."""
    pilha: list[tuple[Any, int]] = [(valor, 0)]
    while pilha:
        atual, nivel = pilha.pop()
        if nivel > MAX_JSON_DEPTH:
            raise ValueError(f"aninhado além de {MAX_JSON_DEPTH} níveis")
        if isinstance(atual, float) and not math.isfinite(atual):
            raise ValueError("não aceita NaN nem Infinity")
        elif isinstance(atual, str):
            if "\x00" in atual:
                raise ValueError("não pode conter o caractere NUL (\\u0000)")
            if not _utf8_valido(atual):
                raise ValueError("texto com substituto UTF-16 isolado (não é UTF-8)")
        elif isinstance(atual, dict):
            for chave, v in atual.items():
                if "\x00" in chave:
                    raise ValueError("chave com o caractere NUL (\\u0000)")
                if not _utf8_valido(chave):
                    raise ValueError(
                        "chave com substituto UTF-16 isolado (não é UTF-8)"
                    )
                pilha.append((v, nivel + 1))
        elif isinstance(atual, list):
            pilha.extend((v, nivel + 1) for v in atual)


def versioned_path(original_path: str, sha: str) -> str:
    """Caminho imutável do objeto: ``_versoes/<fonte>/<sha256><sufixo>``."""
    rel = original_path.lstrip("/")
    source = rel.split("/", 1)[0]
    return f"{VERSIONS_DIR}/{source}/{sha}{PurePosixPath(rel).suffix}"


def is_versioned(path: str) -> bool:
    """Diz se o caminho é do depósito imutável por conteúdo."""
    return path.lstrip("/").startswith(f"{VERSIONS_DIR}/")
