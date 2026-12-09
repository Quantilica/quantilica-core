"""Protocolo de renomeação do bruto: regra do fetcher e reescrita do manifesto.

Quando um fetcher muda o esquema de nomes (pastas, arquivos, ``dataset_id``), o
acervo já coletado precisa seguir. Cada fetcher expõe uma **regra** pelo grupo de
pontos de entrada :data:`ENTRY_POINT_GROUP` (``quantilica.renomeacoes``), com o id
do fetcher como nome e uma função como valor::

    def renomear(caminho: str) -> str | Renomeacao | None: ...

A função recebe o ``original_path`` relativo à raiz do bruto (``<fonte>/<pasta>/
<arquivo>``) e devolve o caminho novo, uma :class:`Renomeacao` (quando o
``dataset_id`` novo não é a pasta de primeiro nível) ou ``None`` (não muda).

Este módulo reúne só o que é comum a quem aplica a regra, sem I/O de rede nem
banco:

- :func:`load_rule`: acha a regra instalada do fetcher;
- :func:`resolve`: aplica a regra a um caminho e valida o resultado;
- :func:`rewrite_manifest`: reescrita pura do manifesto (``path``,
  ``dataset_id``, ``metadata.renomeacoes``), com a mesma semântica do ledger;
- :func:`rewrite_sidecar`: o mesmo, no ``<arquivo>.manifest.json`` do disco, de
  forma atômica.

Objetos em ``_versoes/`` (versões preservadas do bruto) nunca são caminho antigo
nem novo: só o manifesto deles é reescrito, e o aplicador cuida disso.
"""

from __future__ import annotations

import copy
import datetime as dt
import json
import os
from collections.abc import Callable
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path, PurePosixPath
from typing import Any

from .files import write_text_atomic
from .ledger import normalize_path

ENTRY_POINT_GROUP = "quantilica.renomeacoes"
"""Grupo de pontos de entrada das regras de renomeação (nome = id do fetcher)."""

VERSIONS_DIR = "_versoes"
"""Pasta das versões preservadas do bruto; nunca é caminho antigo nem novo."""

HISTORY_KEY = "renomeacoes"
"""Chave de ``metadata`` do manifesto que guarda o histórico de renomeações."""

__all__ = [
    "ENTRY_POINT_GROUP",
    "HISTORY_KEY",
    "VERSIONS_DIR",
    "Regra",
    "Renomeacao",
    "has_rename",
    "in_versions_dir",
    "load_rule",
    "resolve",
    "rewrite_manifest",
    "rewrite_sidecar",
]


@dataclass(frozen=True)
class Renomeacao:
    """Resultado de uma regra: o caminho novo e, se preciso, o ``dataset_id``.

    Sem ``dataset_id``, o novo é a pasta de primeiro nível abaixo da fonte (o
    segundo segmento do caminho).
    """

    caminho: str
    dataset_id: str | None = None


Regra = Callable[[str], "str | Renomeacao | None"]
"""Tipo da regra: ``renomear(caminho) -> str | Renomeacao | None``."""


def in_versions_dir(caminho: str) -> bool:
    """Diz se o caminho passa por uma pasta ``_versoes/`` (por segmento)."""
    return VERSIONS_DIR in PurePosixPath(str(caminho).replace("\\", "/")).parts


def load_rule(fetcher_id: str) -> Regra | None:
    """Carrega a regra de renomeação instalada para o fetcher.

    Procura, nos pontos de entrada do grupo :data:`ENTRY_POINT_GROUP`, o de nome
    ``fetcher_id``. Devolve ``None`` quando nenhum pacote instalado a declara; é
    erro o ponto de entrada existir e não carregar, ou não ser chamável.

    Raises:
        RuntimeError: Se dois pacotes declaram regra para o mesmo fetcher com
            alvos diferentes (a escolha seria arbitrária), ou se o alvo não é
            chamável.
    """
    found = [
        ep
        for ep in metadata.entry_points(group=ENTRY_POINT_GROUP)
        if ep.name == fetcher_id
    ]
    if not found:
        return None
    targets = {ep.value for ep in found}
    if len(targets) > 1:
        raise RuntimeError(
            f"Regra de renomeação ambígua para {fetcher_id!r}: "
            + ", ".join(sorted(targets))
        )
    rule = found[0].load()
    if not callable(rule):
        raise RuntimeError(
            f"A regra {found[0].value!r} de {fetcher_id!r} não é chamável"
        )
    return rule  # type: ignore[no-any-return]


def resolve(regra: Regra, caminho: str) -> Renomeacao | None:
    """Aplica a regra ao caminho e devolve a renomeação validada, ou ``None``.

    O caminho de entrada e o de saída passam por
    :func:`quantilica.core.ledger.normalize_path`. Devolve ``None`` quando a
    regra devolve ``None`` ou um caminho igual ao de entrada. O ``dataset_id`` que
    a regra não dá é o segundo segmento do caminho novo.

    Raises:
        ValueError: Entrada ou saída em ``_versoes/``; saída que muda de fonte
            (o primeiro segmento deve ser o mesmo); saída sem pasta de dataset
            (menos de três segmentos) quando a regra não informa o
            ``dataset_id``; tipo de retorno inesperado; caminho inválido para o
            ledger.
    """
    old = normalize_path(caminho)
    if in_versions_dir(old):
        raise ValueError(f"Objetos em {VERSIONS_DIR}/ não são renomeados: {old!r}")
    result = regra(old)
    if result is None:
        return None
    if isinstance(result, Renomeacao):
        raw_path, raw_dataset = result.caminho, result.dataset_id
    elif isinstance(result, str):
        raw_path, raw_dataset = result, None
    else:
        raise ValueError(f"A regra devolveu {type(result).__name__} para {old!r}")
    new = normalize_path(raw_path)
    if new == old:
        return None
    if in_versions_dir(new):
        raise ValueError(f"O caminho novo não pode estar em {VERSIONS_DIR}/: {new!r}")
    old_parts, new_parts = PurePosixPath(old).parts, PurePosixPath(new).parts
    if old_parts[0] != new_parts[0]:
        raise ValueError(f"A regra mudou de fonte: {old!r} -> {new!r}")
    dataset_id = raw_dataset.strip() if isinstance(raw_dataset, str) else raw_dataset
    if dataset_id is not None and not dataset_id:
        raise ValueError(f"dataset_id vazio para {old!r}")
    if dataset_id is None:
        if len(new_parts) < 3:
            raise ValueError(f"Sem pasta de dataset em {new!r}: informe o dataset_id")
        dataset_id = new_parts[1]
    return Renomeacao(new, dataset_id)


def _iso_utc(when: dt.datetime) -> str:
    if when.tzinfo is None:
        when = when.replace(tzinfo=dt.UTC)
    return when.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def has_rename(
    manifest: dict[str, Any], *, old_path: str, new_path: str, operation_id: str
) -> bool:
    """Diz se o histórico do manifesto já traz esta renomeação desta operação.

    Serve à retomada: reaplicar a mesma operação a um manifesto já reescrito não
    acrescenta uma segunda entrada em ``metadata.renomeacoes``.
    """
    meta = manifest.get("metadata")
    history = meta.get(HISTORY_KEY) if isinstance(meta, dict) else None
    if not isinstance(history, list):
        return False
    return any(
        isinstance(h, dict)
        and h.get("de") == old_path
        and h.get("para") == new_path
        and h.get("operacao") == str(operation_id)
        for h in history
    )


def _ends_at_segment(path: str, suffix: str) -> bool:
    """``path`` acaba em ``suffix`` numa fronteira de segmento (``/`` ou início)."""
    if not path.endswith(suffix):
        return False
    rest = path[: len(path) - len(suffix)]
    return rest == "" or rest.endswith("/")


def rewrite_manifest(
    manifest: dict[str, Any],
    *,
    old_path: str,
    new_path: str,
    new_dataset_id: str,
    operation_id: str,
    when: dt.datetime,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Devolve uma cópia do manifesto com a renomeação aplicada (função pura).

    Mesma semântica do ledger (``POST /api/v2/admin/ingest/renames``):

    - se ``path`` termina em ``old_path`` **numa fronteira de segmento** (o que
      antecede o sufixo é vazio ou termina em ``/``), esse sufixo vira
      ``new_path`` (o prefixo absoluto da máquina, quando há, fica); caso
      contrário ``path`` não muda;
    - ``dataset_id`` passa a ``new_dataset_id``;
    - ``metadata.renomeacoes`` (lista, criada se não existe) ganha
      ``{"de", "para", "em", "operacao"}``.

    ``metadata`` que não é objeto, ou ``metadata.renomeacoes`` que não é lista,
    **não é sobrescrito**: o histórico deixa de ser acrescentado (nada do que o
    manifesto já trazia se perde) e um aviso é anexado a ``warnings``. ``path`` e
    ``dataset_id`` ainda são reescritos nesse caso.

    ``sha256``, ``size_bytes``, validadores e demais campos não mudam. O
    manifesto de entrada não é alterado.

    Args:
        warnings: Lista opcional que recebe, em português, os avisos da
            reescrita (a API devolve o manifesto; os avisos saem por aqui, como
            no ``warnings`` do portal). ``None`` ignora os avisos.
    """
    out = copy.deepcopy(manifest)
    path = out.get("path")
    if isinstance(path, str) and _ends_at_segment(path, old_path):
        out["path"] = path[: len(path) - len(old_path)] + new_path
    out["dataset_id"] = new_dataset_id
    meta = out.get("metadata")
    if meta is None:
        meta = {}
        out["metadata"] = meta
    if not isinstance(meta, dict):
        if warnings is not None:
            warnings.append(
                "manifesto com metadata que não é um objeto: renomeação não "
                "registrada nele"
            )
        return out
    history = meta.get(HISTORY_KEY)
    if history is None:
        history = []
        meta[HISTORY_KEY] = history
    if not isinstance(history, list):
        if warnings is not None:
            warnings.append(
                "manifesto com metadata.renomeacoes que não é uma lista: renomeação "
                "não registrada nele"
            )
        return out
    history.append(
        {
            "de": old_path,
            "para": new_path,
            "em": _iso_utc(when),
            "operacao": str(operation_id),
        }
    )
    return out


def rewrite_sidecar(
    sidecar: Path | str,
    *,
    old_path: str,
    new_path: str,
    new_dataset_id: str,
    operation_id: str,
    when: dt.datetime,
    data: Path | str | None = None,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Reescreve o ``<arquivo>.manifest.json`` no lugar, de forma atômica.

    Lê o sidecar, aplica :func:`rewrite_manifest` e grava com o mesmo formato do
    ``DownloadManifest`` (JSON com chaves ordenadas e recuo de 2). Chame **depois**
    de mover o dado: o sidecar precisa ficar mais novo que o dado para que
    :func:`quantilica.core.manifests.trusted_sha256` continue confiando nele.
    Quando ``data`` é dado e o ``mtime`` do sidecar resultaria menor que o do
    dado, o do sidecar é empurrado para 1 s depois do dado.

    Returns:
        O manifesto reescrito.

    Raises:
        FileNotFoundError: Sidecar inexistente.
        ValueError: O sidecar não é um objeto JSON.
    """
    target = Path(sidecar)
    payload = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Manifesto inválido (não é objeto JSON): {target}")
    rewritten = rewrite_manifest(
        payload,
        old_path=old_path,
        new_path=new_path,
        new_dataset_id=new_dataset_id,
        operation_id=operation_id,
        when=when,
        warnings=warnings,
    )
    write_text_atomic(
        target,
        json.dumps(rewritten, ensure_ascii=False, indent=2, sort_keys=True),
    )
    if data is not None:
        try:
            data_mtime = Path(data).stat().st_mtime
            if target.stat().st_mtime <= data_mtime:
                stamp = data_mtime + 1.0
                os.utime(target, (stamp, stamp))
        except OSError:
            pass
    return rewritten
