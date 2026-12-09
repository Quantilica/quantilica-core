"""Gramática do identificador de dataset e verificações de ligação bruto-lake.

Funções puras (sem I/O e sem caminho de máquina) que implementam a norma do
identificador. Um mesmo nome percorre o ecossistema: o ``group`` do catálogo, a
pasta do bruto, a pasta do lake e a página ``docs/datasets/<id>.md``.

Quatro formas de relação entre bruto e lake são reconhecidas:

- **1:1**: a pasta do bruto tem o nome do dataset do lake;
- **coleção**: a pasta do bruto (a coleção) alimenta vários datasets, cada um
  chamado ``<coleção>`` (a tabela principal) ou ``<coleção>-<tabela>``;
- **parte**: várias pastas ``<dataset>-<parte>`` alimentam um só dataset;
- **variante**: sufixos gerados pelo conversor são datasets comuns e entram
  na declaração do conversor (verificada por :func:`check_declared_outputs`).

Todas as verificações devolvem uma lista de :class:`IdProblem`. Por padrão cada
achado é ``"warning"``; com ``strict=True`` passa a ``"error"``. Isso permite
adotar a regra em modo aviso e endurecê-la depois, sem mudar a assinatura.

Uso::

    from quantilica.core.identifiers import check_dataset_id

    for problem in check_dataset_id("rtn-anexos", source_id="rtn"):
        print(problem.rule, problem.message)

Regras de :func:`check_dataset_id`:

- ``gramatica``: o id casa :data:`DATASET_ID_PATTERN` (kebab em minúsculas);
- ``periodo``: o id não contém ano (quatro dígitos de 1900 a 2099). Não são
  período ``top5``, ``12-meses``, ``1-1`` nem ``v2``;
- ``repeticao``: os segmentos do id da fonte não aparecem em sequência
  contígua no id (``estoque-do-tesouro-direto`` na fonte ``tesouro-direto``);
- ``tamanho``: no máximo :data:`MAX_ID_LENGTH` caracteres, ou
  :data:`MAX_COLLECTION_TABLE_LENGTH` para ``<coleção>-<tabela>``;
- ``colecao``: com ``collection``, o id é a própria coleção ou começa por
  ``<coleção>-``, e a coleção passa pelas regras acima com o teto simples.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

__all__ = [
    "DATASET_ID_PATTERN",
    "MAX_COLLECTION_TABLE_LENGTH",
    "MAX_ID_LENGTH",
    "IdProblem",
    "check_dataset_id",
    "check_declared_outputs",
    "check_lake_linkage",
    "derive_alias",
    "entry_id",
]

DATASET_ID_PATTERN: str = r"^[a-z0-9]+(-[a-z0-9]+)*$"
MAX_ID_LENGTH: int = 40
MAX_COLLECTION_TABLE_LENGTH: int = 64

_ID_RE = re.compile(DATASET_ID_PATTERN)
_YEAR_RE = re.compile(r"(?<!\d)(19|20)\d{2}(?!\d)")


@dataclass(frozen=True)
class IdProblem:
    """Um achado sobre identificadores.

    ``subject`` é o id (ou o par, ou a pasta) avaliado; ``rule`` é uma de
    ``"gramatica"``, ``"periodo"``, ``"repeticao"``, ``"tamanho"``,
    ``"colecao"``, ``"ligacao"`` ou ``"declaracao"``; ``severity`` é
    ``"warning"`` ou ``"error"``.
    """

    subject: str
    rule: str
    message: str
    severity: str = "warning"

    def __str__(self) -> str:
        label = "AVISO" if self.severity == "warning" else "ERRO"
        return f"[{label}] {self.subject}: ({self.rule}) {self.message}"


def _contains_run(segments: list[str], needle: list[str]) -> bool:
    """``True`` se ``needle`` aparece em ``segments`` como sequência contígua."""
    n = len(needle)
    if n == 0 or n > len(segments):
        return False
    return any(segments[i : i + n] == needle for i in range(len(segments) - n + 1))


def check_dataset_id(
    dataset_id: str,
    *,
    source_id: str,
    collection: str | None = None,
    strict: bool = False,
) -> list[IdProblem]:
    """Verifica um id de dataset contra a gramática (ver o docstring do módulo).

    ``source_id`` é o id do fetcher (para a regra de repetição); ``collection``
    é a pasta-coleção quando o dataset é uma tabela de uma coleção. Devolve a
    lista de :class:`IdProblem` (vazia se o id estiver certo).
    """
    severity = "error" if strict else "warning"
    problems: list[IdProblem] = []

    def add(subject: str, rule: str, message: str) -> None:
        problems.append(IdProblem(subject, rule, message, severity))

    if not _ID_RE.match(dataset_id):
        add(
            dataset_id,
            "gramatica",
            f"fora da gramática {DATASET_ID_PATTERN} (minúsculas, dígitos e hífen)",
        )

    year = _YEAR_RE.search(dataset_id)
    if year:
        add(
            dataset_id,
            "periodo",
            f"contém período ({year.group(0)}); use o nome da metodologia ou "
            "sufixo de versão (-v1, -v2)",
        )

    source_segments = [s for s in source_id.split("-") if s]
    if source_segments and _contains_run(dataset_id.split("-"), source_segments):
        add(dataset_id, "repeticao", f"repete o id da fonte ({source_id!r})")

    is_table = collection is not None and dataset_id != collection
    limit = MAX_COLLECTION_TABLE_LENGTH if is_table else MAX_ID_LENGTH
    if len(dataset_id) > limit:
        add(
            dataset_id,
            "tamanho",
            f"{len(dataset_id)} caracteres; o máximo é {limit}",
        )

    if collection is not None and is_table:
        if not dataset_id.startswith(f"{collection}-"):
            add(
                dataset_id,
                "colecao",
                f"não começa por '{collection}-' (nem é a própria coleção)",
            )
        problems.extend(
            check_dataset_id(collection, source_id=source_id, strict=strict)
        )
    return problems


def derive_alias(dataset_id: str) -> str:
    """Nome da view SQL do dataset: o id com ``-`` trocado por ``_``."""
    return dataset_id.replace("-", "_")


def entry_id(
    folder: str, partition_token: str | None = None, slug: str | None = None
) -> str:
    """Id de uma entrada de coleta: ``<pasta>[_<token>][_<slug>]``.

    É o nome do arquivo bruto sem o carimbo ``@`` e sem a extensão, o mesmo que
    :func:`quantilica.core.lake.file_key` devolve para
    ``build_stamped_filename(folder, token, slug, ext=...)``. Partes vazias
    (``None`` ou ``""``) são omitidas.
    """
    return "_".join(p for p in (folder, partition_token, slug) if p)


def check_lake_linkage(
    raw_dirs: Iterable[str],
    lake_datasets: Iterable[str],
    *,
    collections: Mapping[str, Iterable[str]] | None = None,
    parts: Mapping[str, Iterable[str]] | None = None,
    strict: bool = False,
) -> list[IdProblem]:
    """Confere a ligação entre as pastas do bruto e os datasets do lake.

    Todo dataset do lake liga-se ao bruto por uma de três vias: igualdade com
    uma pasta (1:1); declaração numa coleção (``collections``: pasta-coleção ->
    datasets do lake; o id é a coleção ou começa por ``<coleção>-``); ou partes
    declaradas (``parts``: dataset -> pastas-parte, cada uma começando por
    ``<dataset>-`` e existindo em ``raw_dirs``). Toda pasta do bruto liga-se a
    algum dataset, exceto as que começam por ``_`` (``_documentacao``,
    ``_auxiliar``). Aponta os dois sentidos.
    """
    severity = "error" if strict else "warning"
    problems: list[IdProblem] = []

    def add(subject: str, message: str) -> None:
        problems.append(IdProblem(subject, "ligacao", message, severity))

    raw = set(raw_dirs)
    lake = set(lake_datasets)
    coll = {str(k): sorted(set(v)) for k, v in (collections or {}).items()}
    part_map = {str(k): sorted(set(v)) for k, v in (parts or {}).items()}

    # Declarações malformadas (apontadas uma vez, na origem).
    declared_coll_of: dict[str, list[str]] = {}
    for folder, datasets in sorted(coll.items()):
        if folder not in raw:
            add(folder, "coleção declarada sem pasta no bruto")
        for dataset in datasets:
            if dataset != folder and not dataset.startswith(f"{folder}-"):
                add(
                    f"{folder}/{dataset}",
                    f"dataset da coleção '{folder}' não é a coleção nem começa "
                    f"por '{folder}-'",
                )
            else:
                declared_coll_of.setdefault(dataset, []).append(folder)

    part_dirs: set[str] = set()
    declared_parts_ok: set[str] = set()
    for dataset, folders in sorted(part_map.items()):
        ok = bool(folders)
        for folder in folders:
            part_dirs.add(folder)
            if not folder.startswith(f"{dataset}-"):
                add(
                    f"{dataset}/{folder}",
                    f"pasta-parte não começa por '{dataset}-'",
                )
                ok = False
            elif folder not in raw:
                add(f"{dataset}/{folder}", "pasta-parte declarada sem pasta no bruto")
                ok = False
        if ok:
            declared_parts_ok.add(dataset)

    # Lake -> bruto.
    for dataset in sorted(lake):
        if (
            dataset in raw
            or dataset in declared_coll_of
            or dataset in declared_parts_ok
            or dataset in part_map
        ):
            continue
        add(dataset, "dataset do lake sem pasta, coleção ou partes no bruto")

    # Bruto -> lake.
    for folder in sorted(raw):
        if folder.startswith("_"):
            continue
        if folder in lake or folder in coll or folder in part_dirs:
            continue
        add(folder, "pasta do bruto sem dataset no lake")
    return problems


def check_declared_outputs(
    declared: Iterable[str], written: Iterable[str], *, strict: bool = False
) -> list[IdProblem]:
    """Compara os datasets declarados pelo conversor com os gravados.

    Aponta o dataset gravado e não declarado, e o declarado e nunca gravado.
    """
    severity = "error" if strict else "warning"
    declared_set = set(declared)
    written_set = set(written)
    problems = [
        IdProblem(d, "declaracao", "dataset gravado e não declarado", severity)
        for d in sorted(written_set - declared_set)
    ]
    problems.extend(
        IdProblem(d, "declaracao", "dataset declarado e nunca gravado", severity)
        for d in sorted(declared_set - written_set)
    )
    return problems
