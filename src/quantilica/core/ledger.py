"""Regras puras do ledger do ingest: versão vigente e assinatura do plano.

O ledger registra cada arquivo bruto coletado (uma linha por versão). Este
módulo decide, sem banco e sem I/O, qual versão de cada arquivo é a **vigente**
de uma fonte e qual é a **assinatura** dessa lista, a que o build do lake
compara para saber se precisa rodar. Quem lê o ledger (a API do portal, os
workers) carrega as linhas e chama estas funções, de modo que todos chegam à
mesma resposta.

Regras da vigente (as mesmas do `lake-plan` dos workers):

1. Ordem: da mais nova para a mais antiga, pela hora do evento no cliente
   (`observed_at`) e, na falta dela, por `created_at`; empate pelo `id`.
2. Exclusões `use_previous` (por SHA-256) e exclusões por caminho
   (`caminho` + SHA-256) valem **antes** da escolha: a linha some e a versão
   anterior volta a valer. Sem anterior, o caminho sai da visão.
3. Por caminho, vale a linha mais nova que sobrou.
4. Entre os caminhos vigentes fica só a versão mais recente de cada arquivo
   (pasta + `file_key`, o carimbo `@AAAAMMDD` do nome): `quantilica.core.lake.
   select_current`. As fontes de seleção própria (`SELF_SELECTING_SOURCES`)
   pulam este passo e mantêm todos os caminhos.
5. As exclusões comuns (por SHA-256, sem `use_previous`) valem **depois** da
   escolha: a versão excluída fica de fora da lista servida e não faz a
   anterior voltar. Elas aparecem em `Selection.excluded`.

A assinatura é o SHA-256 da lista ordenada de `(caminho, sha256)` das versões
vigentes menos as exclusões comuns, uma por linha (`caminho<TAB>sha256<LF>`).
Ela tem de ser idêntica à de `workers.ingest.lake_sync.lake_plan`.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import Any, Literal
from urllib.parse import urlsplit

from .lake import file_key
from .lake import select_current as select_current_names

__all__ = [
    "SELF_SELECTING_SOURCES",
    "AppliedPathExclusion",
    "Exclusions",
    "LedgerVersion",
    "PathExclusion",
    "Selection",
    "ShaExclusion",
    "SourcePlan",
    "applied_path_exclusions",
    "normalize_path",
    "normalize_sha256",
    "pairs_signature",
    "plan_across_sources",
    "plan_by_source",
    "plan_signature",
    "select_current",
    "source_plan",
]

# Fontes cujo conversor declara `selects_versions = True`: a vigente vem do
# manifesto (não do carimbo no nome), então o ledger mantém todos os caminhos
# e não aplica o `select_current` por nome.
SELF_SELECTING_SOURCES = frozenset({"antt"})

Order = Literal["observed_at", "created_at"]

_SHA256_RE = re.compile(r"[0-9a-fA-F]{64}\Z")
_RESOURCE_UUID = re.compile(
    r"/resource/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/",
    re.IGNORECASE,
)
_NAME_STAMP = re.compile(r"@(\d{8})(?:T(\d{6}))?")
_EPOCH_MIN = datetime.min.replace(tzinfo=UTC)


def normalize_sha256(value: str) -> str:
    """SHA-256 em minúsculas e sem espaços; `ValueError` se não tiver 64 hex."""
    digest = str(value).strip().lower()
    if not _SHA256_RE.fullmatch(digest):
        raise ValueError(f"SHA-256 inválido: {value!r}")
    return digest


def normalize_path(value: str) -> str:
    """Caminho relativo do ledger, com `/` e sem `..`, raiz ou unidade.

    Barras invertidas viram `/`; espaços nas pontas saem. `ValueError` para
    caminho vazio, com byte nulo, absoluto, com `..` ou começando por `C:`.
    """
    text = str(value).strip().replace("\\", "/")
    path = PurePosixPath(text)
    if (
        not text
        or "\0" in text
        or path.is_absolute()
        or not path.parts
        or any(part == ".." for part in path.parts)
        or (path.parts and path.parts[0].endswith(":"))
    ):
        raise ValueError(f"Caminho relativo inválido no ledger: {value!r}")
    return path.as_posix()


@dataclass(frozen=True)
class LedgerVersion:
    """Uma linha do ledger (`ingest.file_version`) com o que a escolha precisa.

    `observed_at` é a hora do evento no cliente; `created_at`, a da gravação.
    `size_bytes` é o tamanho do artefato (a tabela `artifact`, por SHA-256),
    não o da linha. `payload` carrega o que o chamador quiser de volta (a
    linha original, o manifesto): não entra na comparação nem na escolha.
    """

    original_path: str
    sha256: str
    source_id: str
    url: str = ""
    size_bytes: int | None = None
    observed_at: datetime | None = None
    created_at: datetime | None = None
    id: int = 0
    payload: Any = field(default=None, compare=False, repr=False)


@dataclass(frozen=True)
class ShaExclusion:
    """Exclusão por conteúdo (`ingest.file_exclusion`)."""

    sha256: str
    use_previous: bool = False
    reason: str = ""


@dataclass(frozen=True)
class PathExclusion:
    """Exclusão escopada a um caminho (`ingest.file_exclusion_path`)."""

    original_path: str
    sha256: str
    reason: str = ""


@dataclass(frozen=True)
class Exclusions:
    """As exclusões do ledger, já normalizadas.

    `plain`: SHA-256 das exclusões comuns (valem depois da escolha).
    `use_previous`: SHA-256 que valem antes da escolha e devolvem a anterior.
    `paths`: pares (caminho relativo, SHA-256) das exclusões por caminho.
    """

    plain: frozenset[str] = frozenset()
    use_previous: frozenset[str] = frozenset()
    paths: frozenset[tuple[str, str]] = frozenset()
    path_reasons: Mapping[tuple[str, str], str] = field(
        default_factory=dict, compare=False, repr=False
    )

    @classmethod
    def build(
        cls,
        by_sha: Iterable[ShaExclusion] = (),
        by_path: Iterable[PathExclusion] = (),
    ) -> Exclusions:
        """Normaliza as linhas das duas tabelas de exclusão."""
        plain: set[str] = set()
        previous: set[str] = set()
        for item in by_sha:
            (previous if item.use_previous else plain).add(
                normalize_sha256(item.sha256)
            )
        reasons = {
            (normalize_path(p.original_path), normalize_sha256(p.sha256)): p.reason
            for p in by_path
        }
        return cls(
            plain=frozenset(plain),
            use_previous=frozenset(previous),
            paths=frozenset(reasons),
            path_reasons=reasons,
        )

    @property
    def all_shas(self) -> frozenset[str]:
        """Todo SHA-256 excluído por conteúdo, com ou sem `use_previous`."""
        return self.plain | self.use_previous


@dataclass(frozen=True)
class Selection:
    """Resultado de `select_current`, ordenado por caminho.

    `current`: as vigentes que o ledger serve (já sem as exclusões comuns).
    `excluded`: vigentes tiradas por exclusão comum, para quem as relata.
    `selected` junta as duas (o que `_latest_versions` dos workers devolve).
    """

    current: list[LedgerVersion]
    excluded: list[LedgerVersion]

    @property
    def selected(self) -> list[LedgerVersion]:
        return sorted([*self.current, *self.excluded], key=lambda v: v.original_path)


@dataclass(frozen=True)
class AppliedPathExclusion:
    """Exclusão por caminho que casou com uma versão de uma fonte."""

    path: str
    sha256: str
    reason: str
    source_id: str

    def to_dict(self) -> dict[str, str]:
        return {
            "path": self.path,
            "sha256": self.sha256,
            "reason": self.reason,
            "source_id": self.source_id,
        }


def _moment(value: datetime | None) -> datetime:
    if value is None:
        return _EPOCH_MIN
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value


def _order_key(order: Order) -> Callable[[LedgerVersion], tuple[datetime, int]]:
    def key(version: LedgerVersion) -> tuple[datetime, int]:
        stamp = version.created_at
        if order == "observed_at" and version.observed_at is not None:
            stamp = version.observed_at
        return _moment(stamp), version.id

    return key


def _resource_identity(path: str, url: str) -> tuple[str, str]:
    """Identidade do recurso de uma versão: o que a faz "o mesmo arquivo".

    Espelha a regra do conversor de seleção própria (antt): na mesma pasta, o id
    do recurso no CKAN (da URL) ou a URL sem consulta; sem URL, o nome sem
    carimbo (`file_key`). Versões de mesma identidade se substituem.
    """
    folder = PurePosixPath(path).parent.as_posix()
    text = (url or "").strip()
    if not text:
        return folder, "n:" + file_key(PurePosixPath(path).name).lower()
    match = _RESOURCE_UUID.search(text)
    if match:
        return folder, "r:" + match[1].lower()
    parts = urlsplit(text)
    normalized = (
        f"{parts.scheme.lower()}://{parts.netloc.lower()}{parts.path.rstrip('/')}"
    )
    return folder, "u:" + normalized


def _name_stamp(path: str) -> str:
    match = _NAME_STAMP.search(PurePosixPath(path).name)
    return f"{match[1]}{match[2] or '000000'}" if match else ""


def _drop_behind_excluded(
    own: Mapping[str, LedgerVersion], plain: Collection[str]
) -> dict[str, LedgerVersion]:
    """Fontes de seleção própria: exclusão comum da mais nova tira o recurso.

    O conversor dessas fontes converte a versão mais nova de cada recurso entre
    as que estão na visão. Se a mais nova foi excluída (sem `use_previous`), ela
    sai da visão e o conversor converteria a anterior, contrariando a regra geral
    (a exclusão comum faz o mês sumir). Aqui, quando todas as versões do carimbo
    mais novo de um recurso estão excluídas, as versões anteriores do mesmo
    recurso saem da lista; a excluída fica, para os consumidores a relatarem.
    """
    if not plain:
        return dict(own)
    groups: dict[tuple[str, str], list[LedgerVersion]] = {}
    for path, version in own.items():
        groups.setdefault(_resource_identity(path, version.url), []).append(version)
    drop: set[str] = set()
    for members in groups.values():
        newest = max(_name_stamp(v.original_path) for v in members)
        top = [v for v in members if _name_stamp(v.original_path) == newest]
        if all(v.sha256.lower() in plain for v in top):
            drop.update(
                v.original_path
                for v in members
                if _name_stamp(v.original_path) != newest
            )
    return {p: v for p, v in own.items() if p not in drop}


def select_current(
    versions: Iterable[LedgerVersion],
    exclusions: Exclusions | None = None,
    *,
    self_selecting: Collection[str] = SELF_SELECTING_SOURCES,
    order: Order = "observed_at",
) -> Selection:
    """Escolhe a versão vigente de cada arquivo (regras no docstring do módulo).

    `versions` deve ser o histórico completo das fontes pedidas. A escolha por
    nome (pasta + `file_key`) agrupa tudo o que recebe: para o resultado de uma
    fonte, passe só as versões dela (ou use `plan_by_source`). `order` diz por
    qual hora ordenar (`observed_at`, com `created_at` na falta dela, ou só
    `created_at`). Caminho ou SHA-256 inválido levanta `ValueError`. As
    versões devolvidas têm caminho e SHA-256 normalizados.
    """
    rules = exclusions or Exclusions()
    ordered = sorted(versions, key=_order_key(order), reverse=True)
    latest: dict[str, LedgerVersion] = {}
    for version in ordered:
        sha = version.sha256.lower()
        if sha in rules.use_previous:
            continue
        rel = normalize_path(version.original_path)
        if rules.paths and (rel, sha) in rules.paths:
            continue
        if rel not in latest:
            latest[rel] = replace(
                version, original_path=rel, sha256=normalize_sha256(version.sha256)
            )
    # A data no nome faz de cada versão um caminho próprio: entre os caminhos
    # vigentes fica só a versão mais recente de cada arquivo (pasta + file_key).
    own = {p: v for p, v in latest.items() if v.source_id in self_selecting}
    by_name = {p: v for p, v in latest.items() if p not in own}
    if own:
        own = _drop_behind_excluded(own, rules.plain)
    kept = set(select_current_names(by_name)) | set(own)
    chosen = [latest[path] for path in sorted(kept)]
    excluded_shas = rules.all_shas
    return Selection(
        current=[v for v in chosen if v.sha256 not in excluded_shas],
        excluded=[v for v in chosen if v.sha256 in excluded_shas],
    )


def applied_path_exclusions(
    versions: Iterable[LedgerVersion], exclusions: Exclusions
) -> list[AppliedPathExclusion]:
    """Exclusões por caminho que casam com versões do histórico dadas.

    Cada item é um trio (caminho, SHA-256, fonte) único, ordenado; é o rastro
    do que saiu da visão sem passar por `Selection.excluded`.
    """
    if not exclusions.paths:
        return []
    found: dict[tuple[str, str, str], AppliedPathExclusion] = {}
    for version in versions:
        try:
            key = (normalize_path(version.original_path), version.sha256.lower())
        except ValueError:
            continue
        if key in exclusions.paths:
            found[(*key, version.source_id)] = AppliedPathExclusion(
                path=key[0],
                sha256=key[1],
                reason=exclusions.path_reasons.get(key, ""),
                source_id=version.source_id,
            )
    return [found[k] for k in sorted(found)]


def pairs_signature(items: Iterable[tuple[str, str]]) -> str:
    """SHA-256 da lista ordenada de `(caminho, sha256)`, uma por linha."""
    digest = hashlib.sha256()
    for path, sha in sorted(items):
        digest.update(f"{path}\t{sha}\n".encode())
    return digest.hexdigest()


def plan_signature(current: Iterable[LedgerVersion]) -> str:
    """Assinatura do plano: a das vigentes que o ledger serve (`Selection.current`)."""
    return pairs_signature((v.original_path, v.sha256) for v in current)


@dataclass(frozen=True)
class SourcePlan:
    """Assinatura e contagens do vigente de uma fonte (uma entrada do lake-plan)."""

    source_id: str
    signature: str
    count: int
    size_bytes: int
    without_size: int
    excluded: int
    path_excluded: int

    def to_dict(self) -> dict[str, Any]:
        """As chaves e a ordem de cada fonte em `lake-plan --json`."""
        return {
            "signature": self.signature,
            "count": self.count,
            "size_bytes": self.size_bytes,
            "without_size": self.without_size,
            "excluded": self.excluded,
            "path_excluded": self.path_excluded,
        }


def source_plan(
    source_id: str,
    versions: Iterable[LedgerVersion],
    exclusions: Exclusions | None = None,
    *,
    self_selecting: Collection[str] = SELF_SELECTING_SOURCES,
    order: Order = "observed_at",
) -> SourcePlan:
    """Plano de uma fonte a partir do histórico dela (outras fontes são ignoradas).

    Fonte sem versões dá o plano vazio (contagens zero e assinatura da lista
    vazia).
    """
    rules = exclusions or Exclusions()
    own = [v for v in versions if v.source_id == source_id]
    chosen = select_current(own, rules, self_selecting=self_selecting, order=order)
    return SourcePlan(
        source_id=source_id,
        signature=plan_signature(chosen.current),
        count=len(chosen.current),
        size_bytes=sum(v.size_bytes or 0 for v in chosen.current),
        without_size=sum(1 for v in chosen.current if v.size_bytes is None),
        excluded=len(chosen.excluded),
        path_excluded=len(applied_path_exclusions(own, rules)),
    )


def plan_by_source(
    versions: Iterable[LedgerVersion],
    exclusions: Exclusions | None = None,
    *,
    sources: Collection[str] | None = None,
    self_selecting: Collection[str] = SELF_SELECTING_SOURCES,
    order: Order = "observed_at",
) -> dict[str, SourcePlan]:
    """Plano de cada fonte, calculado fonte a fonte (a escolha não mistura fontes).

    Com `sources`, devolve exatamente essas (a ausente fica com contagem zero),
    na ordem dada. Sem `sources`, as fontes que têm alguma vigente, em ordem
    alfabética.
    """
    rules = exclusions or Exclusions()
    grouped: dict[str, list[LedgerVersion]] = {}
    for version in versions:
        grouped.setdefault(version.source_id, []).append(version)
    names = list(dict.fromkeys(sources)) if sources is not None else sorted(grouped)
    plans = {
        name: source_plan(
            name,
            grouped.get(name, ()),
            rules,
            self_selecting=self_selecting,
            order=order,
        )
        for name in names
    }
    if sources is None:
        plans = {n: p for n, p in plans.items() if p.count or p.excluded}
    return plans


def plan_across_sources(
    versions: Iterable[LedgerVersion],
    exclusions: Exclusions | None = None,
    *,
    sources: Collection[str] | None = None,
    self_selecting: Collection[str] = SELF_SELECTING_SOURCES,
    order: Order = "observed_at",
) -> dict[str, SourcePlan]:
    """Plano com a escolha sobre todas as fontes juntas (o `lake-plan` sem filtro).

    Reproduz o `lake_plan` dos workers: um caminho que existe em duas fontes
    pertence à fonte da versão mais nova, e a escolha por nome (pasta +
    `file_key`) cruza fontes. Uma fonte cujo histórico inteiro foi absorvido
    por outra some do resultado (sem `sources`) ou fica com contagem zero (com
    `sources`, que também restringe o histórico às fontes pedidas). Para o
    plano de uma fonte isolada use `source_plan` ou `plan_by_source`.
    """
    rules = exclusions or Exclusions()
    wanted = list(dict.fromkeys(sources)) if sources is not None else None
    history = [v for v in versions if wanted is None or v.source_id in wanted]
    chosen = select_current(history, rules, self_selecting=self_selecting, order=order)
    names = (
        wanted if wanted is not None else sorted({v.source_id for v in chosen.selected})
    )
    applied = applied_path_exclusions(history, rules)
    plans: dict[str, SourcePlan] = {}
    for name in names:
        current = [v for v in chosen.current if v.source_id == name]
        plans[name] = SourcePlan(
            source_id=name,
            signature=plan_signature(current),
            count=len(current),
            size_bytes=sum(v.size_bytes or 0 for v in current),
            without_size=sum(1 for v in current if v.size_bytes is None),
            excluded=sum(1 for v in chosen.excluded if v.source_id == name),
            path_excluded=sum(1 for item in applied if item.source_id == name),
        )
    return plans
