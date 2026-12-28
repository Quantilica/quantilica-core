"""Modelos de resposta do contrato do ledger (todos ``extra="forbid"``).

Datas e UUIDs são ``str``: é o que vai no fio, e a suíte de contrato compara as datas
como texto, sem normalizar o formato. O servidor monta dicionários; estes modelos servem
para validar a forma nos testes, nos dois alvos (portal e servidor embutido).
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from quantilica.core.ledger_contract.problems import ProblemDetails

__all__ = [
    "BatchCounts",
    "BatchResponse",
    "BatchResultItem",
    "CurrentItem",
    "CurrentManyResponse",
    "CurrentMeta",
    "CurrentOneResponse",
    "DeletedException",
    "DeletedPath",
    "DeletedSha",
    "ExceptionItem",
    "ExceptionPutResponse",
    "ExceptionsMeta",
    "ExceptionsResponse",
    "ExclusionItem",
    "ExclusionsMeta",
    "ExclusionsResponse",
    "ImportedExceptions",
    "LatestVersion",
    "LatestVersionResponse",
    "Lease",
    "LeaseListResponse",
    "LeaseReleased",
    "LeaseResponse",
    "LookupResponse",
    "LookupUrlVersion",
    "LookupVersion",
    "OrphanPath",
    "OrphansMeta",
    "OrphansResponse",
    "OrphanVersion",
    "PlanAcrossResponse",
    "PlanResponse",
    "PlanResultItem",
    "ProblemDetails",
    "PutResponse",
    "RunData",
    "RunGetResponse",
    "RunResponse",
    "SourcePlanModel",
    "SourcePlanResponse",
]


class _Resposta(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --- execuções (rotas 1, 2, 25) -----------------------------------------------------


class RunData(_Resposta):
    id: int
    run_uid: str
    fetcher: str
    command: str
    slug: str | None
    started_at: str
    finished_at: str | None
    status: str
    exit_code: int | None
    hostname: str | None
    git_sha: str | None
    log_path: str | None
    duration_s: int | None
    details: dict[str, Any] | None
    received_at: str


class RunResponse(_Resposta):
    data: RunData
    created: bool


class RunGetResponse(_Resposta):
    data: RunData


# --- plano do lote (rota 3) ---------------------------------------------------------


class PlanResultItem(_Resposta):
    index: int
    original_path: str
    sha256: str
    action: Literal["skip", "alias", "upload"]
    gdrive_path: str | None
    diverted: bool
    reason: str | None


class PlanResponse(_Resposta):
    results: list[PlanResultItem]


# --- lote (rota 4) ------------------------------------------------------------------


class BatchResultItem(_Resposta):
    index: int
    event_id: str
    original_path: str
    sha256: str
    outcome: Literal["inserted", "duplicate", "alias"]
    replayed: bool
    verified: bool
    object_ok: bool
    version_id: int | None
    gdrive_path: str | None
    diverted_to: str | None
    healed: bool
    reobserved: bool
    repaired: bool
    warnings: list[str]


class BatchCounts(_Resposta):
    inserted: int
    duplicate: int
    alias: int
    replayed: int
    healed: int
    reobserved: int
    repaired: int


class BatchResponse(_Resposta):
    results: list[BatchResultItem]
    counts: BatchCounts


# --- concessões (rotas 5 a 8) -------------------------------------------------------


class Lease(_Resposta):
    name: str
    holder: str
    acquired_at: str
    renewed_at: str
    expires_at: str
    details: dict[str, Any] | None


class LeaseResponse(_Resposta):
    data: Lease


class LeaseListResponse(_Resposta):
    data: list[Lease]


class LeaseReleased(_Resposta):
    released: bool
    name: str


# --- consulta do plano (rota 9) -----------------------------------------------------


class LookupVersion(_Resposta):
    version_id: int
    sha256: str
    etag: str | None
    last_modified: str | None
    size_bytes: int | None
    created_at: str
    observed_at: str
    last_seen_at: str | None
    manifest: dict[str, Any] | None = None


class LookupUrlVersion(_Resposta):
    size_bytes: int | None
    created_at: str
    observed_at: str
    last_seen_at: str | None


class LookupResponse(_Resposta):
    paths: dict[str, list[LookupVersion]]
    urls: dict[str, list[LookupUrlVersion]]


# --- plano por fonte (rotas 10 e 11) ------------------------------------------------


class SourcePlanModel(_Resposta):
    """Uma entrada de ``lake-plan --json``."""

    signature: str
    count: int
    size_bytes: int
    without_size: int
    excluded: int
    path_excluded: int


class PlanAcrossResponse(_Resposta):
    generated_at: str
    sources: dict[str, SourcePlanModel]


class SourcePlanResponse(SourcePlanModel):
    source_id: str
    generated_at: str


# --- vigentes (rotas 12 e 13) -------------------------------------------------------


class CurrentItem(_Resposta):
    path: str
    sha256: str
    source_id: str
    size_bytes: int | None
    url: str | None
    dataset_id: str
    version_id: int
    observed_at: str | None
    gdrive_path: str | None
    gdrive_issue: str | None
    #: só vem com ``manifest=true`` (então pode ser ``null``).
    manifest: dict[str, Any] | None = None


class CurrentMeta(_Resposta):
    view: Literal["current", "excluded"]
    count: int
    total: int
    limit: int
    after: str | None
    next_after: str | None
    #: só com ``with=gdrive``.
    with_: Literal["gdrive"] | None = Field(default=None, alias="with")
    drive_token: str | None = None

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class CurrentOneResponse(SourcePlanModel):
    """Vigentes de uma fonte (``GET sources/{id}/current``)."""

    source_id: str
    generated_at: str
    data: list[CurrentItem]
    meta: CurrentMeta


class CurrentManyResponse(_Resposta):
    """Vigentes de várias fontes juntas (``GET current?sources=``)."""

    sources: list[str]
    signature: str
    plans: dict[str, SourcePlanModel]
    generated_at: str
    data: list[CurrentItem]
    meta: CurrentMeta


# --- última versão (rota 14) --------------------------------------------------------


class LatestVersion(_Resposta):
    version_id: int
    source_id: str
    dataset_id: str
    original_path: str
    sha256: str
    size_bytes: int | None
    url: str | None
    etag: str | None
    last_modified: str | None
    observed_at: str
    created_at: str
    verified: bool
    gdrive_path: str | None
    manifest: dict[str, Any]


class LatestVersionResponse(_Resposta):
    data: LatestVersion


# --- órfãos (rota 15) ---------------------------------------------------------------


class OrphanVersion(_Resposta):
    version_id: int
    sha256: str
    size_bytes: int | None
    source_id: str
    dataset_id: str
    url: str | None
    etag: str | None
    last_modified: str | None
    observed_at: str
    gdrive_path: str | None
    #: só vem com ``manifest=true``.
    manifest: dict[str, Any] | None = None


class OrphanPath(_Resposta):
    original_path: str
    versions: list[OrphanVersion]


class OrphansMeta(_Resposta):
    limit: int
    after: str | None
    count: int
    next_after: str | None


class OrphansResponse(_Resposta):
    data: list[OrphanPath]
    meta: OrphansMeta


# --- exclusões (rotas 16 a 20) ------------------------------------------------------


class ExclusionItem(_Resposta):
    kind: Literal["sha", "path"]
    sha256: str
    original_path: str | None
    reason: str
    note: str | None
    use_previous: bool
    created_at: str


class ExclusionsMeta(_Resposta):
    count: int
    total: int
    limit: int
    offset: int


class ExclusionsResponse(_Resposta):
    data: list[ExclusionItem]
    meta: ExclusionsMeta


class PutResponse(_Resposta):
    """Resposta de ``PUT exclusions/sha`` e ``PUT exclusions/path`` (201 ou 200)."""

    data: ExclusionItem
    created: bool


class DeletedSha(_Resposta):
    deleted: bool
    sha256: str


class DeletedPath(_Resposta):
    deleted: bool
    original_path: str
    sha256: str


# --- exceções (rotas 21 a 24) -------------------------------------------------------


class ExceptionItem(_Resposta):
    path: str
    source_id: str | None
    motivo: str
    criado_por: str
    criado_em: str
    expira_em: str | None
    vigente: bool


class ExceptionsMeta(_Resposta):
    count: int
    active_count: int
    sha256: str
    generated_at: str


class ExceptionsResponse(_Resposta):
    data: list[ExceptionItem]
    meta: ExceptionsMeta


class ExceptionPutResponse(_Resposta):
    data: ExceptionItem
    created: bool


class DeletedException(_Resposta):
    deleted: bool
    path: str


class ImportedExceptions(_Resposta):
    added: int
    existing: int
