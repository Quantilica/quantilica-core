"""Parâmetros de query e de caminho das rotas GET, DELETE e PUT com query.

Não existem como classes no portal (lá são ``Query(...)`` nos decoradores); os limites
são os dele. Parâmetros desconhecidos são ignorados, como no portal
(``extra="ignore"``).
Um ``limit`` acima de 50.000 é erro de validação, não é cortado: o corte do teto
configurado é problema do servidor, não do modelo.
"""

from __future__ import annotations

import uuid
from typing import Annotated

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from quantilica.core.ledger import normalize_path, normalize_sha256

__all__ = [
    "CurrentManyQuery",
    "CurrentQuery",
    "ExceptionDeleteQuery",
    "ExceptionsQuery",
    "ExclusionPathDeleteQuery",
    "ExclusionsQuery",
    "LatestVersionQuery",
    "LeaseListQuery",
    "LeaseNamePath",
    "LeaseReleaseQuery",
    "OrphansQuery",
    "PlanAcrossQuery",
    "RunPath",
    "ShaPath",
    "SourceCurrentQuery",
    "SourcePath",
    "split_sources",
]


def _sem_nul(value: str) -> str:
    if "\x00" in value:
        raise ValueError("não pode conter o caractere NUL (\\x00).")
    return value


#: Texto de caminho ou de query que vai ao banco: sem NUL (``sem_nul`` do portal).
#: Com limite de tamanho, a restrição vem sobre ``str``, antes do validador
#: (``Annotated[str, Field(...), AfterValidator(_sem_nul)]``): assim o erro de
#: tamanho tem o ``type`` e o ``msg`` do FastAPI (``string_too_short``).
Clean = Annotated[str, AfterValidator(_sem_nul)]


def split_sources(value: str) -> list[str]:
    """``"a, b,,c"`` vira ``["a", "b", "c"]`` (nomes sem espaços, sem vazios)."""
    return [n.strip() for n in value.split(",") if n.strip()]


class _Query(BaseModel):
    model_config = ConfigDict(
        extra="ignore", populate_by_name=True, str_strip_whitespace=False
    )


class _SourcesQuery(_Query):
    @staticmethod
    def _nao_vazio(value: str | None) -> str | None:
        if value is not None and not split_sources(value):
            raise ValueError("sources vazio")
        return value


# --- caminho -----------------------------------------------------------------------


class RunPath(_Query):
    run_uid: uuid.UUID


class SourcePath(_Query):
    source_id: Clean


class LeaseNamePath(_Query):
    """``{name:path}`` das rotas de concessão."""

    name: Clean


class ShaPath(_Query):
    """``{sha256}`` das rotas de exclusão por conteúdo (normalizado)."""

    sha256: str

    @field_validator("sha256")
    @classmethod
    def _normaliza(cls, value: str) -> str:
        return normalize_sha256(value)


# --- concessões --------------------------------------------------------------------


class LeaseListQuery(_Query):
    all_: bool = Field(default=False, alias="all")


class LeaseReleaseQuery(_Query):
    holder: Annotated[
        str, Field(min_length=1, max_length=256), AfterValidator(_sem_nul)
    ]


# --- plano e vigentes --------------------------------------------------------------


class PlanAcrossQuery(_SourcesQuery):
    sources: Annotated[str, Field(max_length=2000), AfterValidator(_sem_nul)] | None = (
        None
    )

    @field_validator("sources")
    @classmethod
    def _sources(cls, value: str | None) -> str | None:
        return cls._nao_vazio(value)

    @property
    def source_names(self) -> list[str] | None:
        return None if self.sources is None else split_sources(self.sources)


class CurrentQuery(_Query):
    """Parâmetros comuns das duas rotas de vigentes."""

    limit: Annotated[int, Field(ge=1, le=50000)] | None = None
    after: Annotated[str, Field(max_length=4096), AfterValidator(_sem_nul)] | None = (
        None
    )
    view: Annotated[str, Field(pattern="^(current|excluded)$")] = "current"
    manifest: bool = False
    signature: (
        Annotated[str, Field(max_length=128), AfterValidator(_sem_nul)] | None
    ) = None
    with_: Annotated[str | None, Field(pattern="^gdrive$", alias="with")] = None


class SourceCurrentQuery(CurrentQuery):
    """``GET sources/{id}/current`` (o ``source_id`` vem do caminho)."""


class CurrentManyQuery(CurrentQuery, _SourcesQuery):
    """``GET current?sources=a,b``."""

    sources: Annotated[
        str, Field(min_length=1, max_length=2000), AfterValidator(_sem_nul)
    ]

    @field_validator("sources")
    @classmethod
    def _sources(cls, value: str) -> str:
        return cls._nao_vazio(value) or value

    @property
    def source_names(self) -> list[str]:
        return split_sources(self.sources)


# --- leituras ----------------------------------------------------------------------


class LatestVersionQuery(_Query):
    source_id: Annotated[
        str, Field(min_length=1, max_length=128), AfterValidator(_sem_nul)
    ]
    dataset_id: Annotated[str, Field(max_length=256), AfterValidator(_sem_nul)] = ""
    verified_only: bool = False


class OrphansQuery(_Query):
    source_id: (
        Annotated[str, Field(max_length=128), AfterValidator(_sem_nul)] | None
    ) = None
    after: Annotated[str, Field(max_length=4096), AfterValidator(_sem_nul)] | None = (
        None
    )
    limit: Annotated[int, Field(ge=1, le=50000)] | None = None
    manifest: bool = False


# --- política ----------------------------------------------------------------------


class ExclusionsQuery(_Query):
    kind: Annotated[str, Field(pattern="^(sha|path)$")] | None = None
    limit: Annotated[int, Field(ge=1, le=1000)] = 200
    offset: Annotated[int, Field(ge=0, le=10**9)] = 0


class ExclusionPathDeleteQuery(_Query):
    original_path: Annotated[str, Field(min_length=1, max_length=4096)]
    sha256: Annotated[str, Field(min_length=1, max_length=128)]

    @model_validator(mode="after")
    def _normaliza(self) -> ExclusionPathDeleteQuery:
        self.original_path = normalize_path(self.original_path)
        self.sha256 = normalize_sha256(self.sha256)
        return self


class ExceptionsQuery(_Query):
    source_id: (
        Annotated[str, Field(max_length=128), AfterValidator(_sem_nul)] | None
    ) = None
    include_expired: bool = False


class ExceptionDeleteQuery(_Query):
    path: Annotated[str, Field(min_length=1, max_length=4096)]

    @field_validator("path")
    @classmethod
    def _normaliza(cls, value: str) -> str:
        return normalize_path(value)
