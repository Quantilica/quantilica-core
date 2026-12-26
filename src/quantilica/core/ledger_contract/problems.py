"""Problem Details (RFC 9457) do contrato do ledger: modelo e tipos de erro."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

#: Base das URIs ``type`` dos Problem Details (a mesma do portal).
PROBLEM_TYPE_BASE = "https://docs.quantilica.com/problems/"

#: Tipo de mídia das respostas de erro.
PROBLEM_MEDIA_TYPE = "application/problem+json"

#: Vocabulário usado pelo servidor do ledger (sufixo do ``type``).
PROBLEM_TYPES: tuple[str, ...] = (
    "unauthorized",
    "forbidden",
    "bad-request",
    "validation-error",
    "not-found",
    "method-not-allowed",
    "conflict",
    "payload-too-large",
    "batch-too-large",
    "service-unavailable",
    "internal-error",
    "admin-api-not-configured",
)


class FieldError(BaseModel):
    """Erro de corpo: aponta o item (``index``, só em lotes) e o campo."""

    model_config = ConfigDict(extra="forbid")

    index: int | None = None
    field: str
    message: str


class QueryError(BaseModel):
    """Erro de parâmetro de query ou de caminho (``loc``, ``type`` e ``msg``)."""

    model_config = ConfigDict(extra="forbid")

    loc: list[str | int]
    msg: str
    type: str


class ProblemDetails(BaseModel):
    """Corpo de toda recusa: campos padrão mais os extras que o cliente lê."""

    model_config = ConfigDict(extra="forbid")

    type: str
    title: str
    status: int = Field(ge=400, le=599)
    detail: str
    instance: str | None = None
    errors: list[FieldError | QueryError] | None = None
    lease: dict[str, Any] | None = None
    signature: str | None = None
    limit: int | None = None
    max_ttl_seconds: int | None = None

    @field_validator("type")
    @classmethod
    def _type_com_a_base(cls, value: str) -> str:
        if not value.startswith(PROBLEM_TYPE_BASE) or value == PROBLEM_TYPE_BASE:
            raise ValueError(f"type deve ser uma URI sob {PROBLEM_TYPE_BASE}")
        return value

    @property
    def type_suffix(self) -> str:
        """O que vem depois da base (``not-found``, ``conflict``...)."""
        return self.type.removeprefix(PROBLEM_TYPE_BASE)
