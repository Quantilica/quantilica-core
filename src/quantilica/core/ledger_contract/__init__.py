"""Contrato do ledger: pedidos, respostas, query, erros, regras de texto e limites.

Importar este pacote não exige ``pydantic``. ``limits`` e ``_text`` funcionam sem ele;
os nomes dos modelos (``requests``, ``responses``, ``problems``, ``query``) são
resolvidos sob demanda e só então o ``pydantic`` é necessário (extra
``ledger-contract``).
"""

from __future__ import annotations

import importlib
from typing import Any

from ._text import check_json_text, is_versioned, versioned_path
from .limits import DEFAULT_LIMITS, Limits

_REQUESTS = (
    "AwareDatetime",
    "BatchItem",
    "Count",
    "EventDatetime",
    "ExceptionImportIn",
    "ExceptionIn",
    "Int32",
    "LeaseAcquire",
    "LeaseRenew",
    "LookupIn",
    "PathExclusionIn",
    "PlanItem",
    "RunClose",
    "RunIn",
    "ShaExclusionIn",
    "ShortText",
    "Text",
)

_PROBLEMS = (
    "PROBLEM_MEDIA_TYPE",
    "PROBLEM_TYPE_BASE",
    "PROBLEM_TYPES",
    "FieldError",
    "ProblemDetails",
    "QueryError",
)

_RESPONSES = (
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
    "PutResponse",
    "RunData",
    "RunGetResponse",
    "RunResponse",
    "SourcePlanModel",
    "SourcePlanResponse",
)

_QUERY = (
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
)

#: nome público -> módulo (relativo a este pacote) que o define.
_LAZY: dict[str, str] = {
    **{name: "requests" for name in _REQUESTS},
    **{name: "problems" for name in _PROBLEMS},
    **{name: "responses" for name in _RESPONSES},
    **{name: "query" for name in _QUERY},
}

__all__ = [
    "DEFAULT_LIMITS",
    "Limits",
    "check_json_text",
    "is_versioned",
    "versioned_path",
    *_LAZY,
]


def __getattr__(name: str) -> Any:
    module = _LAZY.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    try:
        mod = importlib.import_module(f"{__name__}.{module}")
    except ModuleNotFoundError as exc:
        if exc.name == "pydantic" or (exc.name or "").startswith("pydantic."):
            raise ImportError(
                "os modelos do contrato do ledger exigem o pydantic: instale "
                "`quantilica-core[ledger-contract]`"
            ) from exc
        raise
    value = getattr(mod, name)
    globals()[name] = value
    return value
