"""Contrato do ledger: modelos de pedido, regras de texto e limites padrão.

Importar este pacote não exige ``pydantic``. ``limits`` e ``_text`` funcionam sem ele;
os nomes dos modelos (``requests``) são resolvidos sob demanda e só então o
``pydantic`` é necessário (extra ``ledger-contract``).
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

#: nome público -> módulo (relativo a este pacote) que o define.
_LAZY: dict[str, str] = {name: "requests" for name in _REQUESTS}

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
