"""Limites padrão do contrato do ledger (sem pydantic)."""

from __future__ import annotations

from dataclasses import dataclass

#: Teto rígido de itens por lote: no máximo 500 arquivos por transação.
BATCH_HARD_CAP = 500


@dataclass(frozen=True, slots=True)
class Limits:
    """Limites de uma instância do servidor do ledger."""

    batch_max_items: int = 200
    batch_max_payload_bytes: int = 4 * 1024 * 1024
    lookup_max_items: int = 5000
    lease_default_s: int = 900
    lease_max_s: int = 7200

    def __post_init__(self) -> None:
        if not 1 <= self.batch_max_items <= BATCH_HARD_CAP:
            raise ValueError(
                f"batch_max_items deve ficar entre 1 e {BATCH_HARD_CAP}: "
                f"{self.batch_max_items}"
            )
        if self.lease_default_s > self.lease_max_s:
            raise ValueError("lease_default_s não pode passar de lease_max_s")


DEFAULT_LIMITS = Limits()
