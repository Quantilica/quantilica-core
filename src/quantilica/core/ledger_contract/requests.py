"""Entradas da API do ledger (pydantic): tudo validado antes de tocar no banco.

Datas exigem fuso (``Z`` ou deslocamento): a hora do evento no cliente decide a ordem da
versão vigente, e uma data sem fuso seria ambígua. Campos desconhecidos são recusados
(``extra="forbid"``), como no contrato da telemetria dos fetchers.
"""

from __future__ import annotations

import datetime as dt
import uuid
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

from quantilica.core.ledger import normalize_path, normalize_sha256
from quantilica.core.ledger_contract._text import check_json_text, versioned_path


def _com_fuso(value: dt.datetime) -> dt.datetime:
    if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
        raise ValueError("a data precisa de fuso (use Z ou um deslocamento)")
    try:
        return value.astimezone(dt.UTC)
    except OverflowError:
        raise ValueError("data fora do intervalo aceito") from None


def _evento_plausivel(value: dt.datetime) -> dt.datetime:
    """Hora de evento do cliente: com fuso, depois de 2000 e no máximo 1 h no futuro."""
    value = _com_fuso(value)
    if value < _PRIMEIRO_EVENTO:
        raise ValueError("observed_at anterior a 2000-01-01")
    if value > dt.datetime.now(dt.UTC) + _FOLGA_DO_RELOGIO:
        raise ValueError("observed_at mais de 1 hora no futuro (relógio do cliente?)")
    return value


_PRIMEIRO_EVENTO = dt.datetime(2000, 1, 1, tzinfo=dt.UTC)
_FOLGA_DO_RELOGIO = dt.timedelta(hours=1)
AwareDatetime = Annotated[dt.datetime, AfterValidator(_com_fuso)]
EventDatetime = Annotated[dt.datetime, AfterValidator(_evento_plausivel)]
Text = Annotated[str, Field(max_length=8192)]
ShortText = Annotated[str, Field(max_length=512)]
Count = Annotated[int, Field(ge=0, le=2**62)]
Int32 = Annotated[int, Field(ge=-(2**31), le=2**31 - 1)]


class _Entrada(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=False)

    @field_validator("*")
    @classmethod
    def _cabe_no_postgres(cls, value: Any) -> Any:
        """Recusa com 422 (apontando o campo) o que o Postgres recusaria com 500.

        Texto com ``\\u0000`` ou substituto UTF-16 isolado, e JSON com NaN/Infinity ou
        NUL em chave ou texto (``jsonb`` não os guarda). É a mesma validação da
        telemetria dos fetchers (``check_json_text``); vale para todo campo de
        toda entrada do ledger, inclusive o ``manifest`` e os demais JSON.
        """
        check_json_text(value)
        return value


class RunIn(_Entrada):
    """Abertura de uma execução (idempotente por ``run_uid``)."""

    run_uid: uuid.UUID
    fetcher: str = Field(min_length=1, max_length=128)
    command: str = Field(min_length=1, max_length=256)
    slug: str = Field(default="", max_length=256)
    started_at: AwareDatetime | None = None
    hostname: ShortText | None = None
    git_sha: ShortText | None = None
    log_path: Text | None = None
    details: dict[str, Any] | None = None


class RunClose(_Entrada):
    """Fechamento de uma execução (``PATCH runs/{run_uid}``)."""

    status: Literal["success", "failed"]
    finished_at: AwareDatetime | None = None
    exit_code: Int32 | None = None
    duration_s: Annotated[int, Field(ge=0, le=2**31 - 1)] | None = None
    details: dict[str, Any] | None = None


class BatchItem(_Entrada):
    """Uma versão de arquivo coletada, para ``POST batch`` e ``POST batch/plan``."""

    event_id: uuid.UUID
    observed_at: EventDatetime
    run_uid: uuid.UUID | None = None
    source_id: str = Field(min_length=1, max_length=128)
    dataset_id: str = Field(default="", max_length=256)
    original_path: str = Field(min_length=1, max_length=4096)
    sha256: str
    size_bytes: Count
    url: Text = ""
    etag: Text | None = None
    last_modified: AwareDatetime | None = None
    manifest: dict[str, Any] | None = None
    ext: Annotated[str, Field(max_length=32)] | None = None
    fingerprint: dict[str, Any] | None = None
    source_meta: dict[str, Any] | None = None
    verified: bool = False
    gdrive_path: Text | None = None
    source_modified_at: AwareDatetime | None = None
    #: Procedência da data (texto livre como a coluna dos workers; os valores usuais
    #: são header, mdtm, list, api, catalogo, nome, coleta e legado). Até 32 caracteres,
    #: sem caracteres de controle.
    modified_source: Annotated[str, Field(min_length=1, max_length=32)] | None = None
    content_type: ShortText | None = None
    content_length: Count | None = None
    requested_url: Text | None = None
    server_date: AwareDatetime | None = None

    @field_validator("original_path")
    @classmethod
    def _caminho(cls, value: str) -> str:
        return normalize_path(value)

    @field_validator("sha256")
    @classmethod
    def _sha(cls, value: str) -> str:
        return normalize_sha256(value)

    @field_validator("modified_source")
    @classmethod
    def _procedencia(cls, value: str | None) -> str | None:
        if value is not None and any(ord(c) < 32 or ord(c) == 127 for c in value):
            raise ValueError("modified_source não aceita caracteres de controle")
        return value

    @field_validator("gdrive_path")
    @classmethod
    def _caminho_fisico(cls, value: str | None) -> str | None:
        return None if value is None else normalize_path(value)

    @model_validator(mode="after")
    def _confere(self) -> BatchItem:
        if self.verified and not self.gdrive_path:
            raise ValueError(
                "verified=true exige gdrive_path (onde o objeto foi gravado)"
            )
        if self.gdrive_path and not self.verified:
            raise ValueError("gdrive_path só vale com verified=true")
        if self.verified and self.gdrive_path not in (
            self.original_path,
            versioned_path(self.original_path, self.sha256),
        ):
            raise ValueError(
                "gdrive_path deve ser o original_path ou o caminho imutável "
                f"{versioned_path(self.original_path, self.sha256)} "
                "(o destino que POST batch/plan devolve)"
            )
        if self.modified_source is not None and self.source_modified_at is None:
            raise ValueError("modified_source exige source_modified_at")
        return self


class PlanItem(_Entrada):
    """Item de ``POST batch/plan``: só o par que decide (sem gravar nada)."""

    original_path: str = Field(min_length=1, max_length=4096)
    sha256: str

    @field_validator("original_path")
    @classmethod
    def _caminho(cls, value: str) -> str:
        return normalize_path(value)

    @field_validator("sha256")
    @classmethod
    def _sha(cls, value: str) -> str:
        return normalize_sha256(value)


class LookupIn(_Entrada):
    """``POST plan/lookup``: caminhos (e URLs de uma fonte) a consultar em lote."""

    paths: list[str] = Field(default_factory=list)
    urls: list[Text] = Field(default_factory=list)
    source_id: str | None = Field(default=None, max_length=128)
    manifest: bool = False

    @field_validator("paths")
    @classmethod
    def _caminhos(cls, value: list[str]) -> list[str]:
        return [normalize_path(v) for v in value]

    @model_validator(mode="after")
    def _confere(self) -> LookupIn:
        if self.urls and not self.source_id:
            raise ValueError("urls exige source_id")
        return self


class LeaseAcquire(_Entrada):
    name: str = Field(min_length=1, max_length=256)
    holder: str = Field(min_length=1, max_length=256)
    ttl_seconds: Annotated[int, Field(ge=1)] | None = None
    details: dict[str, Any] | None = None


class LeaseRenew(_Entrada):
    holder: str = Field(min_length=1, max_length=256)
    ttl_seconds: Annotated[int, Field(ge=1)] | None = None


class ShaExclusionIn(_Entrada):
    reason: str = Field(min_length=1, max_length=2000)
    note: str | None = Field(default=None, max_length=4000)
    use_previous: bool = False

    @field_validator("reason")
    @classmethod
    def _motivo(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("o motivo é obrigatório")
        return value.strip()


class PathExclusionIn(_Entrada):
    original_path: str = Field(min_length=1, max_length=4096)
    sha256: str
    reason: str = Field(min_length=1, max_length=2000)
    note: str | None = Field(default=None, max_length=4000)

    @field_validator("original_path")
    @classmethod
    def _caminho(cls, value: str) -> str:
        return normalize_path(value)

    @field_validator("sha256")
    @classmethod
    def _sha(cls, value: str) -> str:
        return normalize_sha256(value)

    @field_validator("reason")
    @classmethod
    def _motivo(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("o motivo é obrigatório")
        return value.strip()


class ExceptionIn(_Entrada):
    """Exceção da auditoria do lake (caminho ou padrão fnmatch)."""

    path: str = Field(min_length=1, max_length=4096)
    motivo: str = Field(min_length=1, max_length=2000)
    source_id: str | None = Field(default=None, max_length=128)
    criado_por: str | None = Field(default=None, max_length=256)
    expira_em: str | None = Field(default=None, max_length=64)

    @field_validator("path")
    @classmethod
    def _caminho(cls, value: str) -> str:
        return normalize_path(value)

    @field_validator("motivo")
    @classmethod
    def _motivo(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("o motivo é obrigatório")
        return value.strip()


class ExceptionImportIn(_Entrada):
    """Importa o arquivo texto antigo (``text``: um caminho por linha, ``#``
    comenta)."""

    text: str = Field(min_length=1, max_length=2_000_000)
    motivo: str = Field(min_length=1, max_length=2000)
    source_id: str | None = Field(default=None, max_length=128)
    criado_por: str | None = Field(default=None, max_length=256)
    expira_em: str | None = Field(default=None, max_length=64)
