"""Toda exceção pública do pacote vai e volta por pickle (pool de processos)."""

from __future__ import annotations

import importlib
import inspect
import pickle
import pkgutil

import pytest

import quantilica.core
from quantilica.core import exceptions as base
from quantilica.core.docs import DocFormatError
from quantilica.core.http import (
    HttpStatusError,
    IncompleteDownloadError,
    MaintenancePageError,
    RetryableHttpStatusError,
)
from quantilica.core.lake_profile import DatasetSemPeriodoError
from quantilica.core.odata import ODataPaginationError
from quantilica.core.ratelimit import CircuitOpenError
from quantilica.core.registry import RegistryError
from quantilica.core.retry import RetryError


def _incompleto() -> IncompleteDownloadError:
    erro = IncompleteDownloadError("curto")
    erro.source = "etag"
    return erro


URL = "https://example.invalid/a.csv"
EXEMPLOS = [
    *(
        cls("algo falhou")
        for cls in (
            base.QuantilicaError,
            base.ConfigError,
            base.FetchError,
            base.CorruptPayloadError,
            base.InvalidPayloadSignatureError,
            base.EmptyPayloadError,
            base.TooManyRedirects,
            base.DeadlineExceededError,
            base.CkanError,
            base.ParseError,
            base.StorageError,
            base.MetadataError,
            base.ValidationError,
            ODataPaginationError,
            RegistryError,
            DatasetSemPeriodoError,
        )
    ),
    HttpStatusError(URL, 404),
    RetryableHttpStatusError(URL, 503, retry_after=7.5),
    MaintenancePageError(URL, 200),
    CircuitOpenError("example.invalid", 30.0),
    RetryError("desisti", attempts=2, errors=(HttpStatusError(URL, 500),)),
    DocFormatError(["falta o título", "tipo errado"]),
    _incompleto(),
]


def _comparavel(valor: object) -> object:
    """Exceções não se comparam por valor: compara tipo, mensagem e atributos."""
    if isinstance(valor, BaseException):
        return (
            type(valor),
            str(valor),
            _comparavel(valor.args),
            {k: _comparavel(v) for k, v in vars(valor).items()},
        )
    if isinstance(valor, list | tuple):
        return [_comparavel(v) for v in valor]
    return valor


@pytest.mark.parametrize("erro", EXEMPLOS, ids=lambda e: type(e).__name__)
def test_ida_e_volta(erro: BaseException) -> None:
    erro.add_note("nota")
    volta = pickle.loads(pickle.dumps(erro))
    assert _comparavel(volta) == _comparavel(erro)


def test_a_lista_cobre_todas_as_excecoes_publicas() -> None:
    publicas = set()
    for info in pkgutil.walk_packages(quantilica.core.__path__, "quantilica.core."):
        modulo = importlib.import_module(info.name)
        publicas |= {
            obj
            for nome, obj in vars(modulo).items()
            if inspect.isclass(obj)
            and issubclass(obj, BaseException)
            and obj.__module__.startswith("quantilica.core")
            and not nome.startswith("_")
        }
    assert publicas - {type(e) for e in EXEMPLOS} == set()


class _DeForaComArgumentos(base.FetchError):
    def __init__(self, recurso: str, *, vez: int) -> None:
        super().__init__(f"{recurso} falhou na vez {vez}")
        self.recurso = recurso
        self.vez = vez


def test_subclasse_de_quem_usa_o_pacote_tambem_volta() -> None:
    erro = _DeForaComArgumentos("x", vez=3)
    assert _comparavel(pickle.loads(pickle.dumps(erro))) == _comparavel(erro)
