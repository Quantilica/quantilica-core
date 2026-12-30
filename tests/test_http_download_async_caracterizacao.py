"""Caracterização de ``AsyncHttpClient.download_with_manifest`` e teste dourado.

Rede de segurança da divisão da versão assíncrona em etapas. Os cenários, o
servidor de mentira e o retrato do estado são os de
``test_http_download_caracterizacao.py`` (a versão síncrona); aqui o mesmo cenário
roda contra o cliente assíncrono e o resultado é comparado com
``fixtures/http_download_async_dourado.json``.

O que está gravado é o comportamento ATUAL do assíncrono, inclusive onde ele
diverge do síncrono (não obedece ``Retry-After`` do GET, não tem ``max_bytes``,
``expect_header``, ``allow_header_only`` nem ``deduplicate_by_sha256``, não
respeita o prazo do host nem confere o espaço em disco...). Este arquivo não
conserta nada. Os argumentos que o assíncrono não tem são omitidos do cenário e
listados em ``sem_equivalente``. Para regravar o dourado de propósito:
``QUANTILICA_REGERAR_DOURADO=1 pytest <este arquivo>``.
"""

from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import Any

import httpx2
import pytest
from test_http_download_caracterizacao import CENARIOS, REGERAR, executar

from quantilica.core.http import AsyncHttpClient, HttpClient

DOURADO = Path(__file__).parent / "fixtures" / "http_download_async_dourado.json"
DOURADO_SINCRONO = Path(__file__).parent / "fixtures" / "http_download_dourado.json"
DIVERGENCIAS = Path(__file__).parent / "fixtures" / "http_download_divergencias.json"

_obtidos: dict[str, Any] = {}


@pytest.fixture(scope="module")
def dourado():
    esperado = {} if REGERAR else json.loads(DOURADO.read_text(encoding="utf-8"))
    yield esperado
    if REGERAR:
        DOURADO.write_text(
            json.dumps(_obtidos, indent=1, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )


@pytest.mark.parametrize("nome", sorted(CENARIOS))
def test_cenario_bate_com_o_dourado_assincrono(
    nome: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dourado: dict
) -> None:
    obtido = executar(nome, tmp_path, monkeypatch, assincrono=True)
    if REGERAR:
        _obtidos[nome] = obtido
        return
    assert nome in dourado, f"cenário {nome} sem retrato no dourado assíncrono"
    assert obtido == dourado[nome]


def test_o_dourado_assincrono_nao_tem_cenario_orfao() -> None:
    if REGERAR:
        pytest.skip("regravando o dourado")
    esperado = json.loads(DOURADO.read_text(encoding="utf-8"))
    assert sorted(esperado) == sorted(CENARIOS)


def test_pedaco_vazio_do_corpo_e_ignorado(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dourado: dict
) -> None:
    """Um pedaço vazio entre os do corpo não muda o que fica em disco."""
    if REGERAR:
        pytest.skip("regravando o dourado")
    original = httpx2.Response.aiter_bytes

    async def com_vazios(self, chunk_size=None):
        async for pedaco in original(self, chunk_size):
            yield b""
            yield pedaco

    monkeypatch.setattr(httpx2.Response, "aiter_bytes", com_vazios)
    obtido = executar("novo_completo", tmp_path, monkeypatch, assincrono=True)
    assert obtido == dourado["novo_completo"]


def test_execucao_assincrona_e_deterministica(tmp_path: Path, monkeypatch) -> None:
    """Duas execuções do mesmo cenário dão o mesmo retrato."""
    nome = "retomada_206_completa_com_range_e_if_range"
    a = executar(nome, tmp_path / "a", monkeypatch, assincrono=True)
    b = executar(nome, tmp_path / "b", monkeypatch, assincrono=True)
    assert a == b


def test_o_assincrono_so_nao_tem_os_argumentos_documentados() -> None:
    """Os argumentos omitidos dos cenários são os que faltam ao assíncrono."""
    sincronos = set(inspect.signature(HttpClient.download_with_manifest).parameters)
    assincronos = set(
        inspect.signature(AsyncHttpClient.download_with_manifest).parameters
    )
    assert sincronos - assincronos == {
        "allow_header_only",
        "deduplicate_by_sha256",
        "expect_header",
        "max_bytes",
        "target_for_last_modified",
    }
    assert assincronos - sincronos == set()


def _como_sincrono(retrato: dict[str, Any]) -> dict[str, Any]:
    """O retrato sem o que só muda de nome: etapa do log, requisição e erro de retry."""
    texto = json.dumps(retrato, ensure_ascii=False)
    for assincrono, sincrono in (
        ("download-with-manifest-async", "download-with-manifest"),
        ("HTTP Request (Async)", "HTTP Request"),
        ("Async operation", "Operation"),
    ):
        texto = texto.replace(assincrono, sincrono)
    retrato = json.loads(texto)
    retrato.pop("sem_equivalente", None)
    return retrato


def test_o_assincrono_so_diverge_do_sincrono_onde_esta_documentado() -> None:
    """Fixa quais cenários têm retrato diferente nos dois dourados, e por quê.

    ``http_download_divergencias.json`` é o inventário das divergências conhecidas
    entre os dois clientes (cenário -> motivo): se um cenário entra ou sai dele, a
    divergência mudou e precisa de decisão.
    """
    if REGERAR:
        pytest.skip("regravando o dourado")
    sinc = json.loads(DOURADO_SINCRONO.read_text(encoding="utf-8"))
    asinc = json.loads(DOURADO.read_text(encoding="utf-8"))
    diferentes = sorted(n for n in sinc if _como_sincrono(asinc[n]) != sinc[n])
    inventario = json.loads(DIVERGENCIAS.read_text(encoding="utf-8"))
    assert diferentes == sorted(inventario)
