"""``quantilica.core.client.default_client``: configuração e variáveis de ambiente."""

from __future__ import annotations

import logging

import pytest

from quantilica.core import client as core_client
from quantilica.core.client import default_client
from quantilica.core.http import BROWSER_HEADERS, HttpClient

_VARIAVEIS = (
    "QUANTILICA_CA_BUNDLE",
    "QUANTILICA_SSL_VERIFY",
    "QUANTILICA_HTTP_ATTEMPTS",
    "QUANTILICA_HTTP_TIMEOUT",
    "QUANTILICA_HTTP_RETRY_DELAY",
    "QUANTILICA_HTTP_MAX_RESUMES",
)


@pytest.fixture(autouse=True)
def _ambiente_limpo(monkeypatch: pytest.MonkeyPatch) -> None:
    for nome in _VARIAVEIS:
        monkeypatch.delenv(nome, raising=False)


def test_padrao_do_ecossistema() -> None:
    c = default_client()
    assert isinstance(c, HttpClient)
    assert c.timeout == 180.0
    assert c.attempts == 5
    assert c.retry_base_delay == 2.0
    assert c.verify is True
    assert c.emulate_browser is True
    assert c.max_resumes == HttpClient().max_resumes
    assert c.headers["User-Agent"] == BROWSER_HEADERS["User-Agent"]
    assert c.headers["Accept-Encoding"] == "gzip, deflate"
    assert c.host_policies == {}


def test_variaveis_de_ambiente(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("QUANTILICA_HTTP_ATTEMPTS", "9")
    monkeypatch.setenv("QUANTILICA_HTTP_TIMEOUT", "12.5")
    monkeypatch.setenv("QUANTILICA_HTTP_RETRY_DELAY", "0.25")
    monkeypatch.setenv("QUANTILICA_HTTP_MAX_RESUMES", "7")
    c = default_client()
    assert (c.attempts, c.timeout, c.retry_base_delay, c.max_resumes) == (
        9,
        12.5,
        0.25,
        7,
    )


def test_max_resumes_em_branco_preserva_o_padrao_do_cliente(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("QUANTILICA_HTTP_MAX_RESUMES", "  ")
    assert default_client().max_resumes == HttpClient().max_resumes


def test_verificacao_tls_desligada_avisa(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("QUANTILICA_SSL_VERIFY", "0")
    with caplog.at_level(logging.WARNING, logger=core_client.logger.name):
        assert default_client().verify is False
    assert "TLS verification disabled" in caplog.text


def test_piso_de_timeout_sobe_o_padrao() -> None:
    assert default_client(min_timeout=300.0).timeout == 300.0


def test_piso_de_timeout_abaixo_do_padrao_nao_baixa() -> None:
    assert default_client(min_timeout=60.0).timeout == 180.0


def test_piso_de_timeout_nao_vale_quando_a_operacao_fixou_o_prazo(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("QUANTILICA_HTTP_TIMEOUT", "30")
    assert default_client(min_timeout=300.0).timeout == 30.0


def test_sem_piso_a_chamada_é_a_de_antes() -> None:
    a, b = default_client(), default_client(min_timeout=None)
    assert vars(a).keys() == vars(b).keys()
    assert (a.timeout, a.attempts, a.headers) == (b.timeout, b.attempts, b.headers)
