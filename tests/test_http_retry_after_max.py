"""Teto para o ``Retry-After`` do servidor (e para a pausa do host)."""

import httpx2
import pytest

from quantilica.core.http import HostPolicy, HttpClient
from quantilica.core.ratelimit import HostGuard
from quantilica.core.retry import RetryError

URL = "https://example.org/dados.csv"


def _client(retry_after, **kwargs):
    def handler(request):
        return httpx2.Response(429, headers={"Retry-After": str(retry_after)})

    client = HttpClient(
        transport=httpx2.MockTransport(handler),
        attempts=3,
        retry_base_delay=0,
        jitter=0,
        **kwargs,
    )
    client.dormiu = []
    client._sleep = client.dormiu.append
    return client


def test_retry_after_gigante_falha_sem_dormir():
    client = _client(86_400)
    with pytest.raises(RetryError, match="Retry-After") as info:
        client.get(URL)
    assert client.dormiu == []
    assert "86400s" in str(info.value)


def test_retry_after_gigante_com_pausa_do_host_nao_bloqueia_o_host():
    client = _client(
        86_400,
        host_policies={"example.org": HostPolicy(min_interval=0, backoff_base=5.0)},
    )
    with pytest.raises(RetryError, match="Retry-After"):
        client.get(URL)
    assert client.dormiu == []
    assert client._guard_for(URL)._blocked_until == 0.0


def test_retry_after_dentro_do_teto_continua_sendo_respeitado():
    client = _client(120)
    with pytest.raises(RetryError):
        client.get(URL)
    assert client.dormiu == [120.0, 120.0]


def test_retry_after_max_configuravel_no_cliente():
    client = _client(86_400, retry_after_max=None)
    with pytest.raises(RetryError):
        client.get(URL)
    assert client.dormiu == [86_400.0, 86_400.0]


def test_guard_retry_after_acima_do_teto_nao_pausa_o_host():
    guard = HostGuard(0.0, backoff_base=5.0, retry_after_max=900.0)
    assert guard.register_429(86_400.0) == 86_400.0
    assert guard._blocked_until == 0.0
    assert guard._consecutive_429 == 0
    assert guard.register_429(60.0) == 60.0  # dentro do teto: pausa como sempre
    assert guard._blocked_until > 0.0


def test_guard_sem_teto_mantem_o_comportamento_anterior():
    guard = HostGuard(0.0, backoff_base=5.0)
    assert guard.register_429(86_400.0) == 86_400.0
    assert guard._blocked_until > 0.0
