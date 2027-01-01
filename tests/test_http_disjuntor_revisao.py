"""Revisão adversarial do disjuntor e do limitador por host, pelo ``HttpClient`` real.

Cada teste nasce de um defeito achado na revisão (``provas.py``): relógio e sono
são dublês, o transporte é ``httpx2.MockTransport``; nada dorme de verdade nem
abre rede. Os testes com threads só esperam por eventos.
"""

import asyncio
import email.utils
import threading
import time

import httpx2
import pytest
from test_ratelimit import FakeClock

import quantilica.core.http as http_mod
import quantilica.core.http_async as http_async_mod
from quantilica.core import (
    AsyncHttpClient,
    CircuitOpenError,
    DeadlineExceededError,
    HostPolicy,
    HttpClient,
    MaintenancePageError,
)
from quantilica.core.exceptions import QuantilicaError
from quantilica.core.http import HttpStatusError, _parse_retry_after
from quantilica.core.retry import RetryError

HOST = "api.example.com"
URL = f"https://{HOST}/data"
MAINTENANCE = "<!DOCTYPE html><html>Serviço em manutenção</html>".encode()
HTML_429 = b"<html><body><h1>Limite de Requisicoes Excedido</h1></body></html>"


def _make(handler, policy=None, *, clock=None, policies=None, **kwargs):
    clock = clock or FakeClock()
    client = HttpClient(
        transport=httpx2.MockTransport(handler),
        host_policies=policies if policies is not None else {HOST: policy},
        jitter=0.0,
        **kwargs,
    )
    client._sleep = clock.sleep
    client._clock = clock
    return client, clock


def _breaker(client, url=URL):
    guard = client._guard_for(url)
    assert guard is not None
    return guard.breaker


def _trip(client, clock, cooldown):
    """Open the breaker with a 405, then let the cooldown elapse."""
    with pytest.raises(HttpStatusError):
        client.get(URL)
    assert _breaker(client).state == "open"
    clock.now += cooldown + 1
    assert _breaker(client).state == "half-open"


# --- 2: um 429 em breaker_statuses conta ---------------------------------------


def test_429_in_breaker_statuses_opens_the_breaker():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx2.Response(
            429, content=HTML_429, headers={"Content-Type": "text/html"}
        )

    policy = HostPolicy(
        min_interval=0.0, breaker_threshold=2, breaker_statuses=frozenset({429})
    )
    client, _ = _make(handler, policy, attempts=1)
    for _ in range(2):
        with pytest.raises(RetryError):
            client.get(URL)
    with pytest.raises(CircuitOpenError):
        client.get(URL)
    assert len(calls) == 2


def test_429_in_breaker_statuses_still_pauses_the_host():
    def handler(request):
        return httpx2.Response(429, content=HTML_429)

    policy = HostPolicy(
        min_interval=0.0,
        breaker_threshold=5,
        breaker_statuses=frozenset({429}),
        backoff_base=4.0,
    )
    client, clock = _make(handler, policy, attempts=2)
    with pytest.raises(RetryError):
        client.get(URL)
    assert clock.slept == [pytest.approx(4.0)]  # the pause is as before
    assert _breaker(client)._failures == 1  # and the failure was counted once


def test_429_outside_breaker_statuses_does_not_feed_the_breaker():
    def handler(request):
        return httpx2.Response(429)

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=1), attempts=1
    )
    for _ in range(3):
        with pytest.raises(RetryError):
            client.get(URL)
    assert _breaker(client).state == "closed"


# --- 3: o estado vai para o host que respondeu ---------------------------------


def _redirecting_handler(seen):
    def handler(request):
        seen.append(request.url.host)
        if request.url.host == "portal.example.gov":
            return httpx2.Response(
                302, headers={"Location": "https://cdn.example.gov/f.zip"}
            )
        return httpx2.Response(405)

    return handler


def test_both_hosts_with_policy_hear_the_answer():
    seen: list[str] = []
    policy = HostPolicy(min_interval=0.0, breaker_threshold=1)
    client, _ = _make(
        _redirecting_handler(seen),
        policies={"portal.example.gov": policy, "cdn.example.gov": policy},
        attempts=1,
    )
    with pytest.raises(HttpStatusError):
        client.get("https://portal.example.gov/download/x")
    assert seen == ["portal.example.gov", "cdn.example.gov"]
    assert _breaker(client, "https://cdn.example.gov/").state == "open"
    assert _breaker(client, "https://portal.example.gov/").state == "open"


def test_redirect_to_a_failing_cdn_stops_at_the_requested_host():
    """portal -> 302 -> CDN that answers 405: the portal's breaker holds the traffic."""
    seen: list[str] = []
    policy = HostPolicy(min_interval=0.0, breaker_threshold=2)
    client, _ = _make(
        _redirecting_handler(seen),
        policies={"portal.example.gov": policy, "cdn.example.gov": policy},
        attempts=1,
    )
    refused = 0
    for _ in range(10):
        try:
            client.get("https://portal.example.gov/download/x")
        except CircuitOpenError:
            refused += 1
        except HttpStatusError:
            pass
    assert seen.count("cdn.example.gov") == 2  # two sends reach the CDN, no more
    assert refused == 8
    assert _breaker(client, "https://portal.example.gov/").state == "open"


def test_429_of_the_cdn_pauses_the_requested_host_too():
    def handler(request):
        if request.url.host == "portal.example.gov":
            return httpx2.Response(
                302, headers={"Location": "https://cdn.example.gov/f.zip"}
            )
        return httpx2.Response(429)

    policy = HostPolicy(min_interval=0.0, backoff_base=60.0)
    client, clock = _make(
        handler,
        policies={"portal.example.gov": policy, "cdn.example.gov": policy},
        attempts=1,
    )
    with pytest.raises(RetryError):
        client.get("https://portal.example.gov/download/x")
    for host in ("portal.example.gov", "cdn.example.gov"):
        guard = client._guard_for(f"https://{host}/")
        assert guard is not None
        assert guard._blocked_until - clock.now == pytest.approx(60.0)


def test_probe_of_the_requested_host_is_closed_by_a_redirected_200():
    def handler(request):
        if request.url.host == "portal.example.gov":
            return httpx2.Response(
                302, headers={"Location": "https://cdn.example.gov/f.zip"}
            )
        return httpx2.Response(200, json=1)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(
        handler,
        policies={"portal.example.gov": policy, "cdn.example.gov": policy},
        attempts=1,
    )
    portal = "https://portal.example.gov/download/x"
    guard = client._guard_for(portal)
    assert guard is not None
    guard.register_down()
    clock.now += 31
    assert client.get_json(portal) == 1  # the probe went through the CDN
    assert _breaker(client, portal).state == "closed"  # and the portal heard it


def test_probe_of_the_requested_host_reopens_on_a_redirected_405():
    seen: list[str] = []
    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(
        _redirecting_handler(seen),
        policies={"portal.example.gov": policy, "cdn.example.gov": policy},
        attempts=1,
    )
    portal = "https://portal.example.gov/download/x"
    guard = client._guard_for(portal)
    assert guard is not None
    guard.register_down()
    clock.now += 31
    with pytest.raises(HttpStatusError):
        client.get(portal)
    assert _breaker(client, portal).state == "open"


def test_answer_of_a_host_without_policy_is_booked_to_the_requested_host():
    seen: list[str] = []
    policy = HostPolicy(min_interval=0.0, breaker_threshold=1)
    client, _ = _make(
        _redirecting_handler(seen),
        policies={"portal.example.gov": policy},
        attempts=1,
    )
    with pytest.raises(HttpStatusError):
        client.get("https://portal.example.gov/download/x")
    # Without a policy of its own the CDN's 405 stays with the portal (documented):
    assert _breaker(client, "https://portal.example.gov/").state == "open"


def test_the_host_that_answered_is_the_only_one_when_the_asked_host_has_none():
    seen: list[str] = []
    policy = HostPolicy(min_interval=0.0, breaker_threshold=1)
    client, _ = _make(
        _redirecting_handler(seen),
        policies={"cdn.example.gov": policy},
        attempts=1,
    )
    with pytest.raises(HttpStatusError):
        client.get("https://portal.example.gov/download/x")
    assert _breaker(client, "https://cdn.example.gov/").state == "open"
    assert client._guard_for("https://portal.example.gov/") is None


# --- 4: uma chamada lógica conta no máximo uma falha ----------------------------


def test_retries_of_one_call_count_a_single_failure():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx2.Response(
            503, content=MAINTENANCE, headers={"Content-Type": "text/html"}
        )

    policy = HostPolicy(min_interval=0.0, breaker_threshold=3)
    client, clock = _make(handler, policy, attempts=5, retry_base_delay=1.0)
    with pytest.raises(RetryError) as info:
        client.get(URL)
    assert len(calls) == 5  # the number of attempts is unchanged
    assert info.value.attempts == 5  # and so is the exception delivered
    assert clock.slept == [1.0, 2.0, 4.0, 8.0]
    breaker = _breaker(client)
    assert breaker.state == "closed"
    assert breaker._failures == 1
    for _ in range(2):  # three logical calls do open it
        with pytest.raises((RetryError, CircuitOpenError)):
            client.get(URL)
    assert breaker.state == "open"


def test_a_call_that_recovers_leaves_no_failure_behind():
    answers = [503, 503, 200]

    def handler(request):
        status = answers.pop(0)
        if status == 200:
            return httpx2.Response(200, json=1)
        return httpx2.Response(
            503, content=MAINTENANCE, headers={"Content-Type": "text/html"}
        )

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=3), attempts=5
    )
    assert client.get_json(URL) == 1
    assert _breaker(client)._failures == 0


def test_head_or_get_fallback_counts_one_failure_per_call():
    def handler(request):
        return httpx2.Response(405)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=3)
    client, _ = _make(handler, policy, attempts=4, retry_base_delay=0.0)
    with pytest.raises(HttpStatusError):
        client.head_or_get(URL)
    assert _breaker(client)._failures == 1  # the 405 of the GET; the HEAD is neutral


# --- 5: stream() com HTML de manutenção é neutro --------------------------------


def _stream_get(client, url):
    with client.stream("GET", url) as response:
        return response.read()


def test_stream_html_on_a_data_url_does_not_clear_the_count():
    mode = {"m": "405"}

    def handler(request):
        if mode["m"] == "405":
            return httpx2.Response(405)
        return httpx2.Response(
            200, content=MAINTENANCE, headers={"Content-Type": "text/html"}
        )

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=2), attempts=1
    )
    with pytest.raises(HttpStatusError):
        client.get(URL)
    breaker = _breaker(client)
    assert breaker._failures == 1
    mode["m"] = "html"
    assert _stream_get(client, URL + ".zip").startswith(b"<!DOCTYPE html>")
    assert breaker._failures == 1  # neutral: neither cleared nor raised


def test_stream_with_the_right_content_type_still_clears_the_count():
    mode = {"m": "405"}

    def handler(request):
        if mode["m"] == "405":
            return httpx2.Response(405)
        return httpx2.Response(
            200, content=b"PK", headers={"Content-Type": "application/zip"}
        )

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=2), attempts=1
    )
    with pytest.raises(HttpStatusError):
        client.get(URL)
    mode["m"] = "ok"
    _stream_get(client, URL + ".zip")
    assert _breaker(client)._failures == 0


def test_stream_html_does_not_close_a_half_open_circuit():
    mode = {"m": "405"}

    def handler(request):
        if mode["m"] == "405":
            return httpx2.Response(405)
        if mode["m"] == "html":
            return httpx2.Response(
                200, content=MAINTENANCE, headers={"Content-Type": "text/html"}
            )
        return httpx2.Response(
            200, content=b"PK", headers={"Content-Type": "application/zip"}
        )

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    _trip(client, clock, 30.0)
    mode["m"] = "html"
    _stream_get(client, URL + ".zip")
    breaker = _breaker(client)
    assert breaker.state == "half-open"  # not closed by an HTML page...
    mode["m"] = "ok"
    _stream_get(client, URL + ".zip")  # ...but the slot was freed: it probes again
    assert breaker.state == "closed"


def test_stream_html_on_a_page_url_is_normal():
    def handler(request):
        return httpx2.Response(
            200, content=b"<html>ok</html>", headers={"Content-Type": "text/html"}
        )

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=2), attempts=1
    )
    breaker = _breaker(client)
    breaker.record_failure()
    _stream_get(client, "https://api.example.com/index.html")
    assert breaker._failures == 0


# --- 6: 4xx fora de breaker_statuses é neutro -----------------------------------


def test_404_between_405s_does_not_hide_a_down_host():
    n = [0]

    def handler(request):
        n[0] += 1
        return httpx2.Response(405 if n[0] % 2 else 404)

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=2), attempts=1
    )
    for _ in range(3):
        try:
            client.get(URL)
        except CircuitOpenError:
            break
        except HttpStatusError:
            pass
    assert _breaker(client).state == "open"
    assert n[0] == 3  # 405, 404, 405


def test_404_still_resets_the_429_streak():
    answers = [429, 404, 429]

    def handler(request):
        return httpx2.Response(answers.pop(0))

    policy = HostPolicy(min_interval=0.0, breaker_threshold=5, backoff_base=4.0)
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(RetryError):
        client.get(URL)
    with pytest.raises(HttpStatusError):
        client.get(URL)
    clock.now += 100
    with pytest.raises(RetryError):
        client.get(URL)
    guard = client._guard_for(URL)
    assert guard is not None and guard._consecutive_429 == 1


def test_probe_that_gets_404_closes_the_circuit():
    answers = [405, 404, 200]

    def handler(request):
        status = answers.pop(0)
        return (
            httpx2.Response(status, json=1)
            if status == 200
            else httpx2.Response(status)
        )

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    _trip(client, clock, 30.0)
    with pytest.raises(HttpStatusError):
        client.get(URL)  # the probe gets a 404: the server is answering normally
    breaker = _breaker(client)
    assert breaker.state == "closed"
    assert client.get_json(URL) == 1


def test_only_404s_after_the_cooldown_do_not_keep_the_circuit_half_open():
    def handler(request):
        return httpx2.Response(405 if request.url.path == "/trip" else 404)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(HttpStatusError):
        client.get(f"https://{HOST}/trip")
    clock.now += 31
    for _ in range(5):
        with pytest.raises(HttpStatusError):  # never a CircuitOpenError
            client.get(f"https://{HOST}/missing")
    assert _breaker(client).state == "closed"


def test_404_when_closed_stays_neutral_for_the_count():
    def handler(request):
        return httpx2.Response(404)

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=3), attempts=1
    )
    breaker = _breaker(client)
    breaker.record_failure()
    with pytest.raises(HttpStatusError):
        client.get(URL)
    assert breaker._failures == 1  # not cleared, not raised


def test_probe_that_gets_a_403_block_page_reopens():
    def handler(request):
        if request.url.path == "/trip":
            return httpx2.Response(405)
        return httpx2.Response(
            403,
            content=b"<html>Access Denied</html>",
            headers={"Content-Type": "text/html"},
        )

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(HttpStatusError):
        client.get(f"https://{HOST}/trip")
    clock.now += 31
    with pytest.raises(HttpStatusError):
        client.get(URL)
    assert _breaker(client).state == "open"


def test_stream_probe_that_gets_a_403_stays_neutral():
    """A stream cannot tell a block page from a plain 403: no verdict."""

    def handler(request):
        return httpx2.Response(405 if request.url.path == "/trip" else 403)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(HttpStatusError):
        client.get(f"https://{HOST}/trip")
    clock.now += 31
    with pytest.raises(HttpStatusError):
        _stream_get(client, URL)
    breaker = _breaker(client)
    assert breaker.state == "half-open"
    assert breaker.enter()[1] is not None


def test_stream_html_probe_keeps_one_request_at_a_time_in_half_open():
    """Documented limit: HTML where data was asked is no verdict, even for the probe."""

    def handler(request):
        if request.url.path == "/trip":
            return httpx2.Response(405)
        return httpx2.Response(
            200, content=b"a;b\n1;2\n", headers={"Content-Type": "text/html"}
        )

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(HttpStatusError):
        client.get(f"https://{HOST}/trip")
    clock.now += 31
    for i in range(4):
        _stream_get(client, f"https://{HOST}/d{i}.csv")  # each one is the probe
    assert _breaker(client).state == "half-open"


def test_a_5xx_outside_breaker_statuses_does_not_open_the_circuit():
    n = [0]

    def handler(request):
        n[0] += 1
        return httpx2.Response(502, content=b"bad gateway")

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=2), attempts=3
    )
    for _ in range(4):
        with pytest.raises(RetryError):
            client.get(URL)
    assert n[0] == 12  # documented: list 502 in breaker_statuses to count it
    assert _breaker(client).state == "closed"


def test_a_5xx_listed_in_breaker_statuses_opens_it():
    def handler(request):
        return httpx2.Response(502, content=b"bad gateway")

    policy = HostPolicy(
        min_interval=0.0, breaker_threshold=2, breaker_statuses=frozenset({502})
    )
    client, _ = _make(handler, policy, attempts=1)
    for _ in range(2):
        with pytest.raises(RetryError):
            client.get(URL)
    assert _breaker(client).state == "open"


# --- meio-aberto pelo HttpClient real -------------------------------------------


def test_threads_racing_a_half_open_circuit_send_a_single_probe():
    n_threads = 12
    mode = {"m": "405"}
    started = threading.Event()
    release = threading.Event()
    sent: list[str] = []
    rejected_done = threading.Semaphore(0)

    def handler(request):
        sent.append(request.url.path)
        if mode["m"] == "405":
            return httpx2.Response(405)
        started.set()
        assert release.wait(timeout=20)
        return httpx2.Response(200, json=1)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    _trip(client, clock, 30.0)
    mode["m"] = "ok"
    outcomes: list[object] = []
    barrier = threading.Barrier(n_threads)

    def worker():
        barrier.wait(timeout=20)
        try:
            outcomes.append(client.get(URL).status_code)
        except CircuitOpenError as exc:
            outcomes.append(exc)
            rejected_done.release()

    threads = [threading.Thread(target=worker) for _ in range(n_threads)]
    for t in threads:
        t.start()
    assert started.wait(timeout=20)  # the probe is in flight
    for _ in range(n_threads - 1):  # everybody else was turned away, unsent
        assert rejected_done.acquire(timeout=20)
    assert _breaker(client).state == "half-open"
    release.set()
    for t in threads:
        t.join(timeout=20)
    assert sent.count("/data") == 2  # the tripping 405 and the one probe
    assert outcomes.count(200) == 1
    assert sum(isinstance(o, CircuitOpenError) for o in outcomes) == n_threads - 1
    assert _breaker(client).state == "closed"


def test_success_of_a_request_that_is_not_the_probe_does_not_close_the_circuit():
    gate_old = threading.Event()
    gate_probe = threading.Event()
    old_inside = threading.Event()
    probe_inside = threading.Event()
    results: dict[str, object] = {}

    def handler(request):
        path = request.url.path
        if path == "/trip":
            return httpx2.Response(405)
        if path == "/old":
            old_inside.set()
            assert gate_old.wait(timeout=20)
        if path == "/probe":
            probe_inside.set()
            assert gate_probe.wait(timeout=20)
        return httpx2.Response(200, json=1)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)

    def call(name):
        try:
            results[name] = client.get(f"https://{HOST}/{name}").status_code
        except Exception as exc:  # noqa: BLE001
            results[name] = exc

    old = threading.Thread(target=call, args=("old",))
    old.start()  # admitted while the circuit is closed, answers late
    assert old_inside.wait(timeout=20)
    with pytest.raises(HttpStatusError):
        client.get(f"https://{HOST}/trip")  # opens the circuit
    clock.now += 31
    probe = threading.Thread(target=call, args=("probe",))
    probe.start()
    assert probe_inside.wait(timeout=20)  # the half-open probe is in flight

    breaker = _breaker(client)
    gate_old.set()  # the old request now succeeds
    old.join(timeout=20)
    assert results["old"] == 200
    assert breaker.state == "half-open"  # a stranger's success is not the probe's
    assert breaker.enter()[0] > 0  # the probe slot is still taken

    gate_probe.set()
    probe.join(timeout=20)
    assert results["probe"] == 200
    assert breaker.state == "closed"  # only the probe closes it


def test_head_or_get_as_the_probe_head_405_is_neutral_then_get_200_closes():
    methods: list[str] = []
    mode = {"m": "405"}

    def handler(request):
        methods.append(request.method)
        if mode["m"] == "405" or request.method == "HEAD":
            return httpx2.Response(405)
        return httpx2.Response(200, content=b"x", headers={"Content-Length": "1"})

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    _trip(client, clock, 30.0)
    mode["m"] = "ok"
    methods.clear()
    breaker = _breaker(client)
    response = client.head_or_get(URL)
    assert response.status_code == 200
    assert methods == ["HEAD", "GET"]
    assert breaker.state == "closed"  # the GET was the probe that settled it


def test_head_405_alone_leaves_the_circuit_half_open():
    def handler(request):
        return httpx2.Response(405)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0)
    client, clock = _make(handler, policy, attempts=1)
    _trip(client, clock, 30.0)
    with pytest.raises(HttpStatusError):
        client.head(URL)
    breaker = _breaker(client)
    assert breaker.state == "half-open"
    assert breaker.enter()[1] is not None


# --- 7: depois do sono o disjuntor é reconsultado, pelo cliente -----------------


def test_request_that_slept_for_the_429_pause_is_not_sent_if_the_circuit_opened():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx2.Response(200, json=1)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1, backoff_base=10.0)
    client, clock = _make(handler, policy, attempts=1)
    guard = client._guard_for(URL)
    assert guard is not None
    guard.register_429(None)  # a 429 pauses the whole host for 10 s

    real_sleep = clock.sleep

    def sleep_and_fall(seconds):
        real_sleep(seconds)
        guard.register_down()  # another thread saw the host fall meanwhile

    client._sleep = sleep_and_fall
    with pytest.raises(CircuitOpenError):
        client.get(URL)
    assert calls == []  # it waited for the pause, looked again and did not send


# --- 9: o assíncrono obedece Retry-After ----------------------------------------


def test_async_request_honours_retry_after(monkeypatch):
    slept: list[float] = []
    seen = []

    async def fake_sleep(seconds):
        slept.append(seconds)

    real = http_async_mod.async_retry_call

    async def with_fake_sleep(func, **kwargs):
        kwargs["sleep"] = fake_sleep
        return await real(func, **kwargs)

    monkeypatch.setattr(http_async_mod, "async_retry_call", with_fake_sleep)

    async def handler(request):
        seen.append(1)
        if len(seen) == 1:
            return httpx2.Response(429, headers={"Retry-After": "30"})
        return httpx2.Response(200, json=1)

    async def go():
        client = AsyncHttpClient(
            transport=httpx2.MockTransport(handler), retry_base_delay=0.05
        )
        return await client.get(URL)

    assert asyncio.run(go()).status_code == 200
    assert slept == [30.0]


def test_async_request_refuses_a_retry_after_above_the_limit():
    async def handler(request):
        return httpx2.Response(503, headers={"Retry-After": "7200"})

    async def go():
        client = AsyncHttpClient(
            transport=httpx2.MockTransport(handler), retry_after_max=900.0
        )
        await client.get(URL)

    with pytest.raises(RetryError, match="Retry-After"):
        asyncio.run(go())


# --- 1: o assíncrono recusa o que não aplica ------------------------------------


def test_async_client_refuses_host_policies():
    with pytest.raises(ValueError, match="host_policies"):
        AsyncHttpClient(host_policies={HOST: HostPolicy()})


def test_async_client_refuses_min_interval():
    with pytest.raises(ValueError, match="min_interval"):
        AsyncHttpClient(min_interval=1.0)
    client = AsyncHttpClient()
    with pytest.raises(ValueError, match="min_interval"):
        client.min_interval = 2.0
    client.min_interval = 0  # zero is "no spacing", the truth
    assert client.min_interval == 0.0


def test_async_client_accepts_the_empty_defaults():
    client = AsyncHttpClient(min_interval=0.0, host_policies={})
    assert client.host_policies == {}


# --- 10: chaves de host_policies sem maiúsculas ----------------------------------


def test_policy_keys_are_matched_case_insensitively():
    def handler(request):
        return httpx2.Response(405)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1)
    client, _ = _make(handler, policies={"API.Example.com": policy}, attempts=1)
    assert set(client.host_policies) == {HOST}
    with pytest.raises(HttpStatusError):
        client.get(URL)
    with pytest.raises(CircuitOpenError):
        client.get(URL)


def test_port_and_scheme_are_not_part_of_the_policy_key():
    def handler(request):
        return httpx2.Response(405)

    policy = HostPolicy(min_interval=0.0, breaker_threshold=1)
    client, _ = _make(handler, policy, attempts=1)
    with pytest.raises(HttpStatusError):
        client.get(f"http://{HOST}:8080/x")
    assert _breaker(client).state == "open"  # documented: one state per host name


# --- 12: Retry-After não finito ---------------------------------------------------


@pytest.mark.parametrize(
    "raw",
    ["inf", "-inf", "+Infinity", "nan", "1e308", "Fri, 31 Dec 9999 23:59:59 GMT"],
)
def test_parse_retry_after_rejects_absurd_values(raw):
    assert _parse_retry_after(raw) is None


def test_parse_retry_after_keeps_the_legitimate_forms():
    assert _parse_retry_after("120") == 120.0
    assert _parse_retry_after("-5") == 0.0
    assert _parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT") == 0.0  # in the past
    future = email.utils.formatdate(time.time() + 40, usegmt=True)
    assert 30.0 < (_parse_retry_after(future) or 0.0) <= 41.0


def _retry_after_client(value, **kwargs):
    answers = [value]

    def handler(request):
        if answers:
            return httpx2.Response(429, headers={"Retry-After": answers.pop(0)})
        return httpx2.Response(200, json=1)

    policy = HostPolicy(min_interval=0.0, backoff_base=5.0)
    return _make(handler, policy, attempts=2, retry_after_max=None, **kwargs)


def test_infinite_retry_after_with_backoff_base_uses_the_base_backoff():
    client, clock = _retry_after_client("inf")
    assert client.get_json(URL) == 1
    assert clock.slept == [5.0]  # it did not block the host for ever


def test_negative_retry_after_with_backoff_base_uses_the_base_backoff():
    client, clock = _retry_after_client("-30")
    assert client.get_json(URL) == 1
    assert clock.slept == [5.0]


def test_http_date_retry_after_with_backoff_base_pauses_until_the_date():
    when = email.utils.formatdate(time.time() + 40, usegmt=True)
    client, clock = _retry_after_client(when)
    assert client.get_json(URL) == 1
    assert len(clock.slept) == 1
    assert 30.0 < clock.slept[0] <= 41.0


# --- 13: o prazo de request() ------------------------------------------------------


def test_request_deadline_raises_a_non_retryable_error():
    calls = []

    def handler(request):
        calls.append(request)
        clock.now += 0.15  # a slow answer
        return httpx2.Response(200, json=1)

    policy = HostPolicy(min_interval=0.0, deadline=0.1)
    client, clock = _make(handler, policy, attempts=3)
    with pytest.raises(DeadlineExceededError, match="deadline of 0.1s") as info:
        client.get(URL)
    assert len(calls) == 1  # not repeated, though attempts were left
    assert not isinstance(info.value, TimeoutError)
    assert not isinstance(info.value, RetryError)
    assert clock.slept == []


def test_request_deadline_counts_from_the_start_of_the_call():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx2.Response(503)  # fast, but the backoff eats the deadline

    policy = HostPolicy(min_interval=0.0, deadline=5.0)
    client, clock = _make(handler, policy, attempts=4, retry_base_delay=3.0)
    with pytest.raises(DeadlineExceededError):
        client.get(URL)
    # t=0 send, +3 s sleep, send; the next wait (6 s) does not fit in the 2 s
    # left: it is not slept, the call ends at once.
    assert len(calls) == 2
    assert clock.slept == [3.0]
    assert clock.now == pytest.approx(1003.0)


def test_request_deadline_lets_a_wait_that_fits_run():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx2.Response(503)

    policy = HostPolicy(min_interval=0.0, deadline=3.0)
    client, clock = _make(handler, policy, attempts=2, retry_base_delay=3.0)
    with pytest.raises(RetryError):  # slept the whole 3 s, which is the deadline
        client.get(URL)
    assert len(calls) == 2
    assert clock.slept == [3.0]


def test_request_without_deadline_sleeps_as_before():
    def handler(request):
        return httpx2.Response(503)

    client, clock = _make(
        handler, HostPolicy(min_interval=0.0), attempts=3, retry_base_delay=3.0
    )
    with pytest.raises(RetryError):
        client.get(URL)
    assert clock.slept == [3.0, 6.0]


def test_late_429_is_discarded_but_still_pauses_the_host():
    def handler(request):
        clock.now += 0.15  # the answer arrives after the deadline
        return httpx2.Response(429)

    policy = HostPolicy(min_interval=0.0, deadline=0.1, backoff_base=10.0)
    client, clock = _make(handler, policy, attempts=3)
    with pytest.raises(DeadlineExceededError):
        client.get(URL)
    guard = client._guard_for(URL)
    assert guard is not None
    assert guard._blocked_until - clock.now == pytest.approx(10.0 - 0.0)
    assert guard._consecutive_429 == 1


def test_late_405_still_counts_for_the_breaker():
    def handler(request):
        clock.now += 0.15
        return httpx2.Response(405)

    policy = HostPolicy(min_interval=0.0, deadline=0.1, breaker_threshold=1)
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(DeadlineExceededError):
        client.get(URL)
    assert _breaker(client).state == "open"


def test_request_inside_the_deadline_is_unaffected():
    def handler(request):
        return httpx2.Response(200, json=1)

    client, _ = _make(handler, HostPolicy(min_interval=0.0, deadline=30.0))
    assert client.get_json(URL) == 1


def test_probe_that_hits_the_deadline_is_not_a_failure_of_the_host():
    def handler(request):
        if request.url.path == "/trip":
            return httpx2.Response(405)
        clock.now += 5.0
        return httpx2.Response(502)  # slow, and no verdict either

    policy = HostPolicy(
        min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0, deadline=1.0
    )
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(HttpStatusError):
        client.get(f"https://{HOST}/trip")
    clock.now += 31
    breaker = _breaker(client)
    with pytest.raises(DeadlineExceededError):
        client.get(URL)  # the probe was too slow
    assert breaker.state == "half-open"  # not re-opened: slow is not down
    assert breaker.enter()[1] is not None  # and the slot was freed


def test_probe_answered_after_the_deadline_still_gives_its_verdict():
    def handler(request):
        if request.url.path == "/trip":
            return httpx2.Response(405)
        clock.now += 5.0
        return httpx2.Response(200, json=1)

    policy = HostPolicy(
        min_interval=0.0, breaker_threshold=1, breaker_cooldown=30.0, deadline=1.0
    )
    client, clock = _make(handler, policy, attempts=1)
    with pytest.raises(HttpStatusError):
        client.get(f"https://{HOST}/trip")
    clock.now += 31
    with pytest.raises(DeadlineExceededError):
        client.get(URL)  # discarded for the caller...
    assert _breaker(client).state == "closed"  # ...but the host did answer 200


def test_deadline_error_is_exported_like_the_other_errors():
    import quantilica.core as core
    from quantilica.core.exceptions import DeadlineExceededError as original

    assert core.DeadlineExceededError is original
    assert http_mod.DeadlineExceededError is original


def test_maintenance_page_error_still_counts_per_call():
    def handler(request):
        return httpx2.Response(
            200, content=MAINTENANCE, headers={"Content-Type": "text/html"}
        )

    client, _ = _make(
        handler, HostPolicy(min_interval=0.0, breaker_threshold=2), attempts=3
    )
    for _ in range(2):
        with pytest.raises(MaintenancePageError):
            client.get(URL)
    with pytest.raises(CircuitOpenError):
        client.get(URL)


# --- R2: uma chamada lógica de stream/download conta no máximo uma falha ----------


def _always_503():
    n = []

    def handler(request):
        n.append(request.method)
        return httpx2.Response(503)

    return handler, n


_COUNTS_503 = HostPolicy(
    min_interval=0.0, breaker_threshold=3, breaker_statuses=frozenset({503})
)


def test_get_bytes_with_progress_counts_a_single_failure_per_call():
    handler, sent = _always_503()
    client, _ = _make(handler, _COUNTS_503, attempts=5, retry_base_delay=0.0)
    with pytest.raises(RetryError):
        client.get_bytes(URL, progress=lambda done, total: None)
    assert sent == ["GET"] * 5  # every attempt was made
    breaker = _breaker(client)
    assert breaker._failures == 1
    assert breaker.state == "closed"
    for _ in range(2):  # three logical calls do open it
        with pytest.raises((RetryError, CircuitOpenError)):
            client.get_bytes(URL, progress=lambda done, total: None)
    assert breaker.state == "open"


def test_download_with_manifest_counts_a_single_failure_per_call(tmp_path):
    handler, sent = _always_503()
    client, _ = _make(handler, _COUNTS_503, attempts=5, retry_base_delay=0.0)
    with pytest.raises(RetryError):
        client.download_with_manifest(
            URL + ".zip",
            tmp_path / "x.zip",
            source_id="s",
            dataset_id="d",
            producer="p",
        )
    assert sent.count("GET") == 5
    breaker = _breaker(client)
    assert breaker._failures == 1
    assert breaker.state == "closed"


def test_each_stream_call_is_its_own_logical_call():
    handler, _ = _always_503()
    client, _ = _make(handler, _COUNTS_503, attempts=5, retry_base_delay=0.0)
    for _ in range(3):
        with pytest.raises(QuantilicaError):
            with client.stream("GET", URL):
                pass
    assert _breaker(client).state == "open"
