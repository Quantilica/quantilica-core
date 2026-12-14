"""``HostPolicy.max_redirects`` limits the redirects of a request to that host."""

import httpx2
import pytest

from quantilica.core.exceptions import TooManyRedirects
from quantilica.core.http import HostPolicy, HttpClient

HOST = "dados.example.com"


class Chain:
    """``/r<n>`` redirects to ``/r<n-1>``; ``/r0`` answers 200."""

    def __init__(self) -> None:
        self.hits = 0

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        self.hits += 1
        hops = int(request.url.path.removeprefix("/r"))
        if hops == 0:
            return httpx2.Response(200, text="ok")
        return httpx2.Response(302, headers={"Location": f"/r{hops - 1}"})


def _client(chain: Chain, *, policy: HostPolicy | None = None) -> HttpClient:
    policies = {HOST: policy} if policy is not None else {}
    return HttpClient(
        transport=httpx2.MockTransport(chain),
        host_policies=policies,
        attempts=1,
    )


def _url(hops: int, host: str = HOST) -> str:
    return f"https://{host}/r{hops}"


def _policy(limit: int) -> HostPolicy:
    return HostPolicy(min_interval=0.0, max_redirects=limit)


def test_policy_limit_is_the_number_of_redirects_followed():
    chain = Chain()
    client = _client(chain, policy=_policy(3))
    assert client.get_text(_url(3)) == "ok"
    assert chain.hits == 4  # 3 redirects followed + the final answer


def test_one_redirect_more_than_the_policy_raises_with_the_policy_limit():
    chain = Chain()
    client = _client(chain, policy=_policy(3))
    with pytest.raises(TooManyRedirects, match=r"limit: 3\)"):
        client.get_text(_url(4))
    assert chain.hits == 4  # the 4th redirect is not followed


def test_policy_limit_above_the_httpx_default_is_honored():
    chain = Chain()
    client = _client(chain, policy=_policy(25))
    assert client.get_text(_url(22)) == "ok"
    assert chain.hits == 23


def test_policy_limit_zero_follows_nothing():
    chain = Chain()
    client = _client(chain, policy=_policy(0))
    with pytest.raises(TooManyRedirects, match=r"limit: 0\)"):
        client.get_text(_url(1))
    assert chain.hits == 1


def test_host_without_policy_keeps_the_httpx_default_of_20():
    chain = Chain()
    client = _client(chain, policy=_policy(3))
    assert client.get_text(_url(20, host="outro.example.com")) == "ok"
    with pytest.raises(TooManyRedirects, match=r"limit: 20\)"):
        client.get_text(_url(21, host="outro.example.com"))


def test_the_limit_is_per_host_in_the_same_client():
    chain = Chain()
    client = _client(chain, policy=_policy(2))
    with pytest.raises(TooManyRedirects):
        client.get_text(_url(3))
    assert client.get_text(_url(15, host="outro.example.com")) == "ok"


def test_persistent_client_applies_the_limit_of_each_host():
    chain = Chain()
    with _client(chain, policy=_policy(2)) as client:
        assert client.get_text(_url(2)) == "ok"
        with pytest.raises(TooManyRedirects, match=r"limit: 2\)"):
            client.get_text(_url(3))
        # a host without policy goes through the persistent client itself
        assert client.get_text(_url(20, host="outro.example.com")) == "ok"
        with pytest.raises(TooManyRedirects, match=r"limit: 20\)"):
            client.get_text(_url(21, host="outro.example.com"))
        assert client._client is not None
        assert client._client.max_redirects == 20
        sibling = next(iter(client._limit_clients.values()))
    assert client._limit_clients == {}
    assert client._client is None
    assert sibling.is_closed


def test_persistent_client_reuses_the_sibling_for_the_same_limit():
    chain = Chain()
    other = "terceiro.example.com"
    client = HttpClient(
        transport=httpx2.MockTransport(chain),
        host_policies={HOST: _policy(2), other: _policy(2)},
        attempts=1,
    )
    with client:
        client.get_text(_url(1))
        client.get_text(_url(1, host=other))
        assert list(client._limit_clients) == [2]


def test_stream_stops_at_the_policy_limit():
    chain = Chain()
    client = _client(chain, policy=_policy(2))
    with client.stream("GET", _url(2)) as response:
        assert response.status_code == 200
    with pytest.raises(httpx2.TooManyRedirects):
        with client.stream("GET", _url(3)):
            pass


def test_persistent_stream_stops_at_the_policy_limit():
    chain = Chain()
    with _client(chain, policy=_policy(2)) as client:
        with client.stream("GET", _url(2)) as response:
            assert response.status_code == 200
        with pytest.raises(httpx2.TooManyRedirects):
            with client.stream("GET", _url(3)):
                pass


def test_head_or_get_fallback_stops_at_the_policy_limit():
    def refuses_head(request: httpx2.Request) -> httpx2.Response:
        if request.method == "HEAD":
            return httpx2.Response(405)
        return Chain()(request)

    client = HttpClient(
        transport=httpx2.MockTransport(refuses_head),
        host_policies={HOST: _policy(2)},
        attempts=1,
    )
    with pytest.raises(httpx2.TooManyRedirects):
        client.head_or_get(_url(3))


def test_host_policy_default_is_the_httpx_default_of_20():
    assert HostPolicy().max_redirects == 20
    chain = Chain()
    client = _client(chain, policy=HostPolicy(min_interval=0.0))
    assert client.get_text(_url(20)) == "ok"
    with pytest.raises(TooManyRedirects, match=r"limit: 20\)"):
        client.get_text(_url(21))


# --- cookies: the sibling clients share the jar of the persistent one ---------


API = "api.example.com"
WWW = "www.example.com"


def _cookie_server(seen: dict[str, str | None]):
    """``/login`` sets a cookie for the whole domain and redirects to ``/home``."""

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen[f"{request.url.host}{request.url.path}"] = request.headers.get("cookie")
        if request.url.path == "/login":
            return httpx2.Response(
                302,
                headers={
                    "Location": "/home",
                    "Set-Cookie": "SID=abc; Domain=example.com; Path=/",
                },
            )
        return httpx2.Response(200, text="ok")

    return handler


def _cookie_client(seen: dict[str, str | None]) -> HttpClient:
    # Only API has a policy with another limit, so it gets a sibling client.
    return HttpClient(
        transport=httpx2.MockTransport(_cookie_server(seen)),
        host_policies={API: _policy(5)},
        attempts=1,
    )


def test_persistent_cookie_from_a_host_without_policy_reaches_the_host_with_one():
    seen: dict[str, str | None] = {}
    with _cookie_client(seen) as client:
        client.get_text(f"https://{WWW}/login")
        assert client._limit_clients == {}
        client.get_text(f"https://{API}/data")
        assert client._limit_clients  # the policy host did use a sibling
    assert seen[f"{API}/data"] == "SID=abc"


def test_persistent_cookie_from_a_host_with_policy_reaches_the_host_without_one():
    seen: dict[str, str | None] = {}
    with _cookie_client(seen) as client:
        # the cookie is set at a hop in the middle of the redirect (/login -> /home)
        client.get_text(f"https://{API}/login")
        assert client._limit_clients
        client.get_text(f"https://{WWW}/data")
    assert seen[f"{API}/home"] == "SID=abc"
    assert seen[f"{WWW}/data"] == "SID=abc"


def test_sibling_client_adopts_the_jar_of_the_persistent_client():
    with _cookie_client({}) as client:
        client.get_text(f"https://{API}/home")
        (sibling,) = client._limit_clients.values()
        assert client._client is not None
        assert sibling.cookies.jar is client._client.cookies.jar
