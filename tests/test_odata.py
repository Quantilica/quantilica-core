"""OData pagination by key range, against a fake server (no network)."""

import datetime as dt
import json
import re
from decimal import Decimal

import httpx2
import pytest

from quantilica.core.http import HttpClient
from quantilica.core.odata import (
    ODataPaginationError,
    http_odata_fetcher,
    iter_odata_key_pages,
    iter_odata_rows,
    odata_literal,
)

_CMP = re.compile(r"(\w+) (gt|ge|le) ('(?:[^']|'')*'|[-\w.:]+)")


def _value(literal: str):
    if literal.startswith("'"):
        return literal[1:-1].replace("''", "'")
    try:
        return int(literal)
    except ValueError:
        return literal


class FakeOData:
    """Honors ``$filter`` (gt/ge/le on one column), ``$orderby`` and ``$top``."""

    def __init__(self, rows, *, cap: int | None = None) -> None:
        self.rows = rows
        self.cap = cap
        self.calls: list[dict[str, str]] = []

    def __call__(self, params):
        self.calls.append(dict(params))
        rows = list(self.rows)
        for col, op, lit in _CMP.findall(params.get("$filter", "")):
            ref = _value(lit)
            rows = [
                r
                for r in rows
                if {"gt": r[col] > ref, "ge": r[col] >= ref, "le": r[col] <= ref}[op]
            ]
        order = [c.strip() for c in params["$orderby"].split(",")]
        rows.sort(key=lambda r: tuple(r[c] for c in order))
        top = int(params["$top"])
        if self.cap:
            top = min(top, self.cap)
        return rows[:top]


def test_literals():
    assert odata_literal(5) == "5"
    assert odata_literal(1.5) == "1.5"
    assert odata_literal(Decimal("2.50")) == "2.50"
    assert odata_literal(True) == "true"
    assert odata_literal("O'Neil") == "'O''Neil'"
    assert odata_literal(dt.date(2026, 11, 15)) == "'2026-11-15'"
    assert odata_literal(dt.datetime(2026, 11, 15, 3, 0)) == "'2026-11-15T03:00:00'"


def test_unique_key_pages_cover_everything_once():
    fake = FakeOData([{"id": i, "v": i * 2} for i in range(1, 11)])
    pages = list(iter_odata_key_pages(fake, key="id", page_size=4))
    assert [[r["id"] for r in p] for p in pages] == [
        [1, 2, 3, 4],
        [5, 6, 7, 8],
        [9, 10],
    ]
    # 3 data pages + the confirming empty request; never $skip.
    assert len(fake.calls) == 4
    assert all("$skip" not in c for c in fake.calls)
    assert "$filter" not in fake.calls[0]
    assert fake.calls[1]["$filter"] == "id gt 4"
    assert fake.calls[0]["$orderby"] == "id"
    assert fake.calls[0]["$top"] == "4"


def test_start_stop_and_base_filter_and_select():
    fake = FakeOData([{"id": i} for i in range(1, 21)])
    rows = list(
        iter_odata_rows(
            fake,
            key="id",
            page_size=5,
            start=6,
            stop=12,
            base_filter="Indicador eq 'IPCA'",
            select=["valor"],
        )
    )
    assert [r["id"] for r in rows] == [6, 7, 8, 9, 10, 11, 12]
    assert fake.calls[0]["$filter"] == "(Indicador eq 'IPCA') and id ge 6 and id le 12"
    assert fake.calls[0]["$select"] == "id,valor"
    assert fake.calls[1]["$filter"].startswith("(Indicador eq 'IPCA') and id gt 10")


def test_string_date_keys_olinda_style():
    rows = [{"Data": f"2026-01-{d:02d}"} for d in range(1, 8)]
    fake = FakeOData(rows)
    out = list(iter_odata_rows(fake, key="Data", page_size=3, start="2026-01-02"))
    assert [r["Data"] for r in out][:2] == ["2026-01-02", "2026-01-03"]
    assert len(out) == 6
    assert fake.calls[1]["$filter"] == "Data gt '2026-01-04'"


def test_repeated_keys_do_not_lose_or_duplicate_rows_at_page_boundary():
    # Focus-like: many rows per date; the page boundary falls inside a date.
    rows = [{"Data": d, "n": n} for d in (1, 2, 3) for n in range(3)]
    fake = FakeOData(rows)
    out = list(
        iter_odata_rows(fake, key="Data", page_size=4, unique_key=False, tiebreak=["n"])
    )
    assert [(r["Data"], r["n"]) for r in out] == [(r["Data"], r["n"]) for r in rows]
    assert fake.calls[1]["$filter"] == "Data ge 2"
    assert fake.calls[0]["$orderby"] == "Data,n"


def test_orderby_and_select_have_no_space_after_the_comma():
    # Olinda answers 400 ("The URI is malformed") to ``$orderby=a, b``: the OData
    # ABNF puts nothing between the comma and the next item.
    rows = [{"Data": 1, "n": n, "x": n, "y": n} for n in range(3)]
    fake = FakeOData(rows)
    list(
        iter_odata_rows(
            fake,
            key="Data",
            page_size=10,
            unique_key=False,
            tiebreak=["n", "x"],
            select=["x", "y", "Data"],
        )
    )
    for call in fake.calls:
        assert call["$orderby"] == "Data,n,x"
        assert call["$select"] == "Data,x,y"
        assert not any(", " in value for value in call.values())


def test_repeated_keys_bigger_than_a_page_is_an_error():
    rows = [{"Data": 1, "n": n} for n in range(6)]
    fake = FakeOData(rows)
    with pytest.raises(ODataPaginationError, match="share Data=1"):
        list(
            iter_odata_rows(
                fake, key="Data", page_size=3, unique_key=False, tiebreak=["n"]
            )
        )


def test_unique_key_that_repeats_is_reported():
    fake = FakeOData([{"id": 1}, {"id": 1}, {"id": 2}])
    with pytest.raises(ODataPaginationError, match="repeats"):
        list(iter_odata_key_pages(fake, key="id", page_size=5))


def test_server_that_ignores_filter_does_not_loop_forever():
    # Ipeadata-like: always the whole series, whatever $filter/$top say.
    series = [{"id": i} for i in range(1, 6)]
    calls = []

    def ignoring(params):
        calls.append(params)
        return list(series)

    with pytest.raises(ODataPaginationError, match="ignored"):
        list(iter_odata_key_pages(ignoring, key="id", page_size=3))
    assert len(calls) == 2


def test_server_cap_below_page_size_is_not_mistaken_for_the_end():
    fake = FakeOData([{"id": i} for i in range(1, 8)], cap=2)
    out = list(iter_odata_rows(fake, key="id", page_size=100))
    assert [r["id"] for r in out] == list(range(1, 8))


def test_trust_short_page_saves_the_confirming_request():
    fake = FakeOData([{"id": i} for i in range(1, 6)])
    list(iter_odata_rows(fake, key="id", page_size=4, trust_short_page=True))
    assert len(fake.calls) == 2


def test_max_pages_and_validation():
    fake = FakeOData([{"id": i} for i in range(1, 100)])
    pages = list(iter_odata_key_pages(fake, key="id", page_size=10, max_pages=2))
    assert len(pages) == 2
    with pytest.raises(ValueError):
        list(iter_odata_key_pages(fake, key="id", page_size=0))


def test_empty_source_yields_nothing():
    assert list(iter_odata_key_pages(FakeOData([]), key="id")) == []


def test_http_fetcher_with_fake_transport():
    data = [{"id": i} for i in range(1, 8)]
    seen = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        seen.append(dict(request.url.params))
        fake = FakeOData(data)
        return httpx2.Response(200, json={"value": fake(dict(request.url.params))})

    client = HttpClient(transport=httpx2.MockTransport(handler))
    fetch = http_odata_fetcher(client, "https://olinda.example/odata/Entidade")
    out = list(iter_odata_rows(fetch, key="id", page_size=3))
    assert [r["id"] for r in out] == list(range(1, 8))
    assert seen[1]["$filter"] == "id gt 3"


# --- review fixes -------------------------------------------------------------


def test_null_key_from_the_server_raises_instead_of_looping():
    # Without a dedicated "unset" marker a null key looked like "no last key":
    # the first page was requested again, forever.
    calls = []

    def fetch(params):
        calls.append(dict(params))
        if len(calls) > 5:
            raise AssertionError("looped")
        return [{"id": 1}, {"id": None}]

    with pytest.raises(ODataPaginationError, match="null key"):
        list(iter_odata_key_pages(fetch, key="id", page_size=2))


def test_null_key_alone_on_the_first_page_raises():
    with pytest.raises(ODataPaginationError, match="null key"):
        list(iter_odata_key_pages(lambda p: [{"id": None}], key="id"))


def test_null_key_with_non_unique_key_raises():
    def fetch(params):
        return [{"id": 1}, {"id": 1}, {"id": None}]

    with pytest.raises(ODataPaginationError, match="null key"):
        list(iter_odata_key_pages(fetch, key="id", unique_key=False, page_size=3))


def test_http_fetcher_without_value_key_raises_instead_of_truncating():
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"error": "throttled", "retry": 5})

    client = HttpClient(transport=httpx2.MockTransport(handler))
    fetch = http_odata_fetcher(client, "https://olinda.example/odata/Entidade")
    with pytest.raises(ODataPaginationError, match="value"):
        list(iter_odata_rows(fetch, key="id"))


@pytest.mark.parametrize("payload", [{"value": None}, {"value": "x"}, None, 3])
def test_http_fetcher_rejects_non_list_payloads(payload):
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, content=json.dumps(payload).encode())

    client = HttpClient(transport=httpx2.MockTransport(handler))
    fetch = http_odata_fetcher(client, "https://olinda.example/odata/Entidade")
    with pytest.raises(ODataPaginationError):
        fetch({})


def test_http_fetcher_empty_list_is_a_valid_empty_page():
    def handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"value": []})

    client = HttpClient(transport=httpx2.MockTransport(handler))
    fetch = http_odata_fetcher(client, "https://olinda.example/odata/Entidade")
    assert list(iter_odata_rows(fetch, key="id")) == []


def test_base_filter_is_always_parenthesized():
    fake = FakeOData([{"id": i, "ano": 2026} for i in range(1, 4)])
    list(iter_odata_key_pages(fake, key="id", base_filter="ano eq 2026"))
    assert fake.calls[0]["$filter"] == "(ano eq 2026)"  # even alone, no "or"
    assert fake.calls[1]["$filter"] == "(ano eq 2026) and id gt 3"
    tricky = FakeOData([{"id": 1}])
    list(iter_odata_key_pages(tricky, key="id", base_filter="a eq 1 OR b eq 2"))
    assert tricky.calls[0]["$filter"] == "(a eq 1 OR b eq 2)"
