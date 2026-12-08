"""Metadados da origem no sidecar: ida e volta, HTTP e acerto sem download."""

from __future__ import annotations

import datetime as dt
import json
import os
import sys
from pathlib import Path

import httpx2
import pytest

from quantilica.core.http import AsyncHttpClient, HttpClient
from quantilica.core.manifests import (
    DownloadManifest,
    ModifiedSource,
    SourceMetadata,
    enrich_sidecar_source_meta,
    manifest_sidecar_path,
    read_sidecar_source_meta,
    write_manifest_sidecar,
)

URL = "https://example.test/data"
LM_HTTP = "Mon, 01 Jan 2024 00:00:00 GMT"
LM_ISO = "2024-01-01T00:00:00Z"
DATE_HTTP = "Sat, 06 Dec 2026 12:00:00 GMT"
DATE_ISO = "2026-12-06T12:00:00Z"


def _kwargs() -> dict:
    return {"source_id": "src", "dataset_id": "ds", "producer": "test"}


def _handler(
    payload: bytes = b"abc",
    *,
    validators: bool = True,
    extra: dict[str, str] | None = None,
):
    calls: list[str] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request.method)
        headers = {
            "Content-Length": str(len(payload)),
            "Content-Type": "text/csv; charset=utf-8",
            "Date": DATE_HTTP,
        }
        if validators:
            headers["Last-Modified"] = LM_HTTP
            headers["ETag"] = '"v1"'
        headers.update(extra or {})
        if request.method == "HEAD":
            return httpx2.Response(200, headers=headers)
        return httpx2.Response(200, content=payload, headers=headers)

    return handler, calls


def _client(handler) -> HttpClient:
    return HttpClient(attempts=1, transport=httpx2.MockTransport(handler))


def _sidecar(target: Path) -> dict:
    """The sidecar JSON; ``source_meta`` keeps only the fields that are known."""
    data = json.loads(manifest_sidecar_path(target).read_text())
    if isinstance(data.get("source_meta"), dict):
        data["source_meta"] = {
            k: v for k, v in data["source_meta"].items() if v is not None
        }
    return data


def _plain_sidecar(target: Path, payload: bytes = b"abc", **extra) -> None:
    """A sidecar like the ones written before source_meta was recorded."""
    manifest = DownloadManifest.from_file(
        source_id="src", dataset_id="ds", url=URL, file_path=target
    )
    write_manifest_sidecar(target, manifest)
    if extra:
        path = manifest_sidecar_path(target)
        payload_json = json.loads(path.read_text())
        payload_json.update(extra)
        path.write_text(json.dumps(payload_json))


def _fresh_local_file(tmp_path: Path, name: str = "data.bin") -> Path:
    """File whose mtime is the server's Last-Modified (so a HEAD says "fresh")."""
    target = tmp_path / name
    target.write_bytes(b"abc")
    ts = dt.datetime(2024, 1, 1, tzinfo=dt.UTC).timestamp()
    os.utime(target, (ts, ts))
    return target


# --------------------------------------------------------------------------
# SourceMetadata round trip
# --------------------------------------------------------------------------


def test_every_source_metadata_field_survives_write_and_read(tmp_path: Path):
    meta = SourceMetadata(
        etag='"abc"',
        last_modified="2016-04-25T10:00:00Z",
        published_at="2016-04-26",
        expected_cadence="monthly",
        content_type="application/zip",
        content_length=123456,
        requested_url="https://example.test/a",
        server_date="2026-12-06T12:00:00Z",
        modified_source="mdtm",
    )
    manifest = DownloadManifest.from_content(
        source_id="s", dataset_id="d", url="u", content=b"x"
    )
    manifest = DownloadManifest(**{**manifest.__dict__, "source_meta": meta})
    path = manifest.write_json(tmp_path / "m.json")

    first = DownloadManifest.read_json(path)
    assert first.source_meta == meta
    # Rewriting what was read loses nothing.
    again = first.write_json(tmp_path / "again.json")
    assert DownloadManifest.read_json(again).source_meta == meta


def test_old_sidecar_without_new_fields_still_loads(tmp_path: Path):
    path = tmp_path / "old.manifest.json"
    path.write_text(
        json.dumps(
            {
                "source_id": "s",
                "dataset_id": "d",
                "url": "u",
                "fetched_at": "2024-01-01T00:00:00Z",
                "sha256": "0" * 64,
                "size_bytes": 3,
                "source_meta": {"etag": '"x"', "last_modified": LM_HTTP},
            }
        )
    )
    manifest = DownloadManifest.read_json(path)
    meta = manifest.source_meta
    assert meta is not None
    assert meta.etag == '"x"'
    assert meta.last_modified == LM_HTTP  # raw HTTP-date is kept as is
    assert meta.last_modified_at == dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
    assert meta.content_length is None and meta.modified_source is None


def test_source_meta_reader_is_lenient(tmp_path: Path):
    path = tmp_path / "odd.manifest.json"
    path.write_text(
        json.dumps(
            {
                "source_meta": {
                    "etag": 7,
                    "content_length": "not a number",
                    "future_field": True,
                    "modified_source": "novo",
                }
            }
        )
    )
    meta = DownloadManifest.read_json(path).source_meta
    assert meta == SourceMetadata(modified_source="novo")


# --------------------------------------------------------------------------
# enrich_sidecar_source_meta
# --------------------------------------------------------------------------


def test_enrich_fills_only_absent_fields_and_leaves_the_rest(tmp_path: Path):
    target = tmp_path / "f.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target, lineage={"derived_from": ["x"]}, custom="keep")
    path = manifest_sidecar_path(target)
    before = json.loads(path.read_text())
    before["source_meta"] = {"etag": '"old"', "future": 1}
    path.write_text(json.dumps(before))

    changed = enrich_sidecar_source_meta(
        target,
        SourceMetadata(etag='"new"', content_type="text/csv", content_length=3),
    )
    assert changed
    after = _sidecar(target)
    assert after["source_meta"] == {
        "etag": '"old"',  # recorded values are never overwritten
        "future": 1,  # unknown keys survive
        "content_type": "text/csv",
        "content_length": 3,
    }
    for key in before:
        if key != "source_meta":
            assert after[key] == before[key]
    # No temp files left behind by the atomic write.
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "f.bin",
        "f.bin.manifest.json",
    ]


def test_enrich_is_a_noop_when_nothing_is_new(tmp_path: Path):
    target = tmp_path / "f.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    meta = SourceMetadata(content_type="text/csv")
    assert enrich_sidecar_source_meta(target, meta) is True
    stamp = manifest_sidecar_path(target).stat().st_mtime_ns
    assert enrich_sidecar_source_meta(target, meta) is False
    assert manifest_sidecar_path(target).stat().st_mtime_ns == stamp


def test_enrich_without_or_with_corrupt_sidecar_does_nothing(tmp_path: Path):
    target = tmp_path / "f.bin"
    target.write_bytes(b"abc")
    assert enrich_sidecar_source_meta(target, SourceMetadata(etag="x")) is False
    assert not manifest_sidecar_path(target).exists()
    manifest_sidecar_path(target).write_text("not json")
    assert enrich_sidecar_source_meta(target, SourceMetadata(etag="x")) is False
    assert manifest_sidecar_path(target).read_text() == "not json"


def test_modified_source_is_only_filled_with_its_own_date(tmp_path: Path):
    target = tmp_path / "f.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    path = manifest_sidecar_path(target)
    data = json.loads(path.read_text())
    data["source_meta"] = {"last_modified": "2016-04-25T10:00:00Z"}
    path.write_text(json.dumps(data))

    # A different date: the label does not describe the recorded one.
    enrich_sidecar_source_meta(
        target,
        SourceMetadata(last_modified="2020-01-01T00:00:00Z", modified_source="list"),
    )
    assert read_sidecar_source_meta(target).modified_source is None  # type: ignore[union-attr]
    # The same instant (in another notation): the label is filled.
    enrich_sidecar_source_meta(
        target,
        SourceMetadata(
            last_modified="2016-04-25T10:00:00+00:00", modified_source="mdtm"
        ),
    )
    assert read_sidecar_source_meta(target).modified_source == "mdtm"  # type: ignore[union-attr]


def _sidecar_with_meta(target: Path, meta: dict) -> None:
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    path = manifest_sidecar_path(target)
    data = json.loads(path.read_text())
    data["source_meta"] = meta
    path.write_text(json.dumps(data))


@pytest.mark.parametrize("label", ["header", "mdtm", "list", "api"])
def test_coleta_yields_to_the_label_of_a_date_filled_now(tmp_path: Path, label: str):
    target = tmp_path / "f.bin"
    _sidecar_with_meta(target, {"modified_source": "coleta", "etag": '"e"'})

    changed = enrich_sidecar_source_meta(
        target,
        SourceMetadata(last_modified="2020-01-01T00:00:00Z", modified_source=label),
    )

    assert changed is True
    meta = read_sidecar_source_meta(target)
    assert meta is not None
    assert meta.last_modified == "2020-01-01T00:00:00Z"
    assert meta.modified_source == label
    assert meta.etag == '"e"'


def test_coleta_without_a_date_arriving_stays_coleta(tmp_path: Path):
    target = tmp_path / "f.bin"
    _sidecar_with_meta(target, {"modified_source": "coleta"})

    # A label alone (no date) must not replace "coleta"...
    assert (
        enrich_sidecar_source_meta(target, SourceMetadata(modified_source="header"))
        is False
    )
    # ... nor does an incoming "coleta" with an incoming date.
    assert (
        enrich_sidecar_source_meta(
            target,
            SourceMetadata(
                last_modified="2020-01-01T00:00:00Z", modified_source="coleta"
            ),
        )
        is True
    )
    meta = read_sidecar_source_meta(target)
    assert meta is not None
    assert meta.modified_source == "coleta"


def test_coleta_next_to_a_recorded_date_is_left_alone(tmp_path: Path):
    target = tmp_path / "f.bin"
    _sidecar_with_meta(
        target,
        {"last_modified": "2016-04-25T10:00:00Z", "modified_source": "coleta"},
    )

    # The date was already there before this call: only a fill-in relabels.
    enrich_sidecar_source_meta(
        target,
        SourceMetadata(last_modified="2020-01-01T00:00:00Z", modified_source="header"),
    )
    meta = read_sidecar_source_meta(target)
    assert meta is not None
    assert meta.last_modified == "2016-04-25T10:00:00Z"
    assert meta.modified_source == "coleta"


# --------------------------------------------------------------------------
# HTTP: what a download records
# --------------------------------------------------------------------------


def test_download_records_server_metadata(tmp_path: Path):
    handler, _ = _handler()
    target = tmp_path / "data.bin"
    _client(handler).download_with_manifest(URL, target, **_kwargs())

    meta = _sidecar(target)["source_meta"]
    assert meta == {
        "etag": '"v1"',
        "last_modified": LM_ISO,
        "content_type": "text/csv; charset=utf-8",
        "content_length": 3,
        "requested_url": URL,
        "server_date": DATE_ISO,
        "modified_source": "header",
    }


def test_download_keeps_requested_and_final_url_apart(tmp_path: Path):
    def handler(request: httpx2.Request) -> httpx2.Response:
        if request.url.path == "/old":
            return httpx2.Response(302, headers={"Location": "https://cdn.test/new"})
        return httpx2.Response(200, content=b"abc")

    target = tmp_path / "r.bin"
    _client(handler).download_with_manifest(
        "https://example.test/old", target, params={"a": "1"}, **_kwargs()
    )
    data = _sidecar(target)
    assert data["url"] == "https://cdn.test/new"
    assert data["source_meta"]["requested_url"] == "https://example.test/old?a=1"


def test_source_meta_is_written_even_without_validators(tmp_path: Path):
    handler, _ = _handler(validators=False)
    target = tmp_path / "data.bin"
    _client(handler).download_with_manifest(URL, target, **_kwargs())
    meta = _sidecar(target)["source_meta"]
    assert meta["content_type"] == "text/csv; charset=utf-8"
    assert meta["server_date"] == DATE_ISO
    assert "last_modified" not in meta and "etag" not in meta


def test_caller_date_is_used_when_the_server_has_no_validator(tmp_path: Path):
    handler, _ = _handler(validators=False)
    target = tmp_path / "data.bin"
    _client(handler).download_with_manifest(
        URL,
        target,
        source_modified=dt.datetime(2026, 11, 30, 8, 0, tzinfo=dt.UTC),
        modified_source="catalogo",
        **_kwargs(),
    )
    meta = _sidecar(target)["source_meta"]
    assert meta["last_modified"] == "2026-11-30T08:00:00Z"
    assert meta["modified_source"] == "catalogo"


def test_server_header_wins_over_the_callers_date(tmp_path: Path):
    handler, _ = _handler()
    target = tmp_path / "data.bin"
    _client(handler).download_with_manifest(
        URL,
        target,
        source_modified=dt.datetime(2026, 11, 30, tzinfo=dt.UTC),
        modified_source="catalogo",
        **_kwargs(),
    )
    meta = _sidecar(target)["source_meta"]
    assert meta["last_modified"] == LM_ISO
    assert meta["modified_source"] == ModifiedSource.HEADER


def test_modified_source_alone_states_why_there_is_no_date(tmp_path: Path):
    handler, _ = _handler(validators=False)
    target = tmp_path / "data.bin"
    _client(handler).download_with_manifest(
        URL, target, modified_source="coleta", **_kwargs()
    )
    meta = _sidecar(target)["source_meta"]
    assert meta["modified_source"] == "coleta"
    assert "last_modified" not in meta


def test_naive_caller_date_is_taken_as_utc(tmp_path: Path):
    handler, _ = _handler(validators=False)
    target = tmp_path / "data.bin"
    _client(handler).download_with_manifest(
        URL, target, source_modified=dt.datetime(2026, 1, 2, 3, 4, 5), **_kwargs()
    )
    assert _sidecar(target)["source_meta"]["last_modified"] == "2026-01-02T03:04:05Z"


def test_content_length_of_a_resumed_download_is_the_full_size(tmp_path: Path):
    payload = b"x" * 100
    attempts = {"n": 0}

    def handler(request: httpx2.Request) -> httpx2.Response:
        if request.method == "HEAD":
            return httpx2.Response(200, headers={"Content-Length": "100"})
        attempts["n"] += 1
        rng = request.headers.get("Range")
        if rng:
            start = int(rng.split("=")[1].rstrip("-"))
            return httpx2.Response(
                206,
                content=payload[start:],
                headers={"Content-Range": f"bytes {start}-99/100"},
            )
        return httpx2.Response(200, content=payload, headers={"Content-Length": "100"})

    target = tmp_path / "data.bin"
    _client(handler).download_with_manifest(URL, target, **_kwargs())
    assert _sidecar(target)["source_meta"]["content_length"] == 100


# --------------------------------------------------------------------------
# HTTP: hits that return without downloading enrich the sidecar
# --------------------------------------------------------------------------


def test_freshness_hit_enriches_the_existing_sidecar(tmp_path: Path):
    target = _fresh_local_file(tmp_path)
    _plain_sidecar(target, producer_note="keep")
    before = _sidecar(target)
    handler, calls = _handler()

    out = _client(handler).download_with_manifest(URL, target, **_kwargs())

    assert out == target
    assert "GET" not in calls
    after = _sidecar(target)
    for key in ("sha256", "size_bytes", "fetched_at", "url", "producer_note"):
        assert after[key] == before[key]
    assert after["source_meta"] == {
        "etag": '"v1"',
        "last_modified": LM_ISO,
        "content_type": "text/csv; charset=utf-8",
        "content_length": 3,
        "requested_url": URL,
        "server_date": DATE_ISO,
        "modified_source": "header",
    }
    assert target.read_bytes() == b"abc"


def test_freshness_hit_does_not_overwrite_or_rewrite(tmp_path: Path):
    target = _fresh_local_file(tmp_path)
    _plain_sidecar(target)
    path = manifest_sidecar_path(target)
    data = json.loads(path.read_text())
    data["source_meta"] = {
        "etag": '"recorded"',
        "last_modified": "2023-05-05T00:00:00Z",
    }
    path.write_text(json.dumps(data))

    handler, _ = _handler()
    client = _client(handler)
    client.download_with_manifest(URL, target, **_kwargs())
    meta = _sidecar(target)["source_meta"]
    assert meta["etag"] == '"recorded"'
    assert meta["last_modified"] == "2023-05-05T00:00:00Z"
    assert meta["content_type"] == "text/csv; charset=utf-8"

    stamp = path.stat().st_mtime_ns
    client.download_with_manifest(URL, target, **_kwargs())  # nothing new
    assert path.stat().st_mtime_ns == stamp


def test_freshness_hit_without_sidecar_creates_none(tmp_path: Path):
    target = _fresh_local_file(tmp_path)
    handler, calls = _handler()
    _client(handler).download_with_manifest(URL, target, **_kwargs())
    assert not manifest_sidecar_path(target).exists()
    assert "GET" not in calls


def test_weak_freshness_hit_leaves_the_callers_date_out(tmp_path: Path):
    target = _fresh_local_file(tmp_path)
    _plain_sidecar(target)
    handler, _ = _handler(validators=False)
    _client(handler).download_with_manifest(
        URL,
        target,
        source_modified=dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
        modified_source="api",
        **_kwargs(),
    )
    meta = _sidecar(target)["source_meta"]
    # Raw file present and no Last-Modified: a weak verdict, so no validators.
    assert "last_modified" not in meta and "modified_source" not in meta


def test_sidecar_only_hit_enriches_the_sidecar(tmp_path: Path):
    handler, calls = _handler()
    client = _client(handler)
    target = tmp_path / "eph.bin"
    client.download_with_manifest(URL, target, **_kwargs())
    path = manifest_sidecar_path(target)
    data = json.loads(path.read_text())
    data["source_meta"] = {"etag": '"v1"', "last_modified": LM_HTTP}  # old format
    path.write_text(json.dumps(data))
    target.unlink()

    client.download_with_manifest(URL, target, **_kwargs())

    assert calls.count("GET") == 1 and not target.exists()
    meta = _sidecar(target)["source_meta"]
    assert meta["last_modified"] == LM_HTTP  # recorded value untouched
    assert meta["modified_source"] == "header"  # same instant: label filled
    assert meta["content_type"] == "text/csv; charset=utf-8"
    assert meta["content_length"] == 3


def test_cas_hit_enriches_the_kept_versions_sidecar(tmp_path: Path):
    content = b"same content"
    existing = tmp_path / "ds" / "data@20261102.csv"
    existing.parent.mkdir()
    existing.write_bytes(content)
    _plain_sidecar(existing)
    before = _sidecar(existing)
    handler, calls = _handler(content, validators=False)

    out = _client(handler).download_with_manifest(
        URL,
        existing.with_name("data@20261103.csv"),
        deduplicate_by_sha256=True,
        source_modified=dt.datetime(2026, 11, 3, tzinfo=dt.UTC),
        modified_source="catalogo",
        **_kwargs(),
    )

    assert out == existing
    assert not existing.with_name("data@20261103.csv").exists()
    after = _sidecar(existing)
    for key in ("sha256", "size_bytes", "fetched_at", "url"):
        assert after[key] == before[key]
    assert after["source_meta"] == {
        "content_type": "text/csv; charset=utf-8",
        "content_length": len(content),
        "requested_url": URL,
        "server_date": DATE_ISO,
        "last_modified": "2026-11-03T00:00:00Z",
        "modified_source": "catalogo",
    }


# --------------------------------------------------------------------------
# HTTP async twin
# --------------------------------------------------------------------------


@pytest.mark.anyio
async def test_async_download_records_server_metadata(tmp_path: Path):
    handler, _ = _handler()
    client = AsyncHttpClient(attempts=1, transport=httpx2.MockTransport(handler))
    target = tmp_path / "data.bin"
    await client.download_with_manifest(URL, target, **_kwargs())
    meta = _sidecar(target)["source_meta"]
    assert meta["last_modified"] == LM_ISO
    assert meta["modified_source"] == "header"
    assert meta["content_length"] == 3
    assert meta["requested_url"] == URL
    assert meta["server_date"] == DATE_ISO


@pytest.mark.anyio
async def test_async_caller_date_and_freshness_hit_enrichment(tmp_path: Path):
    target = _fresh_local_file(tmp_path)
    _plain_sidecar(target)
    handler, calls = _handler(validators=False)
    client = AsyncHttpClient(attempts=1, transport=httpx2.MockTransport(handler))
    await client.download_with_manifest(
        URL,
        target,
        source_modified=dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
        modified_source="api",
        **_kwargs(),
    )
    assert "GET" not in calls
    meta = _sidecar(target)["source_meta"]
    # Raw file present and no Last-Modified: a weak verdict, so no validators.
    assert "last_modified" not in meta and "modified_source" not in meta
    assert meta["content_type"] == "text/csv; charset=utf-8"


# --------------------------------------------------------------------------
# Review fixes: weak verdicts, failing writes, label rules, sidecar mtime
# --------------------------------------------------------------------------


def _weak_head_handler(etag: str = '"v2"', length: int = 3):
    """Server without Last-Modified: the freshness verdict is weak."""
    calls: list[str] = []

    def handler(request: httpx2.Request) -> httpx2.Response:
        calls.append(request.method)
        headers = {
            "Content-Length": str(length),
            "ETag": etag,
            "Content-Type": "text/csv",
        }
        if request.method == "HEAD":
            return httpx2.Response(200, headers=headers)
        return httpx2.Response(200, content=b"x" * length, headers=headers)

    return handler, calls


def test_weak_freshness_hit_does_not_record_validators(tmp_path: Path):
    """No Last-Modified, same size: the disk may hold an older version, so the
    server's current ETag must not be attached to it."""
    target = tmp_path / "data.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    handler, calls = _weak_head_handler(etag='"v2"')
    client = _client(handler)

    client.download_with_manifest(URL, target, **_kwargs())  # weak hit

    assert "GET" not in calls
    meta = _sidecar(target)["source_meta"]
    assert "etag" not in meta and "last_modified" not in meta
    assert meta["content_type"] == "text/csv"  # descriptive fields are still filled
    assert meta["content_length"] == 3  # equals size_bytes
    # Later the raw file goes away: the sidecar must not vouch for v2 by ETag.
    target.unlink()
    client.download_with_manifest(URL, target, **_kwargs())
    assert calls.count("GET") == 1


def test_weak_hit_skips_content_length_that_differs_from_size_bytes(tmp_path: Path):
    target = tmp_path / "data.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    handler, _ = _weak_head_handler(length=10)
    _client(handler).download_with_manifest(URL, target, check_size=False, **_kwargs())
    meta = _sidecar(target)["source_meta"]
    assert "content_length" not in meta and "etag" not in meta
    assert meta["content_type"] == "text/csv"


def test_weak_hit_ignores_callers_date_too(tmp_path: Path):
    target = tmp_path / "data.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    handler, _ = _weak_head_handler()
    _client(handler).download_with_manifest(
        URL,
        target,
        source_modified=dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
        modified_source="api",
        **_kwargs(),
    )
    meta = _sidecar(target)["source_meta"]
    assert "last_modified" not in meta and "modified_source" not in meta


@pytest.mark.anyio
async def test_async_weak_hit_does_not_record_validators(tmp_path: Path):
    target = tmp_path / "data.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    handler, _ = _weak_head_handler()
    client = AsyncHttpClient(attempts=1, transport=httpx2.MockTransport(handler))
    await client.download_with_manifest(URL, target, **_kwargs())
    assert "etag" not in _sidecar(target)["source_meta"]


@pytest.mark.skipif(
    sys.platform == "win32" or getattr(os, "geteuid", lambda: -1)() == 0,
    reason="permissões de diretório POSIX (root e Windows não respeitam)",
)
def test_hit_survives_a_sidecar_that_cannot_be_written(tmp_path: Path):
    target = _fresh_local_file(tmp_path)
    _plain_sidecar(target)
    handler, calls = _handler()
    tmp_path.chmod(0o555)
    try:
        out = _client(handler).download_with_manifest(URL, target, **_kwargs())
    finally:
        tmp_path.chmod(0o755)
    assert out == target and "GET" not in calls


def test_mdtm_derived_date_is_not_relabelled_as_list(tmp_path: Path):
    target = tmp_path / "f.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    path = manifest_sidecar_path(target)
    data = json.loads(path.read_text())
    data["source_meta"] = {"last_modified": "2016-04-25T10:00:00+00:00"}
    path.write_text(json.dumps(data))
    enrich_sidecar_source_meta(
        target,
        SourceMetadata(last_modified="2016-04-25T10:00:00Z", modified_source="list"),
    )
    assert read_sidecar_source_meta(target).modified_source is None  # type: ignore[union-attr]


def test_enrich_keeps_the_sidecars_mtime(tmp_path: Path):
    """The sidecar's mtime stays: "file newer than sidecar" checks still work."""
    target = tmp_path / "f.bin"
    target.write_bytes(b"abc")
    _plain_sidecar(target)
    path = manifest_sidecar_path(target)
    old = 1_700_000_000
    os.utime(path, (old, old))
    path.chmod(0o644)
    assert enrich_sidecar_source_meta(target, SourceMetadata(content_type="x/y"))
    assert path.stat().st_mtime_ns == old * 1_000_000_000
    if sys.platform != "win32":  # o Windows só guarda o bit de somente leitura
        assert path.stat().st_mode & 0o777 == 0o644
    assert read_sidecar_source_meta(target).content_type == "x/y"  # type: ignore[union-attr]
