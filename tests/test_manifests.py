import datetime as dt
import json
import os
from dataclasses import replace

import pytest

from quantilica.core.files import sha256_bytes
from quantilica.core.manifests import (
    MANIFEST_VERSION,
    MAX_CONFIRMED_URLS,
    ContentFingerprint,
    DatasetManifest,
    DownloadManifest,
    ExecutionInfo,
    Lineage,
    QualitySignals,
    RunManifest,
    SourceMetadata,
    mark_sidecar_url_confirmed,
    mark_sidecar_verified,
    read_manifest_sidecar,
    read_sidecar_confirmed_urls,
    read_sidecar_verified_at,
    trusted_sha256,
    write_manifest_sidecar,
)


def test_download_manifest_from_content():
    manifest = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        resource_id="7060",
        url="https://example.test/data.json",
        content=b"abc",
        producer="ibge-sidra-fetcher",
        producer_version="0.1.0",
        metadata={"format": "json"},
    )

    assert manifest.source_id == "ibge"
    assert manifest.dataset_id == "sidra-ipca"
    assert manifest.sha256 == sha256_bytes(b"abc")
    assert manifest.size_bytes == 3
    assert manifest.fetched_at.endswith("Z")
    assert manifest.metadata["format"] == "json"


def test_download_manifest_from_digest():
    manifest = DownloadManifest.from_digest(
        source_id="tesouro-direto",
        dataset_id="vendas",
        url="https://example.test/data.csv",
        sha256="deadbeef",
        size_bytes=1024,
        producer="tesouro-direto-fetcher",
        path="/tmp/x.csv",
        metadata={"chunked": True},
    )

    assert manifest.sha256 == "deadbeef"
    assert manifest.size_bytes == 1024
    assert manifest.path == "/tmp/x.csv"
    assert manifest.fetched_at.endswith("Z")
    assert manifest.metadata == {"chunked": True}


def test_download_manifest_from_file(tmp_path):
    file_path = tmp_path / "data.bin"
    file_path.write_bytes(b"abc")

    manifest = DownloadManifest.from_file(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data.bin",
        file_path=file_path,
    )

    assert manifest.path == str(file_path)
    assert manifest.sha256 == sha256_bytes(b"abc")
    assert manifest.size_bytes == 3


def test_manifest_json_round_trip(tmp_path):
    manifest = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data.json",
        content=b"abc",
    )

    path = manifest.write_json(tmp_path / "manifest.json")
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["source_id"] == "ibge"
    assert payload["sha256"] == sha256_bytes(b"abc")


@pytest.mark.parametrize("bad_payload", ["[]", '"just-a-string"', "3", "null", "true"])
def test_download_manifest_read_json_rejects_non_object(tmp_path, bad_payload):
    """A manifest file must be a JSON object — anything else raises ``ValueError``."""
    malformed = tmp_path / "bad.manifest.json"
    malformed.write_text(bad_payload, encoding="utf-8")

    with pytest.raises(ValueError, match="must be an object"):
        DownloadManifest.read_json(malformed)


def test_dataset_manifest_serializes_nested_resources():
    resource = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data.json",
        content=b"abc",
    )

    manifest = DatasetManifest.create(
        source_id="ibge",
        dataset_id="sidra-ipca",
        resources=[resource],
        title="IPCA",
    )
    payload = manifest.to_dict()

    assert payload["title"] == "IPCA"
    assert payload["resources"][0]["url"] == "https://example.test/data.json"


def test_download_manifest_version_default():
    manifest = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data.json",
        content=b"abc",
    )

    assert manifest.manifest_version == MANIFEST_VERSION


def test_rich_field_groups_default_to_none():
    manifest = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data.json",
        content=b"abc",
    )

    assert manifest.fingerprint is None
    assert manifest.source_meta is None
    assert manifest.lineage is None
    assert manifest.quality is None
    assert manifest.execution is None


def test_rich_field_groups_round_trip(tmp_path):
    base = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data.json",
        content=b"abc",
    )
    manifest = replace(
        base,
        fingerprint=ContentFingerprint(
            content_type="application/json",
            row_count=120,
            temporal_extent=["2020-01", "2025-04"],
        ),
        source_meta=SourceMetadata(expected_cadence="monthly"),
        lineage=Lineage(derived_from=["deadbeef"], pipeline_id="ipca"),
        quality=QualitySignals(validation_status="passed", null_ratio=0.0),
        execution=ExecutionInfo(duration_ms=842, retry_count=1),
    )

    path = manifest.write_json(tmp_path / "manifest.json")
    payload = json.loads(path.read_text(encoding="utf-8"))

    assert payload["fingerprint"]["row_count"] == 120
    assert payload["fingerprint"]["temporal_extent"] == ["2020-01", "2025-04"]
    assert payload["source_meta"]["expected_cadence"] == "monthly"
    assert payload["lineage"]["derived_from"] == ["deadbeef"]
    assert payload["quality"]["validation_status"] == "passed"
    assert payload["execution"]["duration_ms"] == 842


def test_run_manifest_start_and_finish():
    run = RunManifest.start(
        run_id="run-1",
        source_id="ibge",
        dataset_id="sidra-ipca",
    )
    finished = run.finish()

    assert run.status == "running"
    assert finished.status == "success"
    assert finished.finished_at is not None
    assert finished.started_at == run.started_at


def test_write_manifest_sidecar_naming_and_payload(tmp_path):
    manifest = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data.bin",
        content=b"abc",
    )
    target = tmp_path / "data.bin"
    target.write_bytes(b"abc")

    sidecar = write_manifest_sidecar(target, manifest)

    assert sidecar == tmp_path / "data.bin.manifest.json"
    assert sidecar.exists()
    payload = json.loads(sidecar.read_text(encoding="utf-8"))
    assert payload["sha256"] == sha256_bytes(b"abc")
    assert payload["size_bytes"] == 3


def test_write_manifest_sidecar_accepts_str_target_and_no_suffix(tmp_path):
    manifest = DownloadManifest.from_content(
        source_id="ibge",
        dataset_id="sidra-ipca",
        url="https://example.test/data",
        content=b"abc",
    )
    target = tmp_path / "data"

    sidecar = write_manifest_sidecar(str(target), manifest)

    assert sidecar == tmp_path / "data.manifest.json"
    assert sidecar.exists()


def test_execution_manifest_alias_is_run_manifest():
    from quantilica.core.manifests import ExecutionManifest, RunManifest

    assert ExecutionManifest is RunManifest


def test_read_manifest_sidecar_roundtrip(tmp_path):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    manifest = DownloadManifest.from_file(
        source_id="s", dataset_id="d", url="http://x", file_path=target
    )
    write_manifest_sidecar(target, manifest)
    loaded = read_manifest_sidecar(target)
    assert loaded is not None
    assert loaded.source_id == "s"
    assert loaded.sha256 == manifest.sha256
    assert loaded.size_bytes == len(b"payload")


def test_read_manifest_sidecar_fills_missing_size(tmp_path):
    target = tmp_path / "data.bin"
    target.write_bytes(b"12345")
    sidecar = tmp_path / "data.bin.manifest.json"
    sidecar.write_text(json.dumps({"source_id": "s", "dataset_id": "d"}))
    loaded = read_manifest_sidecar(target)
    assert loaded is not None
    assert loaded.size_bytes == 5


def test_read_manifest_sidecar_missing_returns_none(tmp_path):
    target = tmp_path / "data.bin"
    target.write_bytes(b"x")
    assert read_manifest_sidecar(target) is None


def test_read_manifest_sidecar_corrupt_warns_and_returns_none(tmp_path, caplog):
    target = tmp_path / "data.bin"
    target.write_bytes(b"x")
    (tmp_path / "data.bin.manifest.json").write_text("{not json")
    with caplog.at_level("WARNING"):
        assert read_manifest_sidecar(target) is None
    assert "Invalid manifest" in caplog.text


# --- trusted_sha256 -------------------------------------------------------

FAKE_SHA = "ab" * 32  # not the real digest: proves the sidecar was believed


@pytest.fixture
def reads(monkeypatch):
    """Records every file the fallback hashes (``sha256_file`` is the only reader)."""
    import quantilica.core.manifests as mod

    calls: list[str] = []
    real = mod.sha256_file

    def spy(path, *args, **kwargs):
        calls.append(str(path))
        return real(path, *args, **kwargs)

    monkeypatch.setattr(mod, "sha256_file", spy)
    monkeypatch.delenv("QUANTILICA_LAKE_REHASH", raising=False)
    return calls


def _sidecar(target, *, sha=FAKE_SHA, size=None, mtime_offset=10):
    """Write ``<target>.manifest.json`` and set its mtime after the file's."""
    sidecar = target.parent / (target.name + ".manifest.json")
    payload = {
        "sha256": sha,
        "size_bytes": target.stat().st_size if size is None else size,
    }
    sidecar.write_text(json.dumps(payload), encoding="utf-8")
    base = target.stat().st_mtime
    os.utime(sidecar, (base + mtime_offset, base + mtime_offset))
    return sidecar


def test_trusted_sha256_valid_sidecar_does_not_read_file(tmp_path, reads):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    _sidecar(target)
    assert trusted_sha256(target) == FAKE_SHA
    assert reads == []


def test_trusted_sha256_accepts_str_and_uppercase_digest(tmp_path, reads):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    _sidecar(target, sha=FAKE_SHA.upper())
    assert trusted_sha256(str(target)) == FAKE_SHA
    assert reads == []


def test_trusted_sha256_without_sidecar_reads_file(tmp_path, reads):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    assert trusted_sha256(target) == sha256_bytes(b"payload")
    assert reads == [str(target)]


def test_trusted_sha256_size_mismatch_reads_file(tmp_path, reads):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    _sidecar(target, size=3)
    assert trusted_sha256(target) == sha256_bytes(b"payload")
    assert reads == [str(target)]


def test_trusted_sha256_newer_file_reads_file(tmp_path, reads):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    _sidecar(target, mtime_offset=-60)  # file is a minute newer than the sidecar
    assert trusted_sha256(target) == sha256_bytes(b"payload")
    assert reads == [str(target)]


def test_trusted_sha256_tolerates_two_seconds_of_skew(tmp_path, reads):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    _sidecar(target, mtime_offset=-1)
    assert trusted_sha256(target) == FAKE_SHA
    assert reads == []


@pytest.mark.parametrize(
    "content",
    [
        "{not json",
        "[]",
        "null",
        json.dumps({"sha256": "abc", "size_bytes": 7}),
        json.dumps({"sha256": FAKE_SHA, "size_bytes": 0}),
        json.dumps({"sha256": FAKE_SHA}),
        json.dumps({"sha256": FAKE_SHA, "size_bytes": "x"}),
        json.dumps({"sha256": 5, "size_bytes": 7}),
    ],
)
def test_trusted_sha256_broken_sidecar_reads_file(tmp_path, reads, content):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    sidecar = _sidecar(target)
    sidecar.write_text(content, encoding="utf-8")
    assert trusted_sha256(target) == sha256_bytes(b"payload")
    assert reads == [str(target)]


def test_trusted_sha256_rehash_env_forces_read(tmp_path, reads, monkeypatch):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    _sidecar(target)
    monkeypatch.setenv("QUANTILICA_LAKE_REHASH", "1")
    assert trusted_sha256(target) == sha256_bytes(b"payload")
    assert reads == [str(target)]


@pytest.mark.parametrize("value", ["", "0", "false", "off"])
def test_trusted_sha256_rehash_env_falsey_values_keep_shortcut(
    tmp_path, reads, monkeypatch, value
):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    _sidecar(target)
    monkeypatch.setenv("QUANTILICA_LAKE_REHASH", value)
    assert trusted_sha256(target) == FAKE_SHA
    assert reads == []


def test_trusted_sha256_symlink_with_sidecar_next_to_link(tmp_path, reads):
    store = tmp_path / "store"
    view = tmp_path / "view"
    store.mkdir()
    view.mkdir()
    real = store / "data.bin"
    real.write_bytes(b"payload")
    link = view / "data.bin"
    link.symlink_to(real)
    _sidecar(link)  # sidecar sits beside the link, none beside the target
    assert not (store / "data.bin.manifest.json").exists()
    assert trusted_sha256(link) == FAKE_SHA
    assert reads == []


def test_trusted_sha256_symlink_size_is_the_targets(tmp_path, reads):
    store = tmp_path / "store"
    view = tmp_path / "view"
    store.mkdir()
    view.mkdir()
    real = store / "data.bin"
    real.write_bytes(b"payload")
    link = view / "data.bin"
    link.symlink_to(real)
    # a link's own lstat size is the length of its target path, never 7
    _sidecar(link, size=len(str(real)))
    assert trusted_sha256(link) == sha256_bytes(b"payload")
    assert reads == [str(link)]


def test_trusted_sha256_missing_file_raises(tmp_path, reads):
    from quantilica.core.exceptions import StorageError

    with pytest.raises(StorageError):
        trusted_sha256(tmp_path / "absent.bin")


def test_trusted_sha256_matches_manifest_written_by_core(tmp_path, reads):
    target = tmp_path / "data.bin"
    target.write_bytes(b"payload")
    manifest = DownloadManifest.from_file(
        source_id="s", dataset_id="d", url="http://x", file_path=target
    )
    write_manifest_sidecar(target, manifest)
    sidecar = tmp_path / "data.bin.manifest.json"
    os.utime(sidecar, (target.stat().st_mtime + 5,) * 2)
    reads.clear()  # from_file hashed the file to build the manifest
    assert trusted_sha256(target) == sha256_bytes(b"payload")
    assert reads == []


def test_manifest_matches_remote_rule():
    """Regra compartilhada por HTTP e FTP (retenção só do sidecar)."""
    import datetime as dt

    from quantilica.core.manifests import (
        DownloadManifest,
        SourceMetadata,
        manifest_matches_remote,
    )

    manifest = DownloadManifest.from_content(
        source_id="s", dataset_id="d", url="u", content=b"0123456789"
    )
    manifest = replace(
        manifest,
        source_meta=SourceMetadata(
            etag='"abc"', last_modified="2024-01-01T12:00:00+00:00"
        ),
    )
    same = dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC)
    later = dt.datetime(2024, 1, 2, tzinfo=dt.UTC)
    # ETag igual vale por si só
    assert manifest_matches_remote(
        manifest, remote_size=None, remote_modified=None, remote_etag='"abc"'
    )
    # sem data remota: baixa
    assert not manifest_matches_remote(manifest, remote_size=10, remote_modified=None)
    assert manifest_matches_remote(manifest, remote_size=10, remote_modified=same)
    assert not manifest_matches_remote(manifest, remote_size=10, remote_modified=later)
    assert not manifest_matches_remote(manifest, remote_size=11, remote_modified=same)
    assert not manifest_matches_remote(manifest, remote_size=None, remote_modified=same)
    assert manifest_matches_remote(
        manifest, remote_size=None, remote_modified=same, check_size=False
    )


def _sidecar_payload(tmp_path):
    target = tmp_path / "dado@20261101.csv"
    target.write_bytes(b"abc")
    sidecar = tmp_path / "dado@20261101.csv.manifest.json"
    payload = {
        "sha256": sha256_bytes(b"abc"),
        "size_bytes": 3,
        "fetched_at": "2026-11-01T10:00:00Z",
        "url": "https://example.test/dado.csv",
        "chave_desconhecida": {"a": 1},
    }
    sidecar.write_text(json.dumps(payload), encoding="utf-8")
    return target, sidecar, payload


def test_mark_sidecar_verified_grava_so_verified_at_e_guarda_mtime(tmp_path):
    target, sidecar, payload = _sidecar_payload(tmp_path)
    os.chmod(sidecar, 0o640)
    os.utime(sidecar, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
    when = dt.datetime(2026, 12, 18, 7, 30, tzinfo=dt.UTC)

    assert mark_sidecar_verified(target, verified_at=when) is True

    after = json.loads(sidecar.read_text(encoding="utf-8"))
    assert after.pop("verified_at") == "2026-12-18T07:30:00Z"
    assert after == payload  # fetched_at, sha256 e chaves desconhecidas intactos
    assert sidecar.stat().st_mtime_ns == 1_700_000_000_000_000_000
    if os.name != "nt":  # o Windows não guarda os bits de permissão do POSIX
        assert sidecar.stat().st_mode & 0o777 == 0o640
    assert read_sidecar_verified_at(target) == when


def test_mark_sidecar_verified_so_avanca(tmp_path):
    target, _sidecar, _ = _sidecar_payload(tmp_path)
    newer = dt.datetime(2026, 12, 18, 7, 30, tzinfo=dt.UTC)
    older = dt.datetime(2026, 12, 18, 6, 30, tzinfo=dt.UTC)

    assert mark_sidecar_verified(target, verified_at=newer) is True
    assert mark_sidecar_verified(target, verified_at=older) is False
    assert mark_sidecar_verified(target, verified_at=newer) is False
    assert read_sidecar_verified_at(target) == newer


def test_mark_sidecar_verified_sobrescreve_valor_muito_a_frente_do_relogio(tmp_path):
    target, _sidecar, _ = _sidecar_payload(tmp_path)
    now = dt.datetime(2026, 12, 18, 7, 30, tzinfo=dt.UTC)
    future = now + dt.timedelta(days=30)
    near = now + dt.timedelta(hours=12)

    assert mark_sidecar_verified(target, verified_at=future) is True
    # relógio corrigido: o valor gravado está a mais de 1 dia à frente, vale o novo
    assert mark_sidecar_verified(target, verified_at=now) is True
    assert read_sidecar_verified_at(target) == now
    # dentro da tolerância de 1 dia, continua só avançando
    assert mark_sidecar_verified(target, verified_at=near) is True
    assert mark_sidecar_verified(target, verified_at=now) is False
    assert read_sidecar_verified_at(target) == near


def test_mark_sidecar_verified_sem_sidecar_ou_corrompido_nao_falha(tmp_path):
    target = tmp_path / "x@20261101.csv"
    target.write_bytes(b"x")
    assert mark_sidecar_verified(target) is False
    assert read_sidecar_verified_at(target) is None

    (tmp_path / "x@20261101.csv.manifest.json").write_text("[1, 2]", encoding="utf-8")
    assert mark_sidecar_verified(target) is False
    (tmp_path / "x@20261101.csv.manifest.json").write_text("{", encoding="utf-8")
    assert mark_sidecar_verified(target) is False
    assert read_sidecar_verified_at(target) is None


def test_mark_sidecar_verified_data_ingenua_vale_utc(tmp_path):
    target, _sidecar, _ = _sidecar_payload(tmp_path)
    mark_sidecar_verified(target, verified_at=dt.datetime(2026, 12, 18, 7, 0))
    assert read_sidecar_verified_at(target) == dt.datetime(
        2026, 12, 18, 7, 0, tzinfo=dt.UTC
    )


NOVA = "https://example.test/dado-novo.csv"


def test_mark_sidecar_url_confirmed_acrescenta_sem_tocar_na_url_historica(tmp_path):
    target, sidecar, payload = _sidecar_payload(tmp_path)
    os.chmod(sidecar, 0o640)
    os.utime(sidecar, ns=(1_700_000_000_000_000_000, 1_700_000_000_000_000_000))
    when = dt.datetime(2026, 12, 20, 7, 30, tzinfo=dt.UTC)

    assert mark_sidecar_url_confirmed(target, NOVA, confirmed_at=when) is True

    after = json.loads(sidecar.read_text(encoding="utf-8"))
    assert after.pop("confirmed_urls") == {NOVA: "2026-12-20T07:30:00Z"}
    assert after == payload  # url, sha256, fetched_at e chaves desconhecidas intactos
    assert sidecar.stat().st_mtime_ns == 1_700_000_000_000_000_000
    if os.name != "nt":
        assert sidecar.stat().st_mode & 0o777 == 0o640
    assert read_sidecar_confirmed_urls(target) == {NOVA: when}


def test_mark_sidecar_url_confirmed_so_avanca_e_ignora_a_url_ja_descrita(tmp_path):
    target, sidecar, payload = _sidecar_payload(tmp_path)
    newer = dt.datetime(2026, 12, 20, 7, 30, tzinfo=dt.UTC)
    older = dt.datetime(2026, 12, 20, 6, 30, tzinfo=dt.UTC)

    assert mark_sidecar_url_confirmed(target, NOVA, confirmed_at=newer) is True
    assert mark_sidecar_url_confirmed(target, NOVA, confirmed_at=older) is False
    assert mark_sidecar_url_confirmed(target, NOVA, confirmed_at=newer) is False
    assert read_sidecar_confirmed_urls(target) == {NOVA: newer}
    # O endereço que o sidecar já descreve não precisa de registro.
    antes = sidecar.read_bytes()
    assert mark_sidecar_url_confirmed(target, payload["url"]) is False
    assert sidecar.read_bytes() == antes


def test_mark_sidecar_url_confirmed_requested_url_conta_como_descrita(tmp_path):
    target, sidecar, payload = _sidecar_payload(tmp_path)
    payload["source_meta"] = {"requested_url": NOVA}
    sidecar.write_text(json.dumps(payload), encoding="utf-8")

    assert mark_sidecar_url_confirmed(target, NOVA) is False
    assert read_sidecar_confirmed_urls(target) == {}


def test_mark_sidecar_url_confirmed_limita_o_mapa_as_mais_recentes(tmp_path):
    target, _sidecar, _ = _sidecar_payload(tmp_path)
    base = dt.datetime(2026, 12, 1, tzinfo=dt.UTC)
    for dia in range(MAX_CONFIRMED_URLS + 3):
        mark_sidecar_url_confirmed(
            target,
            f"https://example.test/u{dia:02d}.csv",
            confirmed_at=base + dt.timedelta(minutes=dia),
        )

    urls = read_sidecar_confirmed_urls(target)
    assert len(urls) == MAX_CONFIRMED_URLS
    assert "https://example.test/u00.csv" not in urls
    assert f"https://example.test/u{MAX_CONFIRMED_URLS + 2:02d}.csv" in urls


def test_mark_sidecar_url_confirmed_mapa_invalido_e_substituido(tmp_path):
    target, sidecar, payload = _sidecar_payload(tmp_path)
    payload["confirmed_urls"] = ["nao", "e", "um", "mapa"]
    sidecar.write_text(json.dumps(payload), encoding="utf-8")
    assert read_sidecar_confirmed_urls(target) == {}

    assert mark_sidecar_url_confirmed(target, NOVA) is True

    assert list(read_sidecar_confirmed_urls(target)) == [NOVA]


def test_read_sidecar_confirmed_urls_descarta_entradas_ruins(tmp_path):
    target, sidecar, payload = _sidecar_payload(tmp_path)
    payload["confirmed_urls"] = {
        NOVA: "2026-12-20T07:30:00Z",
        "https://example.test/b.csv": "nao-e-data",
        "https://example.test/c.csv": 20261220,
    }
    sidecar.write_text(json.dumps(payload), encoding="utf-8")

    assert read_sidecar_confirmed_urls(target) == {
        NOVA: dt.datetime(2026, 12, 20, 7, 30, tzinfo=dt.UTC)
    }


def test_mark_sidecar_url_confirmed_sem_sidecar_ou_corrompido_nao_falha(tmp_path):
    target = tmp_path / "x@20261101.csv"
    target.write_bytes(b"x")
    assert mark_sidecar_url_confirmed(target, NOVA) is False
    (tmp_path / "x@20261101.csv.manifest.json").write_text("[1]", encoding="utf-8")
    assert mark_sidecar_url_confirmed(target, NOVA) is False
    (tmp_path / "x@20261101.csv.manifest.json").write_text("{", encoding="utf-8")
    assert mark_sidecar_url_confirmed(target, NOVA) is False
    assert read_sidecar_confirmed_urls(target) == {}


def test_as_marcas_do_sidecar_seguem_importaveis_de_manifests() -> None:
    """``manifests`` reexporta o que mora em ``sidecar`` (a API pública não mudou)."""
    from quantilica.core import manifests, sidecar

    for nome in (
        "CONFIRMED_URLS_KEY",
        "MANIFEST_SIDECAR_SUFFIX",
        "MAX_CONFIRMED_URLS",
        "VERIFIED_AT_KEY",
        "confirmed_urls_of",
        "manifest_sidecar_path",
        "mark_sidecar_url_confirmed",
        "mark_sidecar_verified",
        "parse_remote_datetime",
        "read_sidecar_confirmed_urls",
        "read_sidecar_verified_at",
    ):
        assert getattr(manifests, nome) is getattr(sidecar, nome), nome
