"""Testes para quantilica.core.ftp (contrato de progresso e QUIT resiliente).

Contexto: sync DATASUS 2026-09-27 — todo download FTP com progresso morria no
primeiro chunk (`update_cb()` exige `(downloaded, total)`, mas o FTP chamava
`progress(n)`), e 550 no `QUIT` pós-RETR invalidava downloads íntegros.
"""

from __future__ import annotations

import datetime as dt
import ftplib
import json
from pathlib import Path

import pytest

from quantilica.core.ftp import FtpClient, parse_ftp_list_line
from quantilica.core.manifests import DownloadManifest


class FakeFTP:
    """ftplib.FTP fake: SIZE/RETR/MDTM configuráveis, QUIT pode falhar."""

    def __init__(
        self,
        chunks: list[bytes] | None = None,
        size: int | None = 10,
        quit_error: Exception | None = None,
        retr_error: Exception | None = None,
    ) -> None:
        self._chunks = chunks if chunks is not None else [b"hello", b"world"]
        self._size = size
        self._quit_error = quit_error
        self._retr_error = retr_error
        self.quit_called = False
        self.close_called = False
        self.opens = 0
        self.log: list[str] = []

    def size(self, url: str):
        if isinstance(self._size, Exception):
            raise self._size
        return self._size

    def retrbinary(self, cmd: str, cb, blocksize: int = 8192, rest=None) -> str:
        if self._retr_error is not None:
            raise self._retr_error
        for chunk in self._chunks:
            cb(chunk)
        return "226 Transfer complete"

    def sendcmd(self, cmd: str) -> str:
        return "213 20240101120000"

    def quit(self) -> str:
        self.quit_called = True
        if self._quit_error is not None:
            raise self._quit_error
        return "221 Bye"

    def close(self) -> None:
        self.close_called = True


def _client(fake: FakeFTP, **kwargs) -> FtpClient:
    client = FtpClient("ftp.example.com", attempts=1, **kwargs)

    def _open():
        fake.opens += 1
        return fake

    client._open = _open  # type: ignore[method-assign]
    return client


def _download(client: FtpClient, tmp_path: Path, progress=None) -> Path:
    return client.download_with_manifest(
        "pub/x.dbc",
        tmp_path / "x.dbc",
        source_id="datasus",
        dataset_id="sih-rd",
        producer="test",
        force=True,
        progress=progress,
    )


def test_progress_contract_two_args(tmp_path: Path):
    """Contrato canônico: progress(downloaded, total) — nunca progress(n)."""
    calls: list[tuple[int, int]] = []
    target = _download(
        _client(FakeFTP(chunks=[b"12345", b"67890"], size=10)),
        tmp_path,
        progress=lambda d, t: calls.append((d, t)),
    )
    assert target.read_bytes() == b"1234567890"
    assert calls == [(5, 10), (10, 10)]


def test_progress_total_zero_when_size_unsupported(tmp_path: Path):
    """SIZE ausente: total=0 (degradado, mas funcional)."""
    calls: list[tuple[int, int]] = []
    _download(
        _client(FakeFTP(size=ftplib.error_perm("500 SIZE not supported"))),
        tmp_path,
        progress=lambda d, t: calls.append((d, t)),
    )
    assert calls == [(5, 0), (10, 0)]


def test_quit_550_does_not_invalidate_download(tmp_path: Path):
    """550 no QUIT pós-RETR não pode virar FetchError (caso IIS)."""
    fake = FakeFTP(quit_error=ftplib.error_perm("550 network name unavailable"))
    target = _download(_client(fake), tmp_path)
    assert target.read_bytes() == b"helloworld"
    assert fake.quit_called
    manifest = Path(str(target) + ".manifest.json")
    assert manifest.is_file()


def test_body_exception_propagates_not_masked(tmp_path: Path):
    """Erro de rede no RETR sobe como erro de busca, nunca como erro de disco."""
    from quantilica.core.exceptions import FetchError

    fake = FakeFTP(retr_error=OSError("connection reset"))
    with pytest.raises(FetchError, match="Could not download") as info:
        _download(_client(fake), tmp_path)
    assert "Could not write stream" not in str(info.value)
    assert "ftp.example.com/pub/x.dbc" in str(info.value)


class FlakyFTP(FakeFTP):
    """RETR que falha com ``error`` nas primeiras ``failures`` chamadas."""

    def __init__(self, error: Exception, failures: int, **kwargs) -> None:
        super().__init__(**kwargs)
        self._error = error
        self._failures = failures
        self.retr_calls = 0

    def retrbinary(self, cmd: str, cb, blocksize: int = 8192, rest=None) -> str:
        self.retr_calls += 1
        if self.retr_calls <= self._failures:
            cb(b"par")  # a conexão cai depois de entregar parte do arquivo
            raise self._error
        return super().retrbinary(cmd, cb, blocksize, rest)


def _retrying_client(fake: FakeFTP, attempts: int = 3) -> FtpClient:
    client = FtpClient(
        "ftp.example.com", attempts=attempts, retry_base_delay=0, retry_jitter=0
    )

    def _open():
        fake.opens += 1
        return fake

    client._open = _open  # type: ignore[method-assign]
    return client


def test_network_timeout_on_retr_is_retried(tmp_path: Path):
    fake = FlakyFTP(TimeoutError("timed out"), failures=1)
    target = _download(_retrying_client(fake), tmp_path)
    assert fake.retr_calls == 2
    assert target.read_bytes() == b"helloworld"
    assert Path(str(target) + ".manifest.json").is_file()
    assert list(tmp_path.glob(".x.dbc.*.tmp")) == []


def test_network_timeout_exhausts_attempts_as_fetch_error(tmp_path: Path):
    from quantilica.core.exceptions import FetchError, StorageError

    fake = FlakyFTP(TimeoutError("timed out"), failures=99)
    with pytest.raises(FetchError, match="after 3 attempt") as info:
        _download(_retrying_client(fake, attempts=3), tmp_path)
    assert not isinstance(info.value, StorageError)
    assert "Could not write stream" not in str(info.value)
    assert "ftp.example.com/pub/x.dbc" in str(info.value)
    assert fake.retr_calls == 3
    assert list(tmp_path.glob(".x.dbc.*.tmp")) == []
    assert not (tmp_path / "x.dbc").exists()


def test_local_disk_error_is_storage_error_and_not_retried(tmp_path: Path, monkeypatch):
    import errno
    import os

    from quantilica.core.exceptions import StorageError

    real_fdopen = os.fdopen

    class _FullDisk:
        def __init__(self, f) -> None:
            self._f = f

        def write(self, data: bytes) -> int:
            raise OSError(errno.ENOSPC, "No space left on device")

        def __getattr__(self, name):
            return getattr(self._f, name)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return self._f.__exit__(*exc)

    monkeypatch.setattr(os, "fdopen", lambda *a, **k: _FullDisk(real_fdopen(*a, **k)))

    fake = FakeFTP()
    with pytest.raises(StorageError, match="Could not write stream atomically"):
        _download(_retrying_client(fake, attempts=3), tmp_path)
    assert fake.opens == 1
    assert list(tmp_path.glob(".x.dbc.*.tmp")) == []


# ---------------------------------------------------------------------------
# Retenção só do sidecar (arquivo apagado, manifesto sobrevive)
# ---------------------------------------------------------------------------


class ProbeFTP(FakeFTP):
    """FakeFTP cujo SIZE/MDTM são configuráveis; conta RETR e registra a ordem.

    Como servidores reais em modo ASCII, ``SIZE`` recusa (550) se o ``TYPE I``
    não foi enviado antes.
    """

    def __init__(
        self,
        *,
        size: int | Exception | None = 10,
        mdtm: str | Exception = "213 20240101120000",
        chunks: list[bytes] | None = None,
    ) -> None:
        super().__init__(chunks=chunks, size=size)  # type: ignore[arg-type]
        self._mdtm = mdtm
        self.retr_calls = 0
        self.binary = False

    def voidcmd(self, cmd: str) -> str:
        self.log.append(cmd)
        if cmd == "TYPE I":
            self.binary = True
        return "200 ok"

    def size(self, url: str):
        self.log.append("SIZE")
        if not self.binary:
            raise ftplib.error_perm("550 SIZE not allowed in ASCII mode")
        return super().size(url)

    def retrbinary(self, cmd: str, cb, blocksize: int = 8192, rest=None) -> str:
        self.log.append("RETR")
        self.binary = True
        self.retr_calls += 1
        return super().retrbinary(cmd, cb, blocksize, rest)

    def sendcmd(self, cmd: str) -> str:
        self.log.append(cmd.split()[0])
        if isinstance(self._mdtm, Exception):
            raise self._mdtm
        return self._mdtm


def _fetch(client: FtpClient, target: Path, *, force: bool = False, **kwargs) -> Path:
    return client.download_with_manifest(
        "pub/x.dbc",
        target,
        source_id="datasus",
        dataset_id="sih-rd",
        producer="test",
        force=force,
        **kwargs,
    )


def _sidecar_only(tmp_path: Path, *, mdtm: str = "213 20240101120000") -> Path:
    """Baixa, apaga o arquivo e deixa só o manifesto lateral."""
    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP(mdtm=mdtm)), target)
    target.unlink()
    assert Path(str(target) + ".manifest.json").is_file()
    return target


def test_download_records_remote_mdtm_in_manifest(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    manifest = DownloadManifest.read_json(Path(str(target) + ".manifest.json"))
    assert manifest.source_meta is not None
    assert manifest.source_meta.last_modified == "2024-01-01T12:00:00Z"
    assert manifest.size_bytes == 10


def test_sidecar_only_same_size_and_date_skips(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10)
    assert _fetch(_client(fake), target) == target
    assert fake.retr_calls == 0
    assert not target.exists()  # sidecar-only: o arquivo não é recriado


def test_sidecar_only_recorded_mdtm_must_be_equal_older_downloads(tmp_path: Path):
    """MDTM gravado pelo FTP: data diferente baixa, inclusive a mais velha
    (cópia que preserva o mtime antigo com conteúdo novo)."""
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10, mdtm="213 20231231000000")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def test_sidecar_only_different_size_downloads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=11, chunks=[b"hello", b"world", b"!"])
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1
    assert target.read_bytes() == b"helloworld!"


def test_sidecar_only_newer_remote_date_downloads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10, mdtm="213 20240102000000")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1
    assert target.exists()


def test_sidecar_only_unreadable_manifest_downloads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    Path(str(target) + ".manifest.json").write_text("[1, 2]", encoding="utf-8")
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def test_sidecar_only_garbage_manifest_downloads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    Path(str(target) + ".manifest.json").write_text("{nao e json", encoding="utf-8")
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def test_sidecar_only_without_sidecar_downloads(tmp_path: Path):
    target = tmp_path / "x.dbc"
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def test_sidecar_only_force_downloads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target, force=True)
    assert fake.retr_calls == 1
    assert target.exists()


def test_sidecar_only_server_without_size_downloads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=ftplib.error_perm("500 SIZE not supported"))
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def test_sidecar_only_server_without_mdtm_downloads(tmp_path: Path):
    """Sem data o HTTP também baixa (sem Last-Modified): mesma conservadorice."""
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10, mdtm=ftplib.error_perm("500 MDTM not supported"))
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def test_sidecar_only_malformed_mdtm_downloads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10, mdtm="213 not-a-date")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def _legacy_sidecar(tmp_path: Path) -> Path:
    """Manifesto antigo: sem ``source_meta``, só ``fetched_at``."""
    target = _sidecar_only(tmp_path)
    sidecar = Path(str(target) + ".manifest.json")
    data = json.loads(sidecar.read_text(encoding="utf-8"))
    data.pop("source_meta", None)
    data["fetched_at"] = "2026-11-01T00:00:00+00:00"
    sidecar.write_text(json.dumps(data), encoding="utf-8")
    return target


@pytest.mark.parametrize(
    ("mdtm", "downloads"),
    [
        ("213 20260101000000", False),  # bem antes do fetched_at
        ("213 20261030230000", False),  # 25 h antes: fora da margem
        ("213 20261031120000", True),  # 12 h antes: dentro da margem de 1 dia
        ("213 20261031000000", False),  # exatamente 1 dia antes: pula
        ("213 20261101000000", True),  # igual ao fetched_at
        ("213 20261201000000", True),  # depois
    ],
)
def test_sidecar_only_legacy_manifest_uses_fetched_at_with_margin(
    tmp_path: Path, mdtm: str, downloads: bool
):
    """Sem MDTM gravado: ``MDTM <= fetched_at - 1 dia``; a margem protege
    servidor cujo MDTM vem em hora local."""
    target = _legacy_sidecar(tmp_path)
    fake = ProbeFTP(size=10, mdtm=mdtm)
    _fetch(_client(fake), target)
    assert fake.retr_calls == (1 if downloads else 0)


def test_sidecar_only_mdtm_with_fraction_is_parsed(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10, mdtm="213 20240101120000.250")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0


def test_probe_is_one_connection_with_type_i_before_size(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target)
    assert fake.opens == 1
    assert fake.log == ["TYPE I", "SIZE", "MDTM"]
    assert fake.retr_calls == 0


def test_download_reads_mdtm_before_retr(tmp_path: Path):
    """MDTM antes do RETR: nunca a data nova gravada com conteúdo velho."""
    fake = ProbeFTP()
    _fetch(_client(fake), tmp_path / "x.dbc")
    assert fake.log.index("MDTM") < fake.log.index("RETR")
    assert "MDTM" not in fake.log[fake.log.index("RETR") :]


def test_download_manifest_keeps_mdtm_read_before_retr(tmp_path: Path):
    """O arquivo muda entre o MDTM e o RETR: o manifesto fica com a data velha."""

    class ChangingFTP(ProbeFTP):
        def retrbinary(self, cmd, cb, blocksize=8192, rest=None):
            self._mdtm = "213 20240601000000"  # servidor atualiza durante o RETR
            return super().retrbinary(cmd, cb, blocksize, rest)

    target = tmp_path / "x.dbc"
    _fetch(_client(ChangingFTP()), target)
    manifest = DownloadManifest.read_json(Path(str(target) + ".manifest.json"))
    assert manifest.source_meta is not None
    assert manifest.source_meta.last_modified == "2024-01-01T12:00:00Z"


def test_listing_values_skip_without_any_connection(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP()
    _fetch(
        _client(fake),
        target,
        remote_size=10,
        remote_modified=dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC),
    )
    assert fake.opens == 0
    assert fake.retr_calls == 0
    assert not target.exists()


def test_listing_values_in_other_timezone_compare_as_instants(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP()
    tz = dt.timezone(dt.timedelta(hours=-3))
    _fetch(
        _client(fake),
        target,
        remote_size=10,
        remote_modified=dt.datetime(2024, 1, 1, 9, tzinfo=tz),
    )
    assert fake.opens == 0


@pytest.mark.parametrize(
    ("size", "modified"),
    [
        (11, dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC)),  # tamanho diferente
        (10, dt.datetime(2024, 1, 2, tzinfo=dt.UTC)),  # mais nova
        (10, dt.datetime(2023, 12, 31, tzinfo=dt.UTC)),  # diferente (mais velha)
        (10, None),  # só o tamanho: data desconhecida
        (None, dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC)),  # só a data
    ],
)
def test_listing_values_mismatch_downloads(tmp_path: Path, size, modified):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target, remote_size=size, remote_modified=modified)
    assert fake.retr_calls == 1
    assert fake.opens == 1  # sem sondagem: a única conexão é a do download


def test_listing_values_with_force_download(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP()
    _fetch(
        _client(fake),
        target,
        force=True,
        remote_size=10,
        remote_modified=dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC),
    )
    assert fake.retr_calls == 1


def test_present_file_keeps_mdtm_check(tmp_path: Path):
    """Arquivo presente: comportamento de antes (compara mtime local com MDTM)."""
    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP()), target)
    fake = ProbeFTP(mdtm="213 20200101000000")  # remoto bem mais velho
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0
    fake = ProbeFTP(mdtm="213 20990101000000")  # remoto no futuro
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


# ---------------------------------------------------------------------------
# Metadados da origem no sidecar (MDTM, SIZE, LIST, fuso)
# ---------------------------------------------------------------------------


class ListFTP(ProbeFTP):
    """ProbeFTP que também responde ``LIST`` (``retrlines``)."""

    def __init__(self, list_lines: list[str] | Exception | None = None, **kwargs):
        super().__init__(**kwargs)
        self._list_lines = list_lines if list_lines is not None else []
        self.list_calls: list[str] = []

    def retrlines(self, cmd: str, callback=None) -> str:
        self.list_calls.append(cmd)
        if isinstance(self._list_lines, Exception):
            raise self._list_lines
        for line in self._list_lines:
            callback(line)
        return "226 Transfer complete"


def _meta(target: Path) -> dict:
    data = json.loads(Path(str(target) + ".manifest.json").read_text())
    return {k: v for k, v in (data.get("source_meta") or {}).items() if v is not None}


def _drop_source_meta(target: Path) -> None:
    sidecar = Path(str(target) + ".manifest.json")
    data = json.loads(sidecar.read_text())
    data.pop("source_meta", None)
    sidecar.write_text(json.dumps(data))


def test_download_records_mdtm_size_and_provenance(tmp_path: Path):
    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP(size=10)), target)
    assert _meta(target) == {
        "last_modified": "2024-01-01T12:00:00Z",
        "modified_source": "mdtm",
        "content_length": 10,
    }


@pytest.mark.skipif(
    not hasattr(__import__("time"), "tzset"), reason="time.tzset só existe em POSIX"
)
def test_mdtm_is_utc_not_local_time(tmp_path: Path, monkeypatch):
    """O MDTM é UTC (RFC 3659): o mtime do arquivo não depende do fuso local."""
    import time

    monkeypatch.setenv("TZ", "America/Sao_Paulo")
    time.tzset()
    try:
        target = tmp_path / "x.dbc"
        _fetch(_client(ProbeFTP(mdtm="213 20240101120000")), target)
        expected = dt.datetime(2024, 1, 1, 12, tzinfo=dt.UTC).timestamp()
        assert target.stat().st_mtime == pytest.approx(expected, abs=1)
        assert _meta(target)["last_modified"] == "2024-01-01T12:00:00Z"
        # E o arquivo recém baixado é "atual" na checagem de frescor seguinte.
        fake = ProbeFTP(mdtm="213 20240101120000")
        _fetch(_client(fake), target)
        assert fake.retr_calls == 0
    finally:
        monkeypatch.undo()
        time.tzset()


def test_existing_file_gets_mdtm_in_sidecar_without_download(tmp_path: Path):
    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP()), target)
    _drop_source_meta(target)  # sidecar como o de antes do MDTM ser gravado
    before = json.loads(Path(str(target) + ".manifest.json").read_text())

    fake = ProbeFTP(mdtm="213 20200101000000", size=10)
    assert _fetch(_client(fake), target) == target
    assert fake.retr_calls == 0

    assert _meta(target) == {
        "last_modified": "2020-01-01T00:00:00Z",
        "modified_source": "mdtm",
        "content_length": 10,
    }
    after = json.loads(Path(str(target) + ".manifest.json").read_text())
    for key in ("sha256", "size_bytes", "fetched_at", "url"):
        assert after[key] == before[key]


def test_existing_file_without_sidecar_creates_none(tmp_path: Path):
    target = tmp_path / "x.dbc"
    target.write_bytes(b"helloworld")
    fake = ProbeFTP(mdtm="213 20200101000000")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0
    assert not Path(str(target) + ".manifest.json").exists()


def test_existing_file_does_not_overwrite_recorded_values(tmp_path: Path):
    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP(size=10)), target)
    before = _meta(target)
    fake = ProbeFTP(mdtm="213 20200101000000", size=99)
    _fetch(_client(fake), target)
    assert _meta(target) == before
    assert "SIZE" not in fake.log  # já gravado: não pergunta de novo


def test_sidecar_only_current_gets_mdtm_and_size(tmp_path: Path):
    target = _legacy_sidecar(tmp_path)
    fake = ProbeFTP(size=10, mdtm="213 20260101000000")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0 and not target.exists()
    assert _meta(target) == {
        "last_modified": "2026-01-01T00:00:00Z",
        "modified_source": "mdtm",
        "content_length": 10,
    }


def test_sidecar_only_with_listing_values_records_them_as_list(tmp_path: Path):
    target = _legacy_sidecar(tmp_path)
    fake = ProbeFTP()
    _fetch(
        _client(fake),
        target,
        remote_size=10,
        remote_modified=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
    )
    assert fake.opens == 0
    assert _meta(target) == {
        "last_modified": "2026-01-01T00:00:00Z",
        "modified_source": "list",
        "content_length": 10,
    }


def test_list_is_the_fallback_when_mdtm_fails(tmp_path: Path):
    fake = ListFTP(
        list_lines=[
            "04-25-16  10:30AM       123456 other.dbc",
            "04-25-16  10:30AM       10 x.dbc",
        ],
        mdtm=ftplib.error_perm("500 MDTM not understood"),
        size=ftplib.error_perm("550 no SIZE"),
    )
    target = tmp_path / "x.dbc"
    _fetch(_client(fake), target)
    assert fake.list_calls == ["LIST pub/x.dbc"]
    assert _meta(target) == {
        "last_modified": "2016-04-25T10:30:00Z",
        "modified_source": "list",
        "content_length": 10,
    }


def test_list_fallback_failure_leaves_no_date(tmp_path: Path):
    fake = ListFTP(
        list_lines=ftplib.error_perm("500 LIST not allowed"),
        mdtm=ftplib.error_perm("500 no MDTM"),
        size=10,
    )
    target = tmp_path / "x.dbc"
    _fetch(_client(fake), target)
    assert _meta(target) == {"content_length": 10}


def test_mdtm_wins_over_list_and_list_is_not_even_asked(tmp_path: Path):
    fake = ListFTP(list_lines=["04-25-16  10:30AM       10 x.dbc"])
    _fetch(_client(fake), tmp_path / "x.dbc")
    assert fake.list_calls == []
    assert _meta(tmp_path / "x.dbc")["modified_source"] == "mdtm"


def test_callers_date_is_used_when_mdtm_fails(tmp_path: Path):
    fake = ListFTP(
        list_lines=["04-25-16  10:30AM       10 x.dbc"],
        mdtm=ftplib.error_perm("500 no MDTM"),
    )
    target = tmp_path / "x.dbc"
    _fetch(
        _client(fake),
        target,
        source_modified=dt.datetime(2026, 11, 30, tzinfo=dt.UTC),
        modified_source="catalogo",
    )
    assert fake.list_calls == []  # o chamador já trouxe a data
    meta = _meta(target)
    assert meta["last_modified"] == "2026-11-30T00:00:00Z"
    assert meta["modified_source"] == "catalogo"


def test_listing_date_is_never_labelled_coleta(tmp_path: Path):
    fake = ProbeFTP(
        mdtm=ftplib.error_perm("500 no MDTM"), size=ftplib.error_perm("550")
    )
    target = tmp_path / "x.dbc"
    _fetch(
        _client(fake),
        target,
        remote_size=10,
        remote_modified=dt.datetime(2016, 4, 25, 10, 30, tzinfo=dt.UTC),
        modified_source="coleta",
    )
    meta = _meta(target)
    assert meta["last_modified"] == "2016-04-25T10:30:00Z"
    assert meta["modified_source"] == "list"


def test_callers_date_is_never_labelled_coleta(tmp_path: Path):
    fake = ProbeFTP(mdtm=ftplib.error_perm("500 no MDTM"))
    target = tmp_path / "x.dbc"
    _fetch(
        _client(fake),
        target,
        source_modified=dt.datetime(2026, 11, 30, tzinfo=dt.UTC),
        modified_source="coleta",
    )
    meta = _meta(target)
    assert meta["last_modified"] == "2026-11-30T00:00:00Z"
    assert "modified_source" not in meta


def test_server_mdtm_wins_over_the_callers_date(tmp_path: Path):
    target = tmp_path / "x.dbc"
    _fetch(
        _client(ProbeFTP()),
        target,
        source_modified=dt.datetime(2026, 11, 30, tzinfo=dt.UTC),
        modified_source="catalogo",
    )
    meta = _meta(target)
    assert meta["last_modified"] == "2024-01-01T12:00:00Z"
    assert meta["modified_source"] == "mdtm"


def test_listing_remote_values_are_recorded_when_mdtm_fails(tmp_path: Path):
    fake = ProbeFTP(
        mdtm=ftplib.error_perm("500 no MDTM"), size=ftplib.error_perm("550")
    )
    target = tmp_path / "x.dbc"
    _fetch(
        _client(fake),
        target,
        remote_size=10,
        remote_modified=dt.datetime(2016, 4, 25, 10, 30, tzinfo=dt.UTC),
    )
    assert _meta(target) == {
        "last_modified": "2016-04-25T10:30:00Z",
        "modified_source": "list",
        "content_length": 10,
    }


def test_old_ftp_sidecar_with_iso_plus_offset_still_loads(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    sidecar = Path(str(target) + ".manifest.json")
    data = json.loads(sidecar.read_text())
    data["source_meta"] = {"last_modified": "2024-01-01T12:00:00+00:00"}
    sidecar.write_text(json.dumps(data))
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0  # a regra de frescor aceita o formato antigo
    assert (
        _meta(target)["modified_source"] == "mdtm"
    )  # mesmo instante: rótulo preenchido


def test_sidecar_with_non_mdtm_date_is_judged_by_fetched_at_not_equality(
    tmp_path: Path,
):
    """Data do catálogo/LIST gravada: a igualdade com o MDTM nunca bateria e o
    arquivo seria rebaixado para sempre."""
    target = _sidecar_only(tmp_path)
    sidecar = Path(str(target) + ".manifest.json")
    data = json.loads(sidecar.read_text())
    data["source_meta"] = {
        "last_modified": "2026-11-30T00:00:00Z",
        "modified_source": "catalogo",
    }
    sidecar.write_text(json.dumps(data))
    fake = ProbeFTP(size=10, mdtm="213 20240101120000")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0


def test_sidecar_with_mdtm_label_still_requires_equality(tmp_path: Path):
    target = _sidecar_only(tmp_path)
    fake = ProbeFTP(size=10, mdtm="213 20231231000000")  # diferente (mais velha)
    _fetch(_client(fake), target)
    assert fake.retr_calls == 1


def test_enrichment_error_never_causes_a_redownload(tmp_path: Path, monkeypatch):
    import quantilica.core.ftp as ftp_mod

    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP()), target)

    def boom(**kwargs):
        raise RuntimeError("enrichment broke")

    monkeypatch.setattr(ftp_mod, "_ftp_source_meta", boom)
    fake = ProbeFTP(mdtm="213 20200101000000")
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0
    # idem no ramo "só sidecar"
    target.unlink()
    fake = ProbeFTP(size=10)
    _fetch(_client(fake), target)
    assert fake.retr_calls == 0


def test_size_is_not_asked_when_the_caller_passed_remote_size(tmp_path: Path):
    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP()), target)
    _drop_source_meta(target)
    fake = ProbeFTP(mdtm="213 20200101000000", size=99)
    _fetch(_client(fake), target, remote_size=10)
    assert "SIZE" not in fake.log and "TYPE I" not in fake.log
    assert _meta(target)["content_length"] == 10


def test_refused_size_is_not_repeated_every_run(tmp_path: Path):
    target = tmp_path / "x.dbc"
    _fetch(_client(ProbeFTP()), target)
    _drop_source_meta(target)
    refusing = dict(mdtm="213 20200101000000", size=ftplib.error_perm("550 no SIZE"))
    first = ProbeFTP(**refusing)
    _fetch(_client(first), target)
    assert "SIZE" in first.log
    assert "content_length" not in _meta(target)
    second = ProbeFTP(**refusing)
    _fetch(_client(second), target)
    assert "SIZE" not in second.log and "TYPE I" not in second.log
    assert second.retr_calls == 0


def test_list_fallback_runs_after_the_download(tmp_path: Path):
    """Um LIST que trava não pode impedir o download."""

    class LoggedListFTP(ListFTP):
        def retrlines(self, cmd, callback=None):
            self.log.append("LIST")
            return super().retrlines(cmd, callback)

    fake = LoggedListFTP(
        list_lines=["04-25-16  10:30AM       10 x.dbc"],
        mdtm=ftplib.error_perm("500 no MDTM"),
    )
    target = tmp_path / "x.dbc"
    _fetch(_client(fake), target)
    assert fake.log.index("RETR") < fake.log.index("LIST")
    assert _meta(target)["modified_source"] == "list"

    class HangingListFTP(ListFTP):
        def retrlines(self, cmd, callback=None):
            raise TimeoutError("LIST hung")

    target2 = tmp_path / "y.dbc"
    fake2 = HangingListFTP(mdtm=ftplib.error_perm("500 no MDTM"))
    _fetch(_client(fake2), target2)
    assert target2.read_bytes() == b"helloworld"


# ---------------------------------------------------------------------------
# parse_ftp_list_line
# ---------------------------------------------------------------------------


def test_parse_ftp_list_line_iis_file_with_am():
    line = "04-21-26  09:00AM       123456789 arquivo.csv"
    result = parse_ftp_list_line(line)
    assert result is not None
    name, size, modified = result
    assert name == "arquivo.csv"
    assert size == 123456789
    assert modified == dt.datetime(2026, 4, 21, 9, 0)


def test_parse_ftp_list_line_iis_file_with_pm():
    line = "10-02-02  03:31PM       21850 PARIS17.TXT"
    result = parse_ftp_list_line(line)
    assert result is not None
    name, size, modified = result
    assert name == "PARIS17.TXT" or name == "PARIS17"
    assert size == 21850
    assert modified == dt.datetime(2002, 10, 2, 15, 31)


def test_parse_ftp_list_line_iis_dir_returns_none():
    line = "10-02-02  03:31PM       <DIR>          docs"
    assert parse_ftp_list_line(line) is None


def test_parse_ftp_list_line_iis_name_with_spaces():
    line = "01-05-25  11:59AM             1024 meu relatorio final.xlsx"
    result = parse_ftp_list_line(line)
    assert result is not None
    name, size, modified = result
    assert name == "meu relatorio final.xlsx"
    assert size == 1024
    assert modified == dt.datetime(2025, 1, 5, 11, 59)


def test_parse_ftp_list_line_unix_regular_file_recent_time():
    line = "-rw-r--r-- 1 ftp ftp 123456789 Apr 21 09:00 arquivo.csv"
    result = parse_ftp_list_line(line, now=dt.datetime(2026, 11, 26, 12, 0))
    assert result is not None
    name, size, modified = result
    assert name == "arquivo.csv"
    assert size == 123456789
    assert modified == dt.datetime(2026, 4, 21, 9, 0)


def test_parse_ftp_list_line_unix_time_slot_before_now_keeps_year():
    line = "-rw-r--r-- 1 ftp ftp 10 Apr 21 09:00 a.csv"
    # um minuto depois do instante listado: ainda é do mesmo ano
    result = parse_ftp_list_line(line, now=dt.datetime(2026, 4, 21, 9, 1))
    assert result is not None
    assert result[2] == dt.datetime(2026, 4, 21, 9, 0)


def test_parse_ftp_list_line_unix_time_slot_after_now_goes_back_one_year():
    line = "-rw-r--r-- 1 ftp ftp 10 Apr 21 09:00 a.csv"
    # um minuto antes do instante listado: no futuro, logo do ano passado
    result = parse_ftp_list_line(line, now=dt.datetime(2026, 4, 21, 8, 59))
    assert result is not None
    assert result[2] == dt.datetime(2025, 4, 21, 9, 0)


@pytest.mark.parametrize(
    ("now", "expected_year"),
    [
        (dt.datetime(2027, 1, 1, 0, 0), 2026),  # janeiro: "Apr 21" é do ano anterior
        (dt.datetime(2027, 4, 20, 23, 59), 2026),  # véspera do dia listado
        (dt.datetime(2027, 4, 21, 9, 0), 2027),  # no instante exato
        (dt.datetime(2027, 12, 31, 23, 59), 2027),
    ],
)
def test_parse_ftp_list_line_unix_year_turn_with_fixed_clock(now, expected_year):
    line = "-rw-r--r-- 1 ftp ftp 10 Apr 21 09:00 a.csv"
    result = parse_ftp_list_line(line, now=now)
    assert result is not None
    assert result[2] == dt.datetime(expected_year, 4, 21, 9, 0)


def test_parse_ftp_list_line_unix_leap_day_in_non_leap_year_goes_back():
    line = "-rw-r--r-- 1 ftp ftp 10 Feb 29 10:00 bissexto.csv"
    # 2027 não é bissexto: o 29/02 listado só pode ser de 2024
    result = parse_ftp_list_line(line, now=dt.datetime(2027, 3, 1, 12, 0))
    assert result is not None
    assert result[2] == dt.datetime(2024, 2, 29, 10, 0)


def test_parse_ftp_list_line_unix_time_slot_without_now_uses_local_clock():
    line = "-rw-r--r-- 1 ftp ftp 10 Jan  1 00:00 a.csv"
    before = dt.datetime.now()
    result = parse_ftp_list_line(line)
    after = dt.datetime.now()
    assert result is not None
    assert result[2] <= after
    assert result[2].year in {before.year, before.year - 1, after.year}


def test_parse_ftp_list_line_unix_file_with_explicit_year():
    result = parse_ftp_list_line("-rw-r--r-- 1 root root 999 Jul  4 2023 old-data.json")
    assert result is not None
    name, size, modified = result
    assert name == "old-data.json"
    assert size == 999
    assert modified == dt.datetime(2023, 7, 4, 0, 0)


def test_parse_ftp_list_line_unix_directory_returns_none():
    assert parse_ftp_list_line("drwxr-xr-x 2 ftp ftp 4096 Apr 21 09:00 pub") is None


def test_parse_ftp_list_line_unix_symlink_returns_none():
    assert (
        parse_ftp_list_line("lrwxrwxrwx 1 ftp ftp 7 Apr 21 09:00 link -> target")
        is None
    )


def test_parse_ftp_list_line_empty_and_garbage_return_none():
    assert parse_ftp_list_line("") is None
    assert parse_ftp_list_line("   ") is None
    assert parse_ftp_list_line("total 3") is None
    assert parse_ftp_list_line("random garbage without structure") is None


def test_parse_ftp_list_line_unix_recent_file_not_in_future():
    """Arquivo com hora futura de hoje deve recuar o ano (heurística do ls)."""
    now = dt.datetime(2026, 11, 26, 10, 30)
    line = "-rw-r--r-- 1 ftp ftp 10 Nov 26 13:30 recent.csv"
    result = parse_ftp_list_line(line, now=now)
    assert result is not None
    _, _, modified = result
    assert modified == dt.datetime(2025, 11, 26, 13, 30)


def test_parse_ftp_list_line_unix_recent_file_new_year_eve_not_ambiguous():
    """Com o relógio fixo, a virada do ano deixa de ser ambígua."""
    now = dt.datetime(2026, 12, 31, 23, 59)
    line = "-rw-r--r-- 1 ftp ftp 10 Dec 31 23:30 recent.csv"
    result = parse_ftp_list_line(line, now=now)
    assert result is not None
    assert result[2] == dt.datetime(2026, 12, 31, 23, 30)


def test_parse_ftp_list_line_exported_from_package_root():
    import quantilica.core

    assert "parse_ftp_list_line" in quantilica.core.__all__
    assert quantilica.core.parse_ftp_list_line is parse_ftp_list_line
