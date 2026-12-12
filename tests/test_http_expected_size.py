"""Tamanho esperado informado pelo chamador (``expected_size``).

Servidor local de verdade (``http.server`` em thread) que responde chunked, sem
``Content-Length``, e corta o corpo no meio, com ou sem fechar a conexão.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import gzip
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from quantilica.core.http import (
    AsyncHttpClient,
    HttpClient,
    IncompleteDownloadError,
    is_remote_more_recent,
)
from quantilica.core.manifests import (
    DownloadManifest,
    SourceMetadata,
    etag_implied_size,
    manifest_matches_remote,
)

LINES = [b'2024-01-01;"CONCESSIONARIA";%05d\n' % i for i in range(4000)]
FULL = b"data;concessionaria;n\n" + b"".join(LINES)
TOTAL = len(FULL)
# Corte em fronteira de linha: o teste da quebra de linha final não o pega.
CUT = len(b"data;concessionaria;n\n" + b"".join(LINES[:1000]))
assert FULL[:CUT].endswith(b"\n")


@dataclass
class Fonte:
    """Comportamento do servidor falso (mutável entre as chamadas)."""

    body: bytes = FULL
    etag: str | None = None
    last_modified: str | None = None
    gzip: bool = False
    # Quantos bytes da 1a resposta (sem Range) saem antes do corte; None = tudo.
    cut: int | None = None
    # "limpo": envia o chunk final (0) e fecha; "abrupto": fecha sem terminar.
    end: str = "limpo"
    honor_range: bool = False
    gets: list[str | None] = field(default_factory=list)
    heads: int = 0


def _make_handler(fonte: Fonte) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args: object) -> None:
            pass

        def _headers(self, status: int = 200, extra: dict[str, str] | None = None):
            self.send_response(status)
            if fonte.etag:
                self.send_header("ETag", fonte.etag)
            if fonte.last_modified:
                self.send_header("Last-Modified", fonte.last_modified)
            if fonte.gzip:
                self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Type", "text/csv")
            self.send_header("Transfer-Encoding", "chunked")
            for key, value in (extra or {}).items():
                self.send_header(key, value)
            self.end_headers()

        def do_HEAD(self) -> None:
            fonte.heads += 1
            self._headers()

        def do_GET(self) -> None:
            rng = self.headers.get("Range")
            fonte.gets.append(rng)
            body = gzip.compress(fonte.body) if fonte.gzip else fonte.body
            if rng and fonte.honor_range:
                start = int(rng.removeprefix("bytes=").rstrip("-"))
                self._headers(206)
                self._write(body[start:], cut=None)
                return
            self._headers(200)
            self._write(body, cut=fonte.cut)

        def _write(self, body: bytes, *, cut: int | None) -> None:
            sent = body if cut is None else body[:cut]
            for i in range(0, len(sent), 4096):
                piece = sent[i : i + 4096]
                self.wfile.write(b"%x\r\n" % len(piece) + piece + b"\r\n")
            if cut is None or fonte.end == "limpo":
                self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
            if cut is not None:
                self.close_connection = True

    return Handler


@pytest.fixture
def servidor() -> Iterator[tuple[Fonte, str]]:
    fonte = Fonte()
    server = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(fonte))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield fonte, f"http://127.0.0.1:{server.server_port}/f.csv"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _dl(url: str, path: Path, *, is_async: bool = False, **extra):
    kw = dict(attempts=2, retry_base_delay=0.0)
    opts = dict(source_id="s", dataset_id="d", producer="t", **extra)
    if is_async:
        return asyncio.run(
            AsyncHttpClient(**kw).download_with_manifest(url, path, **opts)
        )
    return HttpClient(**kw).download_with_manifest(url, path, **opts)


def _nada_sobrou(tmp_path: Path) -> None:
    assert list(tmp_path.iterdir()) == []


# --------------------------------------------------------------------------- #
# Verificação depois do download
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("is_async", [False, True])
def test_corte_limpo_em_linha_sem_tamanho_passa_como_antes(
    servidor, tmp_path, is_async
):
    """Sem tamanho esperado e sem sinal no servidor, não há como saber (inalterado)."""
    fonte, url = servidor
    fonte.cut = CUT
    path = _dl(url, tmp_path / "f.csv", is_async=is_async)
    assert path.stat().st_size == CUT


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("fim", ["limpo", "abrupto"])
def test_corte_com_tamanho_esperado_nao_promove(servidor, tmp_path, is_async, fim):
    fonte, url = servidor
    fonte.cut = CUT
    fonte.end = fim
    with pytest.raises(Exception) as info:  # noqa: PT011 - abrupto vira RetryError
        _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=TOTAL)
    if fim == "limpo":
        assert isinstance(info.value, IncompleteDownloadError)
        assert f"received {CUT} bytes" in str(info.value)
        assert f"{TOTAL}" in str(info.value)
        assert "catalog" in str(info.value)
    assert len(fonte.gets) >= 2  # tentou de novo
    _nada_sobrou(tmp_path)


@pytest.mark.parametrize("is_async", [False, True])
def test_tamanho_esperado_igual_grava_e_registra_o_tamanho(
    servidor, tmp_path, is_async
):
    _, url = servidor
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=TOTAL)
    assert path.read_bytes() == FULL
    manifest = DownloadManifest.read_json(tmp_path / "f.csv.manifest.json")
    assert manifest.size_bytes == TOTAL


def test_baixou_mais_que_o_catalogo_aceita(servidor, tmp_path):
    """Catálogo desatualizado (arquivo cresceu): só o menor é erro."""
    _, url = servidor
    path = _dl(url, tmp_path / "f.csv", expected_size=TOTAL - 500)
    assert path.read_bytes() == FULL


def test_corte_com_retomada_por_range_completa(servidor, tmp_path):
    fonte, url = servidor
    fonte.cut = CUT
    fonte.honor_range = True
    path = _dl(url, tmp_path / "f.csv", expected_size=TOTAL)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None, f"bytes={CUT}-"]


def test_tamanho_esperado_cede_ao_do_servidor(servidor, tmp_path):
    """O ETag da própria resposta vale mais que o catálogo (que pode estar velho)."""
    fonte, url = servidor
    fonte.etag = f'"1793725707.93-{TOTAL}"'
    path = _dl(url, tmp_path / "f.csv", expected_size=TOTAL * 2)
    assert path.read_bytes() == FULL


def test_corpo_comprimido_confere_o_tamanho_decodificado(servidor, tmp_path):
    fonte, url = servidor
    fonte.gzip = True
    fonte.etag = f'"1793725707.93-{TOTAL}"'
    assert _dl(url, tmp_path / "f.csv", expected_size=TOTAL).read_bytes() == FULL
    with pytest.raises(IncompleteDownloadError):
        _dl(url, tmp_path / "g.csv", expected_size=TOTAL + 10_000)
    assert not (tmp_path / "g.csv").exists()
    assert not (tmp_path / "g.csv.manifest.json").exists()


@pytest.mark.parametrize("valor", [None, 0, -1])
def test_tamanho_esperado_vazio_nao_verifica(servidor, tmp_path, valor):
    fonte, url = servidor
    fonte.cut = CUT
    path = _dl(url, tmp_path / "f.csv", expected_size=valor)
    assert path.stat().st_size == CUT


# --------------------------------------------------------------------------- #
# Frescor
# --------------------------------------------------------------------------- #


def _local(tmp_path: Path, size: int) -> Path:
    path = tmp_path / "f.csv"
    path.write_bytes(FULL[:size])
    return path


def test_local_truncado_com_tamanho_do_catalogo_e_rebaixado(servidor, tmp_path):
    fonte, url = servidor
    _local(tmp_path, CUT)
    path = _dl(url, tmp_path / "f.csv", expected_size=TOTAL)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None]


def test_local_do_tamanho_do_catalogo_e_fresco(servidor, tmp_path):
    fonte, url = servidor
    _local(tmp_path, TOTAL)
    _dl(url, tmp_path / "f.csv", expected_size=TOTAL)
    assert fonte.gets == []


def test_local_de_outro_tamanho_para_mais_ou_menos_nao_e_fresco(servidor, tmp_path):
    """A fonte regrava o arquivo: o tamanho muda e o catálogo manda."""
    fonte, url = servidor
    fonte.body = FULL + b"2025-01-01;X;1\n"
    _local(tmp_path, TOTAL)
    path = _dl(url, tmp_path / "f.csv", expected_size=len(fonte.body))
    assert path.read_bytes() == fonte.body
    assert len(fonte.gets) == 1


def test_sem_tamanho_esperado_o_local_truncado_segue_fresco(servidor, tmp_path):
    """Sem nenhum sinal de tamanho (nem ETag), o frescor é o de antes."""
    fonte, url = servidor
    _local(tmp_path, CUT)
    _dl(url, tmp_path / "f.csv")
    assert fonte.gets == []


def test_etag_com_tamanho_maior_que_o_local_rebaixa(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = f'"1793725707.93-{TOTAL}"'
    _local(tmp_path, CUT)
    path = _dl(url, tmp_path / "f.csv")
    assert path.read_bytes() == FULL


def test_etag_com_tamanho_menor_ou_igual_ao_local_e_fresco(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = f'"1793725707.93-{TOTAL}"'
    _local(tmp_path, TOTAL)
    _dl(url, tmp_path / "f.csv")
    assert fonte.gets == []
    fonte.etag = '"1793725707.93-100"'  # ETag velho/menor: ignora
    _dl(url, tmp_path / "f.csv")
    assert fonte.gets == []


def test_etag_opaco_nao_conta_como_tamanho(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = '"abc123-def"'
    _local(tmp_path, CUT)
    _dl(url, tmp_path / "f.csv")
    assert fonte.gets == []


def test_content_length_continua_valendo(tmp_path):
    """Com Content-Length a regra é a de sempre; o tamanho do chamador não entra."""
    import httpx2

    path = tmp_path / "f.csv"
    path.write_bytes(b"x" * 10)
    ok = httpx2.Response(200, headers={"Content-Length": "10"})
    assert not is_remote_more_recent(ok, path, expected_size=999)
    outro = httpx2.Response(200, headers={"Content-Length": "11"})
    assert is_remote_more_recent(outro, path)
    sem = httpx2.Response(200, headers={"Transfer-Encoding": "chunked"})
    assert is_remote_more_recent(sem, path, expected_size=11)
    assert not is_remote_more_recent(sem, path, expected_size=10)
    assert not is_remote_more_recent(sem, path)
    assert not is_remote_more_recent(sem, path, expected_size=0)
    assert not is_remote_more_recent(sem, path, check_size=False, expected_size=11)


# --------------------------------------------------------------------------- #
# Só o sidecar (bruto removido)
# --------------------------------------------------------------------------- #


def _manifest(size: int, etag: str | None) -> DownloadManifest:
    stamp = dt.datetime(2026, 12, 1, tzinfo=dt.UTC).isoformat()
    return DownloadManifest(
        source_id="s",
        dataset_id="d",
        url="https://x.test/f.csv",
        fetched_at=stamp,
        sha256="0" * 64,
        size_bytes=size,
        source_meta=SourceMetadata(etag=etag, last_modified=stamp),
    )


def test_etag_implied_size():
    assert etag_implied_size('"1793725707.93-55520058"') == 55520058
    assert etag_implied_size('W/"1793725707-10"') == 10
    assert etag_implied_size('"abc123-def"') is None
    assert etag_implied_size('"1.5-0"') is None
    assert etag_implied_size(None) is None


def test_sidecar_de_download_truncado_nao_casa_pelo_etag():
    etag = f'"1793725707.93-{TOTAL}"'
    kw = dict(remote_size=None, remote_modified=None, remote_etag=etag)
    assert manifest_matches_remote(_manifest(TOTAL, etag), **kw)
    assert not manifest_matches_remote(_manifest(CUT, etag), **kw)
    # ETag opaco: nada a conferir, vale o ETag como antes.
    assert manifest_matches_remote(
        _manifest(CUT, '"abc"'), **{**kw, "remote_etag": '"abc"'}
    )


def test_sidecar_com_tamanho_diferente_do_esperado_nao_casa():
    etag = '"opaco"'
    kw = dict(remote_size=None, remote_modified=None, remote_etag=etag)
    assert manifest_matches_remote(_manifest(10, etag), **kw)
    assert manifest_matches_remote(_manifest(10, etag), expected_size=10, **kw)
    assert not manifest_matches_remote(_manifest(10, etag), expected_size=11, **kw)
    assert manifest_matches_remote(_manifest(10, etag), expected_size=None, **kw)


def test_so_sidecar_com_tamanho_esperado_diferente_rebaixa(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = '"opaco"'
    path = _dl(url, tmp_path / "f.csv", expected_size=TOTAL)
    path.unlink()  # retenção só do sidecar
    fonte.gets.clear()
    # mesmo tamanho: continua fresco, sem recriar o bruto
    _dl(url, tmp_path / "f.csv", expected_size=TOTAL)
    assert fonte.gets == [] and not path.exists()
    # o catálogo agora diz outro tamanho: baixa de novo
    fonte.body = FULL + b"2025-01-01;X;1\n"
    _dl(url, tmp_path / "f.csv", expected_size=len(fonte.body))
    assert path.read_bytes() == fonte.body
