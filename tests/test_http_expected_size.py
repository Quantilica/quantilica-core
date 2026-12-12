"""Tamanho esperado informado pelo chamador (``expected_size``).

Servidor local de verdade (``http.server`` em thread) que responde chunked, sem
``Content-Length``, e corta o corpo no meio, com ou sem fechar a conexão.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import gzip
import threading
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from quantilica.core.exceptions import CorruptPayloadError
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
from quantilica.core.retry import RetryError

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
    # Só a 1a resposta é cortada (a fonte "se recupera" depois).
    cut_first_only: bool = False
    # "limpo": envia o chunk final (0) e fecha; "abrupto": fecha sem terminar.
    end: str = "limpo"
    honor_range: bool = False
    # A resposta 206 traz Content-Range com o total.
    content_range: bool = False
    # Responde com Content-Length (sem chunked).
    content_length: bool = False
    # O HEAD não manda ETag (o GET manda).
    head_sem_etag: bool = False
    # Servidor que ignora If-Range (mas honra Range): contra a RFC, mas existe.
    ignora_if_range: bool = False
    # Defeito da resposta 206: "inicio-errado", "total-diferente",
    # "sem-content-range", "malformado" ou "sem-validadores" (omite ETag/LM).
    defeito_206: str | None = None
    # Quantas respostas 206 são cortadas (abruptas) depois de ``cut_206`` bytes.
    cortar_206: int = 0
    cut_206: int = 20000
    # Chamado com o número do GET, antes de responder (a fonte muda no meio).
    on_get: Callable[[int], None] | None = None
    gets: list[str | None] = field(default_factory=list)
    if_ranges: list[str | None] = field(default_factory=list)
    heads: int = 0


def _make_handler(fonte: Fonte) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args: object) -> None:
            pass

        def _headers(
            self,
            status: int = 200,
            extra: dict[str, str] | None = None,
            *,
            length: int | None = None,
            head: bool = False,
            sem_validadores: bool = False,
        ) -> None:
            self.send_response(status)
            if (
                fonte.etag
                and not (head and fonte.head_sem_etag)
                and not sem_validadores
            ):
                self.send_header("ETag", fonte.etag)
            if fonte.last_modified and not sem_validadores:
                self.send_header("Last-Modified", fonte.last_modified)
            if fonte.gzip:
                self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Type", "text/csv")
            if length is not None:
                self.send_header("Content-Length", str(length))
            else:
                self.send_header("Transfer-Encoding", "chunked")
            for key, value in (extra or {}).items():
                self.send_header(key, value)
            self.end_headers()

        def do_HEAD(self) -> None:
            fonte.heads += 1
            length = len(fonte.body) if fonte.content_length else None
            self._headers(length=length, head=True)

        def do_GET(self) -> None:
            rng = self.headers.get("Range")
            fonte.gets.append(rng)
            fonte.if_ranges.append(self.headers.get("If-Range"))
            if fonte.on_get is not None:
                fonte.on_get(len(fonte.gets))
            body = gzip.compress(fonte.body) if fonte.gzip else fonte.body
            if fonte.content_length:
                self._headers(length=len(body))
                self.wfile.write(body)
                return
            validator = self.headers.get("If-Range")
            if (
                validator is not None
                and not fonte.ignora_if_range
                and validator
                not in (
                    fonte.etag,
                    fonte.last_modified,
                )
            ):
                rng = None  # o arquivo mudou: resposta inteira, como manda o HTTP
            if rng and fonte.honor_range:
                start = int(rng.removeprefix("bytes=").rstrip("-"))
                if start >= len(body):
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{len(body)}")
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                extra = {}
                defeito = fonte.defeito_206
                if defeito is not None:
                    fonte.defeito_206 = None  # só a 1a retomada é defeituosa
                if fonte.content_range and defeito not in (
                    "sem-content-range",
                    "malformado",
                ):
                    ini = 0 if defeito == "inicio-errado" else start
                    tot = len(body) + 7 if defeito == "total-diferente" else len(body)
                    extra["Content-Range"] = f"bytes {ini}-{len(body) - 1}/{tot}"
                if defeito == "malformado":
                    extra["Content-Range"] = "bytes tudo"
                self._headers(206, extra, sem_validadores=defeito == "sem-validadores")
                if fonte.cortar_206 > 0:
                    fonte.cortar_206 -= 1
                    self._write(body[start:], cut=fonte.cut_206, abrupto=True)
                else:
                    self._write(body[start:], cut=None)
                return
            cut = fonte.cut
            if fonte.cut_first_only and len(fonte.gets) > 1:
                cut = None
            self._headers(200)
            self._write(body, cut=cut)

        def _write(
            self, body: bytes, *, cut: int | None, abrupto: bool = False
        ) -> None:
            sent = body if cut is None else body[:cut]
            for i in range(0, len(sent), 4096):
                piece = sent[i : i + 4096]
                self.wfile.write(b"%x\r\n" % len(piece) + piece + b"\r\n")
            if cut is None or (fonte.end == "limpo" and not abrupto):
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


def _dl(url: str, path: Path, *, is_async: bool = False, attempts: int = 2, **extra):
    kw = dict(attempts=attempts, retry_base_delay=0.0)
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
    esperado = IncompleteDownloadError if fim == "limpo" else RetryError
    with pytest.raises(esperado) as info:
        _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=TOTAL)
    if fim == "limpo":
        assert info.value.source == "catalog"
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


@pytest.mark.parametrize("is_async", [False, True])
def test_corte_so_com_catalogo_recomeca_do_zero_sem_range(servidor, tmp_path, is_async):
    """Sem validador (ETag forte/Last-Modified) não há como provar que são os
    mesmos bytes: nada de ``Range``, a transferência recomeça."""
    fonte, url = servidor
    fonte.cut = CUT
    fonte.cut_first_only = True
    fonte.honor_range = True
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=TOTAL)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None, None]


@pytest.mark.parametrize("is_async", [False, True])
def test_corte_com_etag_forte_retoma_por_range_com_if_range(
    servidor, tmp_path, is_async
):
    fonte, url = servidor
    fonte.etag = '"opaco-1"'
    fonte.cut = CUT
    fonte.cut_first_only = True
    fonte.honor_range = True
    fonte.content_range = True
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=TOTAL)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None, f"bytes={CUT}-"]
    assert fonte.if_ranges == [None, '"opaco-1"']


@pytest.mark.parametrize("is_async", [False, True])
def test_corte_com_last_modified_retoma_com_if_range(servidor, tmp_path, is_async):
    fonte, url = servidor
    fonte.etag = 'W/"fraco"'  # fraco não serve de If-Range
    fonte.last_modified = "Tue, 01 Dec 2026 10:00:00 GMT"
    fonte.cut = CUT
    fonte.cut_first_only = True
    fonte.honor_range = True
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=TOTAL)
    assert path.read_bytes() == FULL
    assert fonte.if_ranges[1] == "Tue, 01 Dec 2026 10:00:00 GMT"


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("com_etag", [False, True])
def test_arquivo_trocado_no_meio_do_download_nao_vira_mistura(
    servidor, tmp_path, com_etag, is_async
):
    """A 1a resposta (arquivo antigo) é cortada e a fonte troca o arquivo: o
    resultado é o novo inteiro, nunca antigo[:N] + novo[N:]."""
    fonte, url = servidor
    velho = FULL
    novo = b"data;concessionaria;n\n" + b"".join(
        b'2025-02-02;"OUTRA";%05d\n' % i for i in range(5000)
    )
    fonte.body = velho
    fonte.cut = CUT
    fonte.cut_first_only = True
    fonte.honor_range = True
    fonte.etag = '"v1"' if com_etag else None

    def troca(n: int) -> None:
        if n == 2:
            fonte.body = novo
            fonte.etag = '"v2"' if com_etag else None

    fonte.on_get = troca
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=len(novo))
    assert path.read_bytes() == novo
    if com_etag:  # a retomada foi condicional e a fonte respondeu inteiro
        assert fonte.if_ranges[1] == '"v1"'
    else:
        assert fonte.gets == [None, None]


def test_catalogo_maior_que_o_real_sem_etag_custa_so_as_tentativas(servidor, tmp_path):
    """``size`` errado (maior) no catálogo: erro a cada rodada, mas limitado a
    ``attempts`` corpos, sem ``Range`` (nada se cola)."""
    fonte, url = servidor
    fonte.honor_range = True
    with pytest.raises(IncompleteDownloadError):
        _dl(url, tmp_path / "f.csv", expected_size=TOTAL + 50)
    assert fonte.gets == [None, None]  # attempts=2
    _nada_sobrou(tmp_path)


@pytest.mark.parametrize("is_async", [False, True])
def test_catalogo_velho_menor_nao_desliga_a_guarda_da_quebra_de_linha(
    servidor, tmp_path, is_async
):
    """Corte no meio da linha com ``expected_size`` menor que o recebido: o
    tamanho "confere" só porque o catálogo está velho, e não prova nada."""
    fonte, url = servidor
    fonte.cut = CUT + 7  # no meio de uma linha
    with pytest.raises(CorruptPayloadError, match="quebra de linha"):
        _dl(url, tmp_path / "f.csv", is_async=is_async, expected_size=CUT - 100)
    _nada_sobrou(tmp_path)


def test_tamanho_conferido_dispensa_a_quebra_de_linha_final(servidor, tmp_path):
    fonte, url = servidor
    fonte.body = FULL[:-1]  # arquivo legítimo sem \n final
    path = _dl(url, tmp_path / "f.csv", expected_size=len(FULL) - 1)
    assert path.read_bytes() == FULL[:-1]


def test_content_range_do_206_vale_mais_que_o_catalogo(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = '"opaco-1"'
    fonte.cut = CUT
    fonte.cut_first_only = True
    fonte.honor_range = True
    fonte.content_range = True
    # catálogo absurdo: o total do Content-Range (da própria resposta) manda
    path = _dl(url, tmp_path / "f.csv", expected_size=TOTAL * 3)
    assert path.read_bytes() == FULL


def test_content_length_vale_mais_que_o_catalogo_no_download(servidor, tmp_path):
    fonte, url = servidor
    fonte.content_length = True
    path = _dl(url, tmp_path / "f.csv", expected_size=TOTAL * 2)
    assert path.read_bytes() == FULL


def test_head_sem_etag_e_get_com_etag_confere_no_get(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = f'"1793725707.93-{TOTAL}"'
    fonte.head_sem_etag = True
    fonte.cut = CUT
    with pytest.raises(IncompleteDownloadError) as info:
        _dl(url, tmp_path / "f.csv")
    assert info.value.source == "etag"
    _nada_sobrou(tmp_path)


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


def test_fonte_regrava_maior_e_o_catalogo_manda(servidor, tmp_path):
    fonte, url = servidor
    fonte.body = FULL + b"2025-01-01;X;1\n"
    _local(tmp_path, TOTAL)
    path = _dl(url, tmp_path / "f.csv", expected_size=len(fonte.body))
    assert path.read_bytes() == fonte.body
    assert len(fonte.gets) == 1


def test_local_maior_que_o_catalogo_e_fresco_nas_rodadas_seguintes(servidor, tmp_path):
    """Catálogo menor que o arquivo real (``size`` desatualizado): não rebaixa."""
    fonte, url = servidor
    _local(tmp_path, TOTAL)
    for _ in range(2):
        _dl(url, tmp_path / "f.csv", expected_size=TOTAL - 90)
    assert fonte.gets == []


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


def test_etag_fraco_com_tamanho_tambem_conta_no_frescor(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = f'W/"1793725707.93-{TOTAL}"'
    _local(tmp_path, CUT)
    path = _dl(url, tmp_path / "f.csv")
    assert path.read_bytes() == FULL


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
    assert etag_implied_size('W/"1793725707.5-10"') == 10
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


def test_sidecar_menor_que_o_esperado_nao_casa():
    etag = '"opaco"'
    kw = dict(remote_size=None, remote_modified=None, remote_etag=etag)
    assert manifest_matches_remote(_manifest(10, etag), **kw)
    assert manifest_matches_remote(_manifest(10, etag), expected_size=10, **kw)
    assert not manifest_matches_remote(_manifest(10, etag), expected_size=11, **kw)
    # catálogo menor que o gravado: o catálogo é que está velho, não casa por ele
    assert manifest_matches_remote(_manifest(10, etag), expected_size=9, **kw)
    assert manifest_matches_remote(_manifest(10, etag), expected_size=None, **kw)


def test_so_sidecar_com_tamanho_esperado_maior_rebaixa(servidor, tmp_path):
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


@pytest.mark.parametrize("catalogo", ["menor", "maior"])
def test_so_sidecar_com_etag_de_tamanho_ignora_o_catalogo_divergente(
    servidor, tmp_path, catalogo
):
    """Produção: bruto removido, ETag ``"<mtime>-<tamanho>"`` igual ao gravado e um
    ``size`` do catálogo que diverge do real. O ETag manda; duas rodadas, 0 GET."""
    fonte, url = servidor
    fonte.etag = f'"1793725707.93-{TOTAL}"'
    path = _dl(url, tmp_path / "f.csv")
    path.unlink()
    fonte.gets.clear()
    esperado = TOTAL - 40 if catalogo == "menor" else TOTAL + 40
    for _ in range(2):
        _dl(url, tmp_path / "f.csv", expected_size=esperado)
    assert fonte.gets == []
    assert not path.exists()


def test_so_sidecar_sem_etag_de_tamanho_catalogo_menor_duas_rodadas(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = '"opaco"'
    path = _dl(url, tmp_path / "f.csv")
    path.unlink()
    fonte.gets.clear()
    for _ in range(2):
        _dl(url, tmp_path / "f.csv", expected_size=TOTAL - 40)
    assert fonte.gets == []


def test_com_bruto_e_etag_de_tamanho_ignora_o_catalogo_divergente(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = f'"1793725707.93-{TOTAL}"'
    _local(tmp_path, TOTAL)
    for esperado in (TOTAL - 40, TOTAL + 40, TOTAL - 40, TOTAL + 40):
        _dl(url, tmp_path / "f.csv", expected_size=esperado)
    assert fonte.gets == []


# --------------------------------------------------------------------------- #
# Retomada: If-Range em qualquer retomada, nunca colar duas versões
# --------------------------------------------------------------------------- #

NOVO = b"data;concessionaria;n\n" + b"".join(
    b'2025-02-02;"OUTRA";%05d\n' % i for i in range(5000)
)


def _troca_no_2o_get(fonte: Fonte, *, etag: str | None, lm: str | None) -> None:
    def troca(n: int) -> None:
        if n == 2:
            fonte.body = NOVO
            fonte.etag = '"v2"' if etag else None
            fonte.last_modified = "Wed, 02 Dec 2026 10:00:00 GMT" if lm else None

    fonte.on_get = troca


LM1 = "Tue, 01 Dec 2026 10:00:00 GMT"


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("validador", ["etag", "last-modified"])
def test_corte_abrupto_e_troca_da_fonte_nao_mistura(
    servidor, tmp_path, is_async, validador
):
    """Erro de rede (sem tamanho esperado nem ETag de tamanho): a retomada leva
    If-Range; a fonte trocou o arquivo e responde inteiro, sem emenda."""
    fonte, url = servidor
    fonte.etag = '"v1"' if validador == "etag" else None
    fonte.last_modified = LM1 if validador == "last-modified" else None
    fonte.cut = 30000
    fonte.end = "abrupto"
    fonte.cut_first_only = True
    fonte.honor_range = True
    _troca_no_2o_get(fonte, etag=validador == "etag", lm=validador == "last-modified")
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, chunk_size=4096)
    assert path.read_bytes() == NOVO
    assert fonte.if_ranges[1] == ('"v1"' if validador == "etag" else LM1)


@pytest.mark.parametrize("is_async", [False, True])
def test_segunda_retomada_cortada_de_novo_tambem_leva_if_range(
    servidor, tmp_path, is_async
):
    fonte, url = servidor
    fonte.etag = '"v1"'
    fonte.cut = 30000
    fonte.end = "abrupto"
    fonte.cut_first_only = True
    fonte.honor_range = True
    fonte.content_range = True  # a fonte passa a content-range na retomada
    fonte.cortar_206 = 1
    fonte.cut_206 = 20000
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, chunk_size=4096)
    assert path.read_bytes() == FULL
    assert len(fonte.gets) == 3
    assert fonte.if_ranges == [None, '"v1"', '"v1"']


@pytest.mark.parametrize("is_async", [False, True])
def test_corte_abrupto_sem_validador_recomeca_do_zero(servidor, tmp_path, is_async):
    fonte, url = servidor
    fonte.cut = 30000
    fonte.end = "abrupto"
    fonte.cut_first_only = True
    fonte.honor_range = True
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, chunk_size=4096)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None, None]


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("validador", ["etag", "last-modified"])
def test_servidor_que_ignora_if_range_nao_mistura(
    servidor, tmp_path, is_async, validador
):
    """Servidor que honra ``Range`` mas ignora ``If-Range``: o 206 traz os
    validadores do arquivo novo, diferentes dos do primeiro, e é descartado."""
    fonte, url = servidor
    fonte.etag = '"v1"' if validador == "etag" else None
    fonte.last_modified = LM1 if validador == "last-modified" else None
    fonte.cut = 30000
    fonte.end = "abrupto"
    fonte.cut_first_only = True
    fonte.honor_range = True
    fonte.ignora_if_range = True
    _troca_no_2o_get(fonte, etag=validador == "etag", lm=validador == "last-modified")
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, attempts=3, chunk_size=4096)
    assert path.read_bytes() == NOVO
    assert fonte.gets == [None, "bytes=28672-", None]  # 7 pedaços de 4096


@pytest.mark.parametrize("is_async", [False, True])
def test_catalogo_maior_com_range_if_range_e_last_modified_mantem_o_erro(
    servidor, tmp_path, is_async
):
    """O 416 da retomada reinicia sem trocar o erro final por um RetryError."""
    fonte, url = servidor
    fonte.last_modified = LM1
    fonte.honor_range = True
    with pytest.raises(IncompleteDownloadError, match="catalog implies"):
        _dl(
            url,
            tmp_path / "f.csv",
            is_async=is_async,
            attempts=3,
            expected_size=TOTAL + 50,
        )
    corpos = [g for g in fonte.gets if g is None]
    assert len(corpos) <= 3  # no máximo `attempts` corpos inteiros
    _nada_sobrou(tmp_path)


def test_catalogo_maior_com_servidor_que_ignora_range_custa_no_maximo_attempts_mais_um(
    servidor, tmp_path
):
    fonte, url = servidor
    fonte.last_modified = LM1  # há validador: a 1a falha conta como retomada
    with pytest.raises(IncompleteDownloadError):
        _dl(url, tmp_path / "f.csv", attempts=3, expected_size=TOTAL + 50)
    assert len(fonte.gets) <= 3 + 1
    _nada_sobrou(tmp_path)


# --------------------------------------------------------------------------- #
# ETag que parece "<mtime>-<tamanho>" mas não é
# --------------------------------------------------------------------------- #


def test_etag_hexadecimal_de_apache_e_nginx_nao_e_tamanho():
    # INEP: size_bytes 23417192 == 0x1655168; a regex antiga lia o mtime como tamanho
    assert etag_implied_size('"1655168-6117274930500"') is None
    assert etag_implied_size('"63885134-1543682"') is None  # nginx (hex)
    assert etag_implied_size('"1793725707.93-55520058"') == 55520058
    assert etag_implied_size('W/"1793725707.93-55520058"') == 55520058
    assert etag_implied_size('"1793725707-55520058"') is None  # sem fração: ambíguo


def test_sidecar_de_etag_apache_hexadecimal_continua_casando():
    etag = '"1655168-6117274930500"'
    kw = dict(remote_size=None, remote_modified=None, remote_etag=etag)
    assert manifest_matches_remote(_manifest(23417192, etag), **kw)
    # nem com o tamanho do Content-Length ele deixa de casar
    assert manifest_matches_remote(
        _manifest(23417192, etag), **{**kw, "remote_size": 23417192}
    )


def test_etag_apache_hexadecimal_nao_vira_tamanho_no_download(servidor, tmp_path):
    fonte, url = servidor
    fonte.etag = '"1655168-6117274930500"'
    assert _dl(url, tmp_path / "f.csv").read_bytes() == FULL


# --------------------------------------------------------------------------- #
# Validação do 206 da retomada (Content-Range) e validadores do manifesto
# --------------------------------------------------------------------------- #


def _retomada(fonte: Fonte) -> None:
    fonte.etag = '"v1"'
    fonte.cut = 30000
    fonte.end = "abrupto"
    fonte.cut_first_only = True
    fonte.honor_range = True
    fonte.content_range = True


@pytest.mark.parametrize("is_async", [False, True])
def test_retomada_feliz_com_content_range_continua_retomando(
    servidor, tmp_path, is_async
):
    fonte, url = servidor
    _retomada(fonte)
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, chunk_size=4096)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None, "bytes=28672-"]


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize(
    "defeito", ["inicio-errado", "total-diferente", "sem-content-range", "malformado"]
)
def test_206_invalido_descarta_o_parcial_e_recomeca(
    servidor, tmp_path, is_async, defeito
):
    """206 que não continua o parcial (início errado, total outro, sem ou com
    ``Content-Range`` malformado) é descartado: o arquivo final é inteiro, sem
    bytes duplicados, e a recuperação conta como tentativa."""
    fonte, url = servidor
    _retomada(fonte)
    if defeito == "total-diferente":
        # o total do começo do arquivo vem do ETag de tamanho
        fonte.etag = f'"1793725707.93-{TOTAL}"'
    fonte.defeito_206 = defeito
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, attempts=3, chunk_size=4096)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None, "bytes=28672-", None]
    manifest = DownloadManifest.read_json(tmp_path / "f.csv.manifest.json")
    assert manifest.size_bytes == TOTAL


@pytest.mark.parametrize("is_async", [False, True])
def test_206_que_nao_repete_o_etag_mantem_o_do_parcial_no_manifesto(
    servidor, tmp_path, is_async
):
    fonte, url = servidor
    _retomada(fonte)
    fonte.last_modified = LM1
    fonte.defeito_206 = "sem-validadores"
    path = _dl(url, tmp_path / "f.csv", is_async=is_async, chunk_size=4096)
    assert path.read_bytes() == FULL
    assert fonte.gets == [None, "bytes=28672-"]
    meta = DownloadManifest.read_json(tmp_path / "f.csv.manifest.json").source_meta
    assert meta is not None
    assert meta.etag == '"v1"'
    assert meta.last_modified is not None
