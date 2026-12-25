"""Defeitos do ``download_with_manifest`` achados na divisão e agora corrigidos.

Cada teste descreve o comportamento CERTO. Os cenários do dourado
(``test_http_download_caracterizacao.py``) fixam o resultado completo; aqui estão
as afirmações diretas, nas versões síncrona e assíncrona.
"""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os
import time
from collections.abc import Callable
from pathlib import Path

import httpx2
import pytest

from quantilica.core.exceptions import StorageError
from quantilica.core.http import (
    AsyncHttpClient,
    HostPolicy,
    HttpClient,
    HttpStatusError,
    IncompleteDownloadError,
)
from quantilica.core.ratelimit import CircuitOpenError
from quantilica.core.retry import RetryError

URL = "https://srv.test/dados/dados.csv"
PIECE = 128
CORPO = b"a;b\n" + b"".join(b"%d;%d\n" % (i, i * i) for i in range(1, 200))
ETAG = '"abc123"'
LM = "Wed, 21 Oct 2026 07:28:00 GMT"
CORTE = 900


class _Corpo(httpx2.SyncByteStream, httpx2.AsyncByteStream):
    """Corpo em pedaços que pode terminar em erro (síncrono e assíncrono)."""

    def __init__(
        self, dados: bytes, erro: Callable[[], BaseException] | None = None
    ) -> None:
        self.dados = dados
        self.erro = erro

    def __iter__(self):
        for i in range(0, len(self.dados), PIECE):
            yield self.dados[i : i + PIECE]
        if self.erro is not None:
            raise self.erro()

    async def __aiter__(self):
        for i in range(0, len(self.dados), PIECE):
            yield self.dados[i : i + PIECE]
        if self.erro is not None:
            raise self.erro()


def _get(
    corpo: bytes = CORPO,
    *,
    cut: int | None = None,
    erro: Callable[[], BaseException] | None = None,
    extra: dict[str, str] | None = None,
    antes: Callable[[], None] | None = None,
    validators: bool = True,
) -> Callable[[httpx2.Request], httpx2.Response]:
    """GET que honra ``Range`` e entrega ``corpo`` (cortado em ``cut``, e ``erro``)."""

    def handler(req: httpx2.Request) -> httpx2.Response:
        if antes is not None:
            antes()
        h = {"Content-Type": "text/csv", **(extra or {})}
        if validators:
            h.update({"ETag": ETAG, "Last-Modified": LM})
        inicio, status = 0, 200
        rng = req.headers.get("Range")
        if rng:
            inicio = int(rng.removeprefix("bytes=").rstrip("-"))
            status = 206
            h["Content-Range"] = f"bytes {inicio}-{len(corpo) - 1}/{len(corpo)}"
        parte = corpo[inicio:]
        h["Content-Length"] = str(len(parte))
        enviado = parte if cut is None else parte[:cut]
        return httpx2.Response(status, headers=h, stream=_Corpo(enviado, erro))

    return handler


class _Servidor:
    """HEAD por um comportamento; o n-ésimo GET pelo n-ésimo (o último repete)."""

    def __init__(self, gets, head=None) -> None:
        self.gets = list(gets)
        self.head = head
        self.pedidos: list[httpx2.Request] = []

    @property
    def n_gets(self) -> int:
        return sum(1 for r in self.pedidos if r.method == "GET")

    @property
    def n_heads(self) -> int:
        return sum(1 for r in self.pedidos if r.method == "HEAD")

    def __call__(self, req: httpx2.Request) -> httpx2.Response:
        self.pedidos.append(req)
        if req.method == "HEAD":
            if self.head is None:
                return httpx2.Response(200)
            return self.head(req)
        i = sum(1 for r in self.pedidos if r.method == "GET") - 1
        return self.gets[min(i, len(self.gets) - 1)](req)


def _resp(status: int, **headers: str):
    return lambda req: httpx2.Response(status, headers=headers)


def _levanta(fabrica: Callable[[], BaseException]):
    def handler(req: httpx2.Request) -> httpx2.Response:
        raise fabrica()

    return handler


@pytest.fixture
def pausas(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Troca as pausas (síncronas e assíncronas) por um registro, sem dormir."""
    registro: list[float] = []
    monkeypatch.setattr(time, "sleep", registro.append)

    async def dorme(segundos: float) -> None:
        registro.append(segundos)

    monkeypatch.setattr(asyncio, "sleep", dorme)
    return registro


def _kw() -> dict:
    return {
        "source_id": "fonte",
        "dataset_id": "conjunto",
        "producer": "teste",
        "chunk_size": PIECE,
    }


def _baixa(srv: _Servidor, tmp_path: Path, *, usa_async: bool, **opcoes):
    """Roda o download (versão síncrona ou assíncrona) e devolve o caminho."""
    alvo = tmp_path / "dados.csv"
    kw = {**_kw(), **opcoes.pop("kwargs", {})}
    base = {
        "transport": httpx2.MockTransport(srv),
        "attempts": 3,
        "retry_base_delay": 0.0 if usa_async else 1.0,
        **opcoes,
    }
    if usa_async:
        client = AsyncHttpClient(**base)
        return asyncio.run(client.download_with_manifest(URL, alvo, **kw))
    return HttpClient(**base, jitter=0.0).download_with_manifest(URL, alvo, **kw)


def _sidecar(alvo: Path) -> dict:
    return json.loads(
        alvo.with_name(alvo.name + ".manifest.json").read_text(encoding="utf-8")
    )


ASYNC = pytest.mark.parametrize("usa_async", [False, True], ids=["sync", "async"])


# ---- 1. HEAD que falha não aborta o download --------------------------------


@ASYNC
@pytest.mark.parametrize(
    "head",
    [
        _resp(503),
        _levanta(lambda: httpx2.ReadTimeout("lento")),
        _levanta(lambda: httpx2.RemoteProtocolError("fechou sem resposta")),
        _resp(503, **{"Retry-After": "86400"}),
    ],
    ids=["503", "tempo-de-leitura", "protocolo", "503-retry-after-acima-do-teto"],
)
def test_head_transitorio_esgotado_segue_para_o_get(
    tmp_path: Path, pausas, usa_async: bool, head
) -> None:
    srv = _Servidor([_get()], head=head)
    alvo = _baixa(srv, tmp_path, usa_async=usa_async)
    assert alvo.read_bytes() == CORPO
    assert srv.n_gets == 1
    assert _sidecar(alvo)["sha256"] == hashlib.sha256(CORPO).hexdigest()


# ---- 1b. HEAD que não conecta em nenhuma tentativa: fonte fora, sem GET -----


def _arquivos(raiz: Path) -> dict[str, tuple[bytes, int]]:
    return {
        p.name: (p.read_bytes(), p.stat().st_mtime_ns)
        for p in sorted(raiz.iterdir())
        if p.is_file()
    }


@ASYNC
@pytest.mark.parametrize(
    "erro",
    [
        lambda: httpx2.ConnectError("sem rota"),
        lambda: httpx2.ConnectTimeout("sem resposta ao SYN"),
    ],
    ids=["connect-error", "connect-timeout"],
)
def test_head_que_nunca_conecta_nao_tenta_o_get(
    tmp_path: Path, pausas, usa_async: bool, erro
) -> None:
    srv = _Servidor([_get()], head=_levanta(erro))
    with pytest.raises(RetryError, match="did not accept a connection") as info:
        _baixa(srv, tmp_path, usa_async=usa_async)
    assert srv.n_gets == 0
    assert srv.n_heads == 3
    assert info.value.attempts == 3
    assert len(info.value.errors) == 3
    assert isinstance(info.value.__cause__, RetryError)
    assert isinstance(
        info.value.__cause__.__cause__, httpx2.ConnectError | httpx2.ConnectTimeout
    )
    assert list(tmp_path.iterdir()) == []  # nem temporário, nem sidecar


@ASYNC
def test_head_que_nunca_conecta_com_force_tambem_nao_tenta_o_get(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    srv = _Servidor([_get()], head=_levanta(lambda: httpx2.ConnectError("x")))
    with pytest.raises(RetryError, match="did not accept a connection"):
        _baixa(srv, tmp_path, usa_async=usa_async, kwargs={"force": True})
    assert srv.n_gets == 0


@ASYNC
def test_head_que_nao_conecta_so_na_ultima_tentativa_ainda_segue_para_o_get(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    """Uma tentativa que conectou (e levou 503) prova que a fonte existe."""
    respostas = iter(
        [
            lambda: httpx2.Response(503),
            lambda: (_ for _ in ()).throw(httpx2.ConnectError("caiu")),
            lambda: (_ for _ in ()).throw(httpx2.ConnectError("caiu")),
        ]
    )

    def head(req: httpx2.Request) -> httpx2.Response:
        return next(respostas)()

    srv = _Servidor([_get()], head=head)
    alvo = _baixa(srv, tmp_path, usa_async=usa_async)
    assert alvo.read_bytes() == CORPO
    assert srv.n_gets == 1


@ASYNC
def test_head_que_nao_conecta_com_arquivo_local_valido_falha_sem_tocar_nele(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    ok = _Servidor([_get()])
    alvo = _baixa(ok, tmp_path, usa_async=usa_async)
    antes = _arquivos(tmp_path)
    assert set(antes) == {"dados.csv", "dados.csv.manifest.json"}

    fora = _Servidor(
        [_get(b"outro;corpo\n")], head=_levanta(lambda: httpx2.ConnectError("x"))
    )
    with pytest.raises(RetryError, match="did not accept a connection"):
        _baixa(fora, tmp_path, usa_async=usa_async)
    assert fora.n_gets == 0
    assert _arquivos(tmp_path) == antes
    assert alvo.read_bytes() == CORPO


@ASYNC
def test_head_que_nao_conecta_preserva_o_parcial_que_ja_existe(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    parcial = tmp_path / "dados.csv.part"
    parcial.write_bytes(CORPO[:100])
    antes = _arquivos(tmp_path)
    srv = _Servidor([_get()], head=_levanta(lambda: httpx2.ConnectError("x")))
    with pytest.raises(RetryError, match="did not accept a connection"):
        _baixa(srv, tmp_path, usa_async=usa_async)
    assert _arquivos(tmp_path) == antes


def test_head_com_disjuntor_aberto_nao_tenta_o_get(tmp_path: Path) -> None:
    """Com o disjuntor aberto o próprio GET seria recusado: o erro sobe igual."""
    host = "srv.test"
    srv = _Servidor([_resp(405)], head=_resp(405))
    client = HttpClient(
        transport=httpx2.MockTransport(srv),
        host_policies={host: HostPolicy(min_interval=0.0, breaker_threshold=1)},
        attempts=3,
        jitter=0.0,
    )
    with pytest.raises(HttpStatusError):
        client.get(URL)  # um 405 abre o disjuntor (breaker_threshold=1)
    pedidos = len(srv.pedidos)
    with pytest.raises(CircuitOpenError):
        client.download_with_manifest(URL, tmp_path / "dados.csv", **_kw())
    assert len(srv.pedidos) == pedidos  # nenhum HEAD nem GET saiu
    assert list(tmp_path.iterdir()) == []


@ASYNC
def test_head_transitorio_e_get_tambem_falha_vale_o_erro_do_get(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    srv = _Servidor([_resp(503)], head=_resp(503))
    with pytest.raises(RetryError, match="failed after 3 attempt") as info:
        _baixa(srv, tmp_path, usa_async=usa_async)
    assert srv.n_gets == 3
    assert info.value.attempts == 3


@ASYNC
@pytest.mark.parametrize("status", [404, 403, 410])
def test_head_4xx_definitivo_continua_seguindo_para_o_get(
    tmp_path: Path, pausas, usa_async: bool, status: int
) -> None:
    srv = _Servidor([_get()], head=_resp(status))
    alvo = _baixa(srv, tmp_path, usa_async=usa_async)
    assert alvo.read_bytes() == CORPO
    assert srv.n_heads <= 2  # 403 ainda tenta o GET de sondagem do head_or_get


# ---- 2. Content-Encoding: o Content-Length não é comparável -----------------


def _gz(corpo: bytes = CORPO, **headers: str):
    comprimido = gzip.compress(corpo)

    def handler(req: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200,
            headers={
                "Content-Encoding": "gzip",
                "Content-Length": str(len(comprimido)),
                **headers,
            },
            content=comprimido,
        )

    return handler


@ASYNC
def test_gzip_com_content_length_comprimido_baixa_o_corpo_decodificado(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    srv = _Servidor([_gz()])
    alvo = _baixa(srv, tmp_path, usa_async=usa_async)
    assert alvo.read_bytes() == CORPO
    meta = _sidecar(alvo)
    assert meta["size_bytes"] == len(CORPO) == alvo.stat().st_size
    assert meta["sha256"] == hashlib.sha256(CORPO).hexdigest()
    assert srv.n_gets == 1


def test_gzip_com_content_length_nao_grava_o_tamanho_comprimido_no_sidecar(
    tmp_path: Path, pausas
) -> None:
    alvo = _baixa(_Servidor([_gz()]), tmp_path, usa_async=False)
    assert _sidecar(alvo).get("source_meta", {}).get("content_length") is None


@ASYNC
def test_gzip_com_content_length_ainda_confere_o_expected_size(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    srv = _Servidor([_gz()])
    with pytest.raises(IncompleteDownloadError) as info:
        _baixa(
            srv,
            tmp_path,
            usa_async=usa_async,
            kwargs={"expected_size": len(CORPO) + 10},
        )
    assert info.value.source == "catalog"
    assert not (tmp_path / "dados.csv").exists()


@ASYNC
def test_gzip_com_content_length_e_expected_size_certo_passa(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    alvo = _baixa(
        _Servidor([_gz()]),
        tmp_path,
        usa_async=usa_async,
        kwargs={"expected_size": len(CORPO)},
    )
    assert alvo.read_bytes() == CORPO


def test_corpo_vazio_gzip_continua_recusado(tmp_path: Path, pausas) -> None:
    srv = _Servidor([_gz(b"")])
    with pytest.raises(Exception, match="empty|Empty|vazi"):
        _baixa(srv, tmp_path, usa_async=False)


@ASYNC
def test_gzip_interrompido_nao_retoma_com_range_recomeca_do_zero(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    comprimido = gzip.compress(CORPO)
    cabecalhos = {
        "Content-Encoding": "gzip",
        "Content-Length": str(len(comprimido)),
        "ETag": ETAG,
        "Last-Modified": LM,
    }

    def corta(req: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(
            200,
            headers=cabecalhos,
            stream=_Corpo(
                comprimido[: len(comprimido) // 2], lambda: httpx2.ReadError("rst")
            ),
        )

    def inteiro(req: httpx2.Request) -> httpx2.Response:
        assert "Range" not in req.headers, "Range sobre corpo codificado"
        return httpx2.Response(200, headers=cabecalhos, content=comprimido)

    srv = _Servidor([corta, inteiro])
    alvo = _baixa(srv, tmp_path, usa_async=usa_async)
    assert alvo.read_bytes() == CORPO
    assert [r.headers.get("Range") for r in srv.pedidos if r.method == "GET"] == [
        None,
        None,
    ]
    assert _sidecar(alvo)["size_bytes"] == len(CORPO)


# ---- 3. Erro de leitura no meio do corpo é repetido -------------------------


@ASYNC
@pytest.mark.parametrize(
    "erro",
    [
        lambda: ConnectionResetError(104, "reset by peer"),
        lambda: TimeoutError("lento"),
        lambda: OSError(5, "erro de E/S de rede"),
    ],
    ids=["reset", "timeout", "oserror"],
)
def test_erro_de_leitura_no_meio_do_corpo_e_repetido_com_range(
    tmp_path: Path, pausas, usa_async: bool, erro
) -> None:
    srv = _Servidor([_get(cut=300, erro=erro), _get()])
    alvo = _baixa(srv, tmp_path, usa_async=usa_async)
    assert alvo.read_bytes() == CORPO
    gets = [r for r in srv.pedidos if r.method == "GET"]
    assert len(gets) == 2
    # O iter_bytes entrega pedaços de chunk_size: os 44 bytes que sobram
    # do corte em 300 ficam no buffer quando a leitura falha.
    assert gets[1].headers["Range"] == "bytes=256-"


@ASYNC
def test_erro_de_leitura_sem_fim_esgota_as_tentativas_e_o_prazo_continua_valendo(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    srv = _Servidor(
        [_get(cut=300, erro=lambda: ConnectionResetError(104, "x"), validators=False)]
    )
    with pytest.raises(RetryError, match="failed after 3 attempt"):
        _baixa(srv, tmp_path, usa_async=usa_async)
    assert srv.n_gets == 3
    assert list((tmp_path).glob(".dados.csv.*.tmp")) == []


@ASYNC
def test_erro_de_escrita_em_disco_continua_storage_error_sem_repetir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pausas, usa_async: bool
) -> None:
    def falha(fd: int) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", falha)
    srv = _Servidor([_get(), _get()])
    with pytest.raises(StorageError, match="Could not stream"):
        _baixa(srv, tmp_path, usa_async=usa_async)
    assert srv.n_gets == 1


# ---- 4. Parcial que some ou muda durante a retomada -------------------------


def _apaga_tmp(pasta: Path):
    def antes() -> None:
        for p in pasta.glob(".dados.csv.*.tmp"):
            p.unlink()

    return antes


def _cresce_tmp(pasta: Path):
    def antes() -> None:
        for p in pasta.glob(".dados.csv.*.tmp"):
            with open(p, "ab") as fh:
                fh.write(b"X")

    return antes


@ASYNC
@pytest.mark.parametrize("estrago", [_apaga_tmp, _cresce_tmp], ids=["sumiu", "mudou"])
def test_parcial_que_some_ou_muda_recomeca_do_zero(
    tmp_path: Path, pausas, usa_async: bool, estrago
) -> None:
    def reset() -> BaseException:
        return httpx2.RemoteProtocolError("peer closed connection")

    srv = _Servidor(
        [
            _get(cut=CORTE, erro=reset),
            _get(antes=estrago(tmp_path)),
            _get(),
        ]
    )
    alvo = _baixa(srv, tmp_path, usa_async=usa_async)
    assert alvo.read_bytes() == CORPO
    meta = _sidecar(alvo)
    assert meta["size_bytes"] == len(CORPO)
    assert meta["sha256"] == hashlib.sha256(CORPO).hexdigest()
    gets = [r for r in srv.pedidos if r.method == "GET"]
    assert [g.headers.get("Range") for g in gets] == [
        None,
        "bytes=896-",
        None,
    ]  # 900 menos os 4 bytes do buffer


@ASYNC
def test_parcial_que_some_sem_tentativas_sobrando_esgota(
    tmp_path: Path, pausas, usa_async: bool
) -> None:
    srv = _Servidor(
        [
            _get(cut=CORTE, erro=lambda: httpx2.RemoteProtocolError("rst")),
            _get(antes=_apaga_tmp(tmp_path)),
        ]
    )
    with pytest.raises(Exception) as info:
        _baixa(srv, tmp_path, usa_async=usa_async, attempts=1)
    assert isinstance(info.value, (RetryError, IncompleteDownloadError))
    assert list(tmp_path.glob(".dados.csv.*.tmp")) == []
    assert not (tmp_path / "dados.csv").exists()


# ---- 5. Retry-After do GET do download --------------------------------------


def test_get_503_com_retry_after_espera_o_que_o_servidor_pediu(
    tmp_path: Path, pausas
) -> None:
    srv = _Servidor([_resp(503, **{"Retry-After": "7"}), _get()])
    alvo = _baixa(srv, tmp_path, usa_async=False)
    assert alvo.read_bytes() == CORPO
    assert pausas == [7.0]


def test_get_429_com_retry_after_espera_o_que_o_servidor_pediu(
    tmp_path: Path, pausas
) -> None:
    srv = _Servidor([_resp(429, **{"Retry-After": "12"}), _get()])
    _baixa(srv, tmp_path, usa_async=False)
    assert pausas == [12.0]


def test_get_com_retry_after_acima_do_teto_falha_sem_dormir(
    tmp_path: Path, pausas
) -> None:
    srv = _Servidor([_resp(503, **{"Retry-After": "86400"}), _get()])
    with pytest.raises(RetryError, match="Retry-After") as info:
        _baixa(srv, tmp_path, usa_async=False)
    assert "86400s" in str(info.value)
    assert pausas == []
    assert srv.n_gets == 1


def test_get_com_retry_after_acima_do_teto_mas_teto_desligado_espera(
    tmp_path: Path, pausas
) -> None:
    srv = _Servidor([_resp(503, **{"Retry-After": "86400"}), _get()])
    _baixa(srv, tmp_path, usa_async=False, retry_after_max=None)
    assert pausas == [86_400.0]


def test_get_com_retry_after_no_limite_do_teto_espera(tmp_path: Path, pausas) -> None:
    srv = _Servidor([_resp(503, **{"Retry-After": "900"}), _get()])
    _baixa(srv, tmp_path, usa_async=False)
    assert pausas == [900.0]


def test_get_com_retry_after_na_ultima_tentativa_nao_e_conferido(
    tmp_path: Path, pausas
) -> None:
    """Como no cliente: o pedido que esgota as tentativas não dorme nem confere."""
    srv = _Servidor([_resp(503, **{"Retry-After": "86400"})])
    with pytest.raises(RetryError, match="failed after 1 attempt"):
        _baixa(srv, tmp_path, usa_async=False, attempts=1)
    assert pausas == []


def test_get_sem_retry_after_ou_com_valor_invalido_usa_a_pausa_exponencial(
    tmp_path: Path, pausas
) -> None:
    srv = _Servidor(
        [_resp(503), _resp(503, **{"Retry-After": "logo"}), _get()],
    )
    _baixa(srv, tmp_path, usa_async=False)
    assert pausas == [1.0, 2.0]
