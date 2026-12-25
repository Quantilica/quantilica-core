"""Caracterização de ``HttpClient.download_with_manifest`` e teste dourado.

Rede de segurança da divisão da função em etapas: cada cenário monta um servidor
de mentira (``httpx2.MockTransport``), roda o download e registra o estado
COMPLETO que ficou: valor de retorno ou exceção (tipo, mensagem, causa), a
sequência de requisições vistas pelo transporte (método, URL e cabeçalhos
relevantes), as pausas pedidas, as mensagens do log, as chamadas de ``progress``,
e a árvore de arquivos (nomes, tamanhos, sha256, mtime) com o conteúdo de cada
sidecar. O resultado é comparado com ``fixtures/http_download_dourado.json``.

O que está gravado é o comportamento ATUAL, inclusive o estranho (veja os
cenários ``defeito_*`` e ``estranho_*``): este arquivo não conserta nada. Para
regravar o dourado de propósito: ``QUANTILICA_REGERAR_DOURADO=1 pytest <este arquivo>``.

Os carimbos de hora (``fetched_at``, ``verified_at``) são normalizados para o
formato (``<ISO-UTC>``); o relógio monotônico e o ``sleep`` são de mentira (as
pausas só avançam o relógio), de modo que nada depende de tempo real.
"""

from __future__ import annotations

import asyncio
import dataclasses
import datetime as dt
import email.utils
import gzip
import hashlib
import inspect
import io
import json
import logging
import os
import pathlib
import re
import shutil
import time
import zipfile
from collections import namedtuple
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx2
import pytest

from quantilica.core import retry as retry_mod
from quantilica.core.http import AsyncHttpClient, HostPolicy, HttpClient
from quantilica.core.manifests import (
    DownloadManifest,
    SourceMetadata,
    write_manifest_sidecar,
)

DOURADO = Path(__file__).parent / "fixtures" / "http_download_dourado.json"
REGERAR = os.environ.get("QUANTILICA_REGERAR_DOURADO") == "1"

PIECE = 128
HOST = "srv.test"
URL = f"https://{HOST}/dados/dados.csv"
CORPO = b"a;b\n" + b"".join(b"%d;%d\n" % (i, i * i) for i in range(1, 200))
CORPO2 = b"a;b\n" + b"".join(b"%d;%d\n" % (i, i * i * 3) for i in range(1, 200))
CORTE = 900
ETAG = '"abc123"'
LM = "Wed, 21 Oct 2026 07:28:00 GMT"
LM_EPOCH = email.utils.parsedate_to_datetime(LM).timestamp()
DATE = "Wed, 21 Oct 2026 09:00:00 GMT"
MTIME_ANTIGO = int(LM_EPOCH) - 50_000
MTIME_NOVO = int(LM_EPOCH) + 50_000
SHA = hashlib.sha256(CORPO).hexdigest()


# --------------------------------------------------------------------------
# Servidor de mentira
# --------------------------------------------------------------------------


class Ctx:
    """Estado compartilhado de um cenário: relógio, pasta e contadores."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.now = 1000.0
        self.gets = 0
        self.heads = 0


class Corpo(httpx2.SyncByteStream, httpx2.AsyncByteStream):
    """Corpo em pedaços, que pode avançar o relógio e terminar em erro.

    Serve aos dois clientes: ``__iter__`` ao síncrono e ``__aiter__`` ao assíncrono.
    """

    def __init__(
        self,
        dados: bytes,
        *,
        ctx: Ctx | None = None,
        tick: float = 0.0,
        erro: Callable[[], BaseException] | None = None,
    ) -> None:
        self.dados = dados
        self.ctx = ctx
        self.tick = tick
        self.erro = erro

    def __iter__(self):
        for i in range(0, len(self.dados), PIECE):
            if self.ctx is not None and self.tick:
                self.ctx.now += self.tick
            yield self.dados[i : i + PIECE]
        if self.erro is not None:
            raise self.erro()

    async def __aiter__(self):
        for pedaco in self:
            yield pedaco


Comportamento = Callable[[httpx2.Request, Ctx], httpx2.Response]


def cabecalhos_cheios(corpo: bytes = CORPO, **extra: str) -> dict[str, str]:
    return {
        "Content-Length": str(len(corpo)),
        "ETag": ETAG,
        "Last-Modified": LM,
        "Content-Type": "text/csv",
        "Date": DATE,
        **extra,
    }


def head_cheio(corpo: bytes = CORPO, **extra: str) -> Comportamento:
    def comportamento(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        return httpx2.Response(200, headers=cabecalhos_cheios(corpo, **extra))

    return comportamento


def head_nu() -> Comportamento:
    return lambda req, ctx: httpx2.Response(200)


def head_status(status: int, **headers: str) -> Comportamento:
    return lambda req, ctx: httpx2.Response(status, headers=headers)


def entrega(  # noqa: PLR0913
    corpo: bytes = CORPO,
    *,
    cut: int | None = None,
    erro: Callable[[], BaseException] | None = None,
    tick: float = 0.0,
    cl: bool = True,
    honra: bool = True,
    validators: bool = True,
    ctype: str | None = "text/csv",
    extra: dict[str, str] | None = None,
    antes: Callable[[Ctx], None] | None = None,
) -> Comportamento:
    """GET que entrega ``corpo`` (cortado em ``cut``, depois ``erro``)."""

    def comportamento(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        if antes is not None:
            antes(ctx)
        h: dict[str, str] = {}
        if validators:
            h["ETag"] = ETAG
            h["Last-Modified"] = LM
        if ctype:
            h["Content-Type"] = ctype
        h["Date"] = DATE
        h.update(extra or {})
        rng = req.headers.get("Range")
        inicio, status = 0, 200
        if rng and honra:
            inicio = int(rng.removeprefix("bytes=").rstrip("-"))
            if inicio >= len(corpo):
                return httpx2.Response(
                    416, headers={"Content-Range": f"bytes */{len(corpo)}"}
                )
            status = 206
            h["Content-Range"] = f"bytes {inicio}-{len(corpo) - 1}/{len(corpo)}"
        parte = corpo[inicio:]
        if cl:
            h["Content-Length"] = str(len(parte))
        else:
            h["Transfer-Encoding"] = "chunked"
        enviado = parte if cut is None else parte[:cut]
        return httpx2.Response(
            status, headers=h, stream=Corpo(enviado, ctx=ctx, tick=tick, erro=erro)
        )

    return comportamento


def resposta(status: int, **headers: str) -> Comportamento:
    return lambda req, ctx: httpx2.Response(status, headers=headers)


def levanta(fabrica: Callable[[], BaseException]) -> Comportamento:
    def comportamento(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        raise fabrica()

    return comportamento


class Servidor:
    """HEAD por um comportamento; o n-ésimo GET pelo n-ésimo (o último repete)."""

    def __init__(self, gets: list[Comportamento], head: Comportamento | None = None):
        self.gets = gets
        self.head = head if head is not None else head_cheio()

    def __call__(self, req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        if req.method == "HEAD":
            ctx.heads += 1
            return self.head(req, ctx)
        i = ctx.gets
        ctx.gets += 1
        return self.gets[min(i, len(self.gets) - 1)](req, ctx)


def servidor(*gets: Comportamento, head: Comportamento | None = None) -> Servidor:
    return Servidor(list(gets), head)


def reset_conn() -> BaseException:
    return httpx2.RemoteProtocolError("peer closed connection without response")


# --------------------------------------------------------------------------
# Sementes em disco
# --------------------------------------------------------------------------


def semear(  # noqa: PLR0913
    root: Path,
    nome: str,
    conteudo: bytes = CORPO,
    *,
    url: str = URL,
    dado: bool = True,
    sidecar: bool = True,
    mtime: int = MTIME_ANTIGO,
    etag: str | None = None,
    last_modified: str | None = None,
    sha: str | None = None,
    size: int | None = None,
    fetched: str = "2026-11-01T00:00:00Z",
    verified: str | None = None,
    requested: str | None = None,
) -> Path:
    """Grava um arquivo e/ou o sidecar dele, como a biblioteca grava."""
    path = root / nome
    if dado:
        path.write_bytes(conteudo)
        os.utime(path, (mtime, mtime))
    if sidecar:
        manifest = DownloadManifest.from_digest(
            source_id="fonte",
            dataset_id="conjunto",
            url=url,
            sha256=sha or hashlib.sha256(conteudo).hexdigest(),
            size_bytes=len(conteudo) if size is None else size,
            path=str(path.absolute()),
            producer="semente",
        )
        manifest = dataclasses.replace(manifest, fetched_at=fetched)
        if etag or last_modified or requested:
            manifest = dataclasses.replace(
                manifest,
                source_meta=SourceMetadata(
                    etag=etag, last_modified=last_modified, requested_url=requested
                ),
            )
        sc = write_manifest_sidecar(path, manifest)
        if verified:
            payload = json.loads(sc.read_text(encoding="utf-8"))
            payload["verified_at"] = verified
            sc.write_text(json.dumps(payload, indent=2, sort_keys=True), "utf-8")
        os.utime(sc, (mtime, mtime))
    return path


# --------------------------------------------------------------------------
# Cenários
# --------------------------------------------------------------------------


@dataclass
class Spec:
    handler: Callable[[httpx2.Request, Ctx], httpx2.Response]
    target: str = "dados.csv"
    url: str = URL
    kwargs: dict[str, Any] = field(default_factory=dict)
    client: dict[str, Any] = field(default_factory=dict)
    seed: Callable[[Ctx], None] | None = None
    patches: Callable[[pytest.MonkeyPatch, Ctx], None] | None = None
    persistente: bool = False
    com_progress: bool = False
    alvo_str: bool = False


CENARIOS: dict[str, Callable[[], Spec]] = {}


def cenario(f: Callable[[], Spec]) -> Callable[[], Spec]:
    CENARIOS[f.__name__] = f
    return f


# ---- arquivo novo -----------------------------------------------------------


@cenario
def novo_completo() -> Spec:
    return Spec(servidor(entrega()))


@cenario
def novo_sem_nenhum_cabecalho() -> Spec:
    return Spec(
        servidor(
            entrega(cl=False, validators=False, ctype=None, extra={}), head=head_nu()
        )
    )


@cenario
def novo_chunked_sem_content_length() -> Spec:
    return Spec(servidor(entrega(cl=False)))


@cenario
def novo_com_progress_e_chunk_pequeno() -> Spec:
    return Spec(servidor(entrega()), kwargs={"chunk_size": 64}, com_progress=True)


@cenario
def novo_com_progress_sem_content_length() -> Spec:
    return Spec(servidor(entrega(cl=False)), com_progress=True)


@cenario
def novo_diretorios_criados() -> Spec:
    return Spec(servidor(entrega()), target="a/b/c/dados.csv")


@cenario
def novo_alvo_como_str() -> Spec:
    return Spec(servidor(entrega()), alvo_str=True)


@cenario
def novo_params_e_headers() -> Spec:
    return Spec(
        servidor(entrega()),
        kwargs={"params": {"ano": "2026", "uf": "SP"}, "headers": {"X-Teste": "1"}},
    )


@cenario
def novo_cliente_persistente() -> Spec:
    return Spec(servidor(entrega()), persistente=True)


@cenario
def novo_head_405_cai_para_get() -> Spec:
    return Spec(servidor(entrega(), head=head_status(405)))


@cenario
def novo_head_404_segue_para_o_get() -> Spec:
    return Spec(servidor(entrega(), head=head_status(404)))


@cenario
def novo_head_503_esgota_e_segue_para_o_get() -> Spec:
    """O HEAD que dá 503 em todas as tentativas é "sem informação": o GET baixa."""
    return Spec(servidor(entrega(), head=head_status(503)))


@cenario
def novo_head_503_com_retry_after_depois_ok() -> Spec:
    estado = {"n": 0}

    def head(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        estado["n"] += 1
        if estado["n"] == 1:
            return httpx2.Response(503, headers={"Retry-After": "7"})
        return httpx2.Response(200, headers=cabecalhos_cheios())

    return Spec(servidor(entrega(), head=head))


@cenario
def novo_head_erro_de_conexao_esgota_e_aborta_sem_get() -> Spec:
    """O HEAD não conectou em nenhuma tentativa: a fonte está fora, sem GET."""
    return Spec(servidor(entrega(), head=levanta(lambda: httpx2.ConnectError("boom"))))


@cenario
def novo_todos_os_argumentos() -> Spec:
    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        kwargs={
            "params": {"ano": "2026"},
            "headers": {"X-Teste": "1"},
            "force": False,
            "check_size": True,
            "chunk_size": 64,
            "max_bytes": 10**6,
            "expect_header": lambda linha: linha.startswith(b"a;b"),
            "allow_header_only": True,
            "expected_format": "csv",
            "deduplicate_by_sha256": True,
            "source_modified": dt.datetime(2026, 12, 1, 12, 0),
            "modified_source": "catalogo",
            "expected_size": len(CORPO),
        },
        com_progress=True,
    )


@cenario
def novo_source_modified_sem_last_modified_do_servidor() -> Spec:
    return Spec(
        servidor(entrega(validators=False), head=head_nu()),
        kwargs={
            "source_modified": dt.datetime(2026, 12, 1, 12, 0),
            "modified_source": "catalogo",
        },
    )


@cenario
def novo_source_modified_perde_para_o_header() -> Spec:
    return Spec(
        servidor(entrega()),
        kwargs={
            "source_modified": dt.datetime(2026, 12, 1, 12, 0, tzinfo=dt.UTC),
            "modified_source": "catalogo",
        },
    )


@cenario
def novo_modified_source_sem_data() -> Spec:
    return Spec(
        servidor(entrega(validators=False), head=head_nu()),
        kwargs={"modified_source": "coleta"},
    )


@cenario
def novo_redirect_para_nome_final_diferente() -> Spec:
    final = f"https://{HOST}/dados/dados-novo.csv"

    def head(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        if req.url.path.endswith("dados.csv"):
            return httpx2.Response(301, headers={"Location": final})
        return httpx2.Response(200, headers=cabecalhos_cheios())

    def get(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        if req.url.path.endswith("dados.csv"):
            return httpx2.Response(302, headers={"Location": final})
        return entrega()(req, ctx)

    return Spec(servidor(get, head=head))


@cenario
def novo_orfaos_de_tmp_antigos_sao_varridos() -> Spec:
    def seed(ctx: Ctx) -> None:
        antigo = ctx.root / ".dados.csv.aaaaaaaa.tmp"
        recente = ctx.root / ".dados.csv.bbbbbbbb.tmp"
        antigo.write_bytes(b"lixo antigo")
        recente.write_bytes(b"lixo recente")
        os.utime(antigo, (MTIME_ANTIGO, MTIME_ANTIGO))

    return Spec(servidor(entrega()), seed=seed)


# ---- já está fresco: pula ---------------------------------------------------


def _existente(ctx: Ctx, mtime: int = MTIME_NOVO, **kw: Any) -> None:
    semear(ctx.root, "dados.csv", mtime=mtime, **kw)


@cenario
def fresco_pula_e_enriquece_o_sidecar() -> Spec:
    return Spec(servidor(entrega()), seed=lambda ctx: _existente(ctx))


@cenario
def fresco_sem_sidecar() -> Spec:
    return Spec(servidor(entrega()), seed=lambda ctx: _existente(ctx, sidecar=False))


@cenario
def fresco_sem_last_modified_mesmo_tamanho() -> Spec:
    return Spec(
        servidor(
            entrega(),
            head=lambda req, ctx: httpx2.Response(
                200,
                headers={
                    "Content-Length": str(len(CORPO)),
                    "ETag": ETAG,
                    "Content-Type": "text/csv",
                },
            ),
        ),
        seed=lambda ctx: _existente(ctx),
    )


@cenario
def fresco_sem_last_modified_com_fonte_do_chamador() -> Spec:
    return Spec(
        servidor(
            entrega(),
            head=lambda req, ctx: httpx2.Response(
                200, headers={"Content-Length": str(len(CORPO))}
            ),
        ),
        seed=lambda ctx: _existente(ctx),
        kwargs={
            "source_modified": dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
            "modified_source": "catalogo",
        },
    )


@cenario
def fresco_tamanho_diferente_rebaixa() -> Spec:
    return Spec(
        servidor(entrega(CORPO2), head=head_cheio(CORPO2)),
        seed=lambda ctx: _existente(ctx),
    )


@cenario
def fresco_tamanho_diferente_mas_check_size_desligado_pula() -> Spec:
    return Spec(
        servidor(entrega(CORPO2), head=head_cheio(CORPO2)),
        seed=lambda ctx: _existente(ctx),
        kwargs={"check_size": False},
    )


@cenario
def fresco_com_force_baixa_de_novo() -> Spec:
    return Spec(
        servidor(entrega()),
        seed=lambda ctx: _existente(ctx),
        kwargs={"force": True},
    )


@cenario
def fresco_com_force_e_head_falhando() -> Spec:
    return Spec(
        servidor(entrega(), head=head_status(404)),
        seed=lambda ctx: _existente(ctx),
        kwargs={"force": True},
    )


@cenario
def fresco_head_falhando_baixa_mesmo_assim() -> Spec:
    return Spec(
        servidor(entrega(), head=head_status(404)),
        seed=lambda ctx: _existente(ctx),
    )


@cenario
def fresco_remoto_mais_novo_rebaixa() -> Spec:
    return Spec(
        servidor(entrega()),
        seed=lambda ctx: _existente(ctx, mtime=MTIME_ANTIGO),
    )


@cenario
def fresco_tamanho_esperado_do_chamador_menor_que_o_catalogo() -> Spec:
    """Sem tamanho na resposta, ``expected_size`` maior que o local o torna velho."""
    return Spec(
        servidor(
            entrega(cl=False, validators=False),
            head=lambda req, ctx: httpx2.Response(
                200, headers={"Last-Modified": LM, "Transfer-Encoding": "chunked"}
            ),
        ),
        seed=lambda ctx: _existente(ctx, conteudo=CORPO[:500]),
        kwargs={"expected_size": len(CORPO)},
    )


@cenario
def fresco_tamanho_esperado_do_chamador_satisfeito() -> Spec:
    return Spec(
        servidor(
            entrega(cl=False, validators=False),
            head=lambda req, ctx: httpx2.Response(
                200, headers={"Last-Modified": LM, "Transfer-Encoding": "chunked"}
            ),
        ),
        seed=lambda ctx: _existente(ctx),
        kwargs={"expected_size": len(CORPO)},
    )


@cenario
def efemero_sidecar_sobrevive_etag_igual_pula() -> Spec:
    return Spec(
        servidor(entrega()),
        seed=lambda ctx: semear(ctx.root, "dados.csv", dado=False, etag=ETAG),
    )


@cenario
def efemero_sidecar_sobrevive_tamanho_e_data_pula() -> Spec:
    return Spec(
        servidor(entrega(), head=head_cheio(ETag="")),
        seed=lambda ctx: semear(
            ctx.root, "dados.csv", dado=False, last_modified="2026-10-21T07:28:00Z"
        ),
    )


@cenario
def efemero_sidecar_nao_bate_rebaixa() -> Spec:
    return Spec(
        servidor(entrega(CORPO2), head=head_cheio(CORPO2, ETag='"outro"')),
        seed=lambda ctx: semear(ctx.root, "dados.csv", dado=False, etag=ETAG),
    )


@cenario
def efemero_sidecar_corrompido_rebaixa() -> Spec:
    def seed(ctx: Ctx) -> None:
        (ctx.root / "dados.csv.manifest.json").write_text("{não é json", "utf-8")

    return Spec(servidor(entrega()), seed=seed)


@cenario
def efemero_sidecar_nao_e_objeto_rebaixa() -> Spec:
    def seed(ctx: Ctx) -> None:
        (ctx.root / "dados.csv.manifest.json").write_text("[1, 2, 3]", "utf-8")

    return Spec(servidor(entrega()), seed=seed)


@cenario
def efemero_force_ignora_o_sidecar() -> Spec:
    return Spec(
        servidor(entrega()),
        seed=lambda ctx: semear(ctx.root, "dados.csv", dado=False, etag=ETAG),
        kwargs={"force": True},
    )


# ---- conteúdo mudou / versões / deduplicação --------------------------------


@cenario
def mudou_mesmo_nome_sobrescreve_e_regrava_o_sidecar() -> Spec:
    return Spec(
        servidor(entrega(CORPO2), head=head_cheio(CORPO2)),
        seed=lambda ctx: _existente(ctx, mtime=MTIME_ANTIGO),
    )


@cenario
def mudou_nova_versao_com_carimbo_mantem_a_antiga() -> Spec:
    return Spec(
        servidor(entrega(CORPO2), head=head_cheio(CORPO2)),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv"),
    )


@cenario
def mesmo_conteudo_sem_dedup_cria_versao_nova() -> Spec:
    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv"),
    )


@cenario
def mesmo_conteudo_com_force_sem_dedup_sobrescreve() -> Spec:
    return Spec(
        servidor(entrega()),
        seed=lambda ctx: _existente(ctx),
        kwargs={"force": True},
    )


@cenario
def dedup_identico_ao_vigente_mantem_e_carimba() -> Spec:
    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv"),
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_identico_sincroniza_mtime_e_enriquece() -> Spec:
    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv", mtime=MTIME_NOVO),
        kwargs={
            "deduplicate_by_sha256": True,
            "source_modified": dt.datetime(2026, 12, 1, tzinfo=dt.UTC),
            "modified_source": "catalogo",
        },
    )


@cenario
def dedup_identico_com_verified_at_antigo_avanca() -> Spec:
    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(
            ctx.root, "dados@20261201.csv", verified="2026-11-05T00:00:00Z"
        ),
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_conteudo_diferente_cria_versao_nova() -> Spec:
    return Spec(
        servidor(entrega(CORPO2), head=head_cheio(CORPO2)),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv"),
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_legado_sem_carimbo_e_sem_manifesto_calcula_o_hash() -> Spec:
    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados.csv", sidecar=False),
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_alvo_sem_carimbo_nao_deduplica() -> Spec:
    return Spec(
        servidor(entrega(), head=head_status(404)),
        target="dados.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv"),
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_manifesto_do_irmao_corrompido_cria_versao_nova() -> Spec:
    def seed(ctx: Ctx) -> None:
        semear(ctx.root, "dados@20261201.csv", sidecar=False)
        (ctx.root / "dados@20261201.csv.manifest.json").write_text("{x", "utf-8")

    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=seed,
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_ignora_extensao_e_chave_diferentes() -> Spec:
    def seed(ctx: Ctx) -> None:
        semear(ctx.root, "dados@20261201.txt")
        semear(ctx.root, "outro@20261201.csv")

    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=seed,
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_com_force_ainda_deduplica() -> Spec:
    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv", mtime=MTIME_NOVO),
        kwargs={"deduplicate_by_sha256": True, "force": True},
    )


@cenario
def dedup_alvo_ja_existe_com_o_mesmo_nome() -> Spec:
    def seed(ctx: Ctx) -> None:
        semear(ctx.root, "dados@20261223.csv", CORPO2, mtime=MTIME_ANTIGO)

    return Spec(
        servidor(entrega(), head=head_status(404)),
        target="dados@20261223.csv",
        seed=seed,
        kwargs={"deduplicate_by_sha256": True},
    )


ANTIGA = f"https://{HOST}/dados/arquivo_abr_2026.csv"
FINAL = f"https://{HOST}/dados/arquivo-abr.csv"


def _fonte_renomeada() -> Servidor:
    def comportamento(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        if req.url.path.endswith("arquivo_abr_2026.csv"):
            return httpx2.Response(301, headers={"Location": FINAL})
        if req.method == "HEAD":
            return httpx2.Response(200, headers=cabecalhos_cheios())
        return entrega()(req, ctx)

    return Servidor([comportamento], head=comportamento)


@cenario
def dedup_redirecionado_carimba_o_irmao_que_descreve_a_url_final() -> Spec:
    def seed(ctx: Ctx) -> None:
        semear(ctx.root, "arquivo.csv", url=ANTIGA, requested=ANTIGA)
        semear(
            ctx.root,
            "arquivo@20261105.csv",
            dado=False,
            url=ANTIGA,
            fetched="2026-11-05T09:00:00Z",
        )
        semear(
            ctx.root,
            "arquivo@20261203.csv",
            dado=False,
            url=FINAL,
            fetched="2026-12-03T07:45:23Z",
        )
        semear(
            ctx.root,
            "arquivo@20261204.csv",
            dado=False,
            url=FINAL,
            sha=hashlib.sha256(b"outro").hexdigest(),
            fetched="2026-12-04T07:00:00Z",
        )

    return Spec(
        _fonte_renomeada(),
        target="arquivo@20261223.csv",
        url=ANTIGA,
        seed=seed,
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_redirecionado_sem_irmao_que_descreva_registra_a_url_confirmada() -> Spec:
    def seed(ctx: Ctx) -> None:
        semear(ctx.root, "arquivo.csv", url=ANTIGA, requested=ANTIGA)

    return Spec(
        _fonte_renomeada(),
        target="arquivo@20261223.csv",
        url=ANTIGA,
        seed=seed,
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def dedup_o_sidecar_mantido_ja_descreve_a_url_final_nao_grava_irmao() -> Spec:
    def seed(ctx: Ctx) -> None:
        semear(ctx.root, "arquivo.csv", url=FINAL, requested=ANTIGA)
        semear(
            ctx.root,
            "arquivo@20261203.csv",
            dado=False,
            url=FINAL,
            fetched="2026-12-03T07:45:23Z",
        )

    return Spec(
        _fonte_renomeada(),
        target="arquivo@20261223.csv",
        url=ANTIGA,
        seed=seed,
        kwargs={"deduplicate_by_sha256": True},
    )


# ---- retomada ---------------------------------------------------------------


@cenario
def retomada_206_completa_com_range_e_if_range() -> Spec:
    return Spec(
        servidor(entrega(cut=CORTE, erro=reset_conn), entrega()),
        com_progress=True,
    )


@cenario
def retomada_duas_vezes_antes_de_completar() -> Spec:
    return Spec(
        servidor(
            entrega(cut=300, erro=reset_conn),
            entrega(cut=300, erro=reset_conn),
            entrega(),
        ),
    )


@cenario
def retomada_so_com_last_modified_como_validador() -> Spec:
    forte = {"ETag": 'W/"fraco"'}
    return Spec(
        servidor(
            entrega(cut=CORTE, erro=reset_conn, extra=forte),
            entrega(extra=forte),
        ),
    )


@cenario
def retomada_sem_validador_recomeca_do_zero() -> Spec:
    return Spec(
        servidor(
            entrega(cut=CORTE, erro=reset_conn, validators=False),
            entrega(validators=False),
        ),
        com_progress=True,
    )


@cenario
def retomada_servidor_ignora_range_recomeca() -> Spec:
    return Spec(
        servidor(entrega(cut=CORTE, erro=reset_conn), entrega(honra=False)),
        com_progress=True,
    )


@cenario
def retomada_416_recomeca_do_zero() -> Spec:
    return Spec(
        servidor(
            entrega(cut=CORTE, erro=reset_conn),
            resposta(416),
            entrega(),
        ),
        com_progress=True,
    )


@cenario
def retomada_416_com_uma_so_tentativa_vira_retry_error() -> Spec:
    return Spec(
        servidor(entrega(cut=CORTE, erro=reset_conn), resposta(416)),
        client={"attempts": 1},
    )


@cenario
def retomada_416_depois_de_incompleto_guarda_o_erro_mais_informativo() -> Spec:
    cr = {"Content-Range": f"bytes 0-{len(CORPO) - 1}/{len(CORPO)}"}
    return Spec(
        servidor(
            entrega(cut=CORTE, cl=False, extra=cr),
            resposta(416),
        ),
        client={"attempts": 1},
    )


@cenario
def retomada_206_com_etag_diferente_descarta_o_parcial() -> Spec:
    return Spec(
        servidor(
            entrega(cut=CORTE, erro=reset_conn),
            entrega(extra={"ETag": '"mudou"'}),
            entrega(),
        ),
    )


@cenario
def retomada_206_sem_content_range_descarta_o_parcial() -> Spec:
    def sem_cr(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        return httpx2.Response(
            206,
            headers={"ETag": ETAG, "Content-Length": "10"},
            stream=Corpo(CORPO[CORTE : CORTE + 10]),
        )

    return Spec(servidor(entrega(cut=CORTE, erro=reset_conn), sem_cr, entrega()))


@cenario
def retomada_206_comecando_no_byte_errado_descarta_o_parcial() -> Spec:
    def errado(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        return httpx2.Response(
            206,
            headers={
                "ETag": ETAG,
                "Content-Range": f"bytes 5-{len(CORPO) - 1}/{len(CORPO)}",
                "Content-Length": str(len(CORPO) - 5),
            },
            stream=Corpo(CORPO[5:]),
        )

    return Spec(servidor(entrega(cut=CORTE, erro=reset_conn), errado, entrega()))


@cenario
def retomada_206_com_total_diferente_descarta_o_parcial() -> Spec:
    def total(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        return httpx2.Response(
            206,
            headers={
                "ETag": ETAG,
                "Content-Range": f"bytes {CORTE}-{len(CORPO) - 1}/{len(CORPO) + 7}",
                "Content-Length": str(len(CORPO) - CORTE),
            },
            stream=Corpo(CORPO[CORTE:]),
        )

    return Spec(servidor(entrega(cut=CORTE, erro=reset_conn), total, entrega()))


@cenario
def retomada_max_resumes_estourado() -> Spec:
    return Spec(
        servidor(entrega(cut=200, erro=reset_conn)),
        client={"max_resumes": 2},
    )


@cenario
def retomada_sem_progresso_consome_tentativas_com_espera_exponencial() -> Spec:
    return Spec(servidor(levanta(lambda: httpx2.ConnectError("sem rota"))))


@cenario
def retomada_sem_progresso_depois_ok() -> Spec:
    return Spec(
        servidor(
            levanta(lambda: httpx2.ConnectError("sem rota")),
            levanta(lambda: httpx2.ReadTimeout("lento")),
            entrega(),
        ),
    )


@cenario
def retomada_arquivo_parcial_sumiu_recomeca_do_zero() -> Spec:
    def apaga_tmp(ctx: Ctx) -> None:
        for p in ctx.root.glob(".dados.csv.*.tmp"):
            p.unlink()

    return Spec(
        servidor(
            entrega(cut=CORTE, erro=reset_conn),
            entrega(antes=apaga_tmp),
        ),
    )


@cenario
def retomada_arquivo_parcial_mudou_de_tamanho_recomeca_do_zero() -> Spec:
    def cresce_tmp(ctx: Ctx) -> None:
        for p in ctx.root.glob(".dados.csv.*.tmp"):
            with open(p, "ab") as fh:
                fh.write(b"X")

    return Spec(
        servidor(
            entrega(cut=CORTE, erro=reset_conn),
            entrega(antes=cresce_tmp),
        ),
    )


@cenario
def retomada_sem_content_length_com_etag_de_tamanho_completa() -> Spec:
    et = {"ETag": f'"1793725707.93-{len(CORPO)}"'}
    return Spec(
        servidor(
            entrega(cut=CORTE, cl=False, validators=False, extra=et),
            entrega(cl=False, validators=False, extra=et),
        ),
    )


@cenario
def retomada_so_etag_fraco_sem_last_modified_recomeca() -> Spec:
    fraco = {"ETag": 'W/"fraco"'}
    return Spec(
        servidor(
            entrega(cut=CORTE, erro=reset_conn, validators=False, extra=fraco),
            entrega(validators=False, extra=fraco),
        ),
    )


@cenario
def dedup_depois_de_uma_retomada_devolve_a_versao_vigente() -> Spec:
    return Spec(
        servidor(entrega(cut=CORTE, erro=reset_conn), entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv"),
        kwargs={"deduplicate_by_sha256": True},
    )


@cenario
def novo_cabecalhos_de_navegador_emulado() -> Spec:
    return Spec(servidor(entrega()), client={"emulate_browser": True})


@cenario
def novo_ritmo_do_host_pausa_entre_os_pedidos() -> Spec:
    return Spec(
        servidor(entrega()),
        client={"host_policies": {HOST: HostPolicy(min_interval=2.0)}},
    )


@cenario
def novo_cliente_com_attempts_um_e_head_falhando_segue_para_o_get() -> Spec:
    return Spec(servidor(entrega(), head=head_status(503)), client={"attempts": 1})


# ---- erros do GET -----------------------------------------------------------


@cenario
def get_404_levanta_sem_repetir() -> Spec:
    return Spec(servidor(resposta(404)))


@cenario
def get_403_levanta_sem_repetir() -> Spec:
    return Spec(servidor(resposta(403)))


@cenario
def get_503_depois_ok() -> Spec:
    return Spec(servidor(resposta(503), entrega()))


@cenario
def get_503_com_retry_after_espera_o_que_o_servidor_pediu() -> Spec:
    return Spec(servidor(resposta(503, **{"Retry-After": "600"}), entrega()))


@cenario
def get_503_com_retry_after_acima_do_teto() -> Spec:
    return Spec(
        servidor(resposta(503, **{"Retry-After": "86400"}), entrega()),
    )


@cenario
def get_503_esgota_as_tentativas() -> Spec:
    return Spec(servidor(resposta(503)))


@cenario
def get_429_com_retry_after_e_pausa_do_host() -> Spec:
    return Spec(
        servidor(resposta(429, **{"Retry-After": "3"}), entrega()),
        client={
            "host_policies": {
                HOST: HostPolicy(min_interval=0, backoff_base=2.0, max_concurrency=2)
            }
        },
    )


@cenario
def get_erro_de_conexao_esgota() -> Spec:
    return Spec(servidor(levanta(lambda: httpx2.ConnectError("sem rota"))))


@cenario
def get_erro_no_meio_do_corpo_sem_validador_esgota_as_tentativas() -> Spec:
    return Spec(
        servidor(entrega(cut=300, erro=reset_conn, validators=False)),
        client={"attempts": 2},
    )


@cenario
def get_erro_de_leitura_httpx_no_meio_do_corpo() -> Spec:
    return Spec(
        servidor(
            entrega(cut=300, erro=lambda: httpx2.ReadError("reset")),
            entrega(),
        ),
    )


@cenario
def oserror_no_meio_do_corpo_e_repetido_com_range() -> Spec:
    return Spec(
        servidor(
            entrega(cut=300, erro=lambda: ConnectionResetError(104, "reset by peer")),
            entrega(),
        ),
    )


@cenario
def timeouterror_no_meio_do_corpo_e_repetido_com_range() -> Spec:
    return Spec(
        servidor(
            entrega(cut=300, erro=lambda: TimeoutError("lento")),
            entrega(),
        ),
    )


@cenario
def interrupcao_do_usuario_no_meio_do_corpo_limpa_o_temporario() -> Spec:
    return Spec(servidor(entrega(cut=300, erro=lambda: KeyboardInterrupt())))


@cenario
def get_persistente_404() -> Spec:
    return Spec(servidor(resposta(404)), persistente=True)


@cenario
def get_persistente_503_depois_ok() -> Spec:
    return Spec(
        servidor(resposta(503, **{"Retry-After": "2"}), entrega()), persistente=True
    )


@cenario
def get_persistente_retomada() -> Spec:
    return Spec(
        servidor(entrega(cut=CORTE, erro=reset_conn), entrega()), persistente=True
    )


# ---- prazo ------------------------------------------------------------------


def _prazo(deadline: float) -> dict[str, Any]:
    return {"host_policies": {HOST: HostPolicy(deadline=deadline, min_interval=0)}}


@cenario
def prazo_estourado_no_meio_do_corpo() -> Spec:
    return Spec(servidor(entrega(tick=1.0)), client=_prazo(5.0))


@cenario
def prazo_estourado_nao_repete_nem_com_tentativas_sobrando() -> Spec:
    return Spec(
        servidor(entrega(tick=1.0), entrega()), client={**_prazo(3.0), "attempts": 5}
    )


@cenario
def prazo_estourado_numa_retomada_conta_o_tempo_desde_o_inicio() -> Spec:
    return Spec(
        servidor(
            entrega(cut=300, erro=reset_conn, tick=1.0),
            entrega(tick=1.0),
        ),
        client={**_prazo(6.0), "retry_base_delay": 2.0},
    )


@cenario
def prazo_folgado_nao_interfere() -> Spec:
    return Spec(servidor(entrega(tick=1.0)), client=_prazo(1000.0))


@cenario
def prazo_com_head_lento_conta_desde_antes_do_head() -> Spec:
    def head_lento(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        ctx.now += 4.0
        return httpx2.Response(200, headers=cabecalhos_cheios())

    return Spec(servidor(entrega(tick=1.0), head=head_lento), client=_prazo(6.0))


# ---- verificação de conteúdo ------------------------------------------------


@cenario
def verifica_corpo_menor_que_content_length_levanta_sem_repetir() -> Spec:
    return Spec(servidor(entrega(cut=CORTE), entrega()))


@cenario
def verifica_corpo_maior_que_content_length_levanta() -> Spec:
    def maior(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        return httpx2.Response(
            200,
            headers={"Content-Length": str(len(CORPO) - 20), "ETag": ETAG},
            stream=Corpo(CORPO),
        )

    return Spec(servidor(maior))


@cenario
def verifica_content_range_total_maior_esgota_com_incompleto() -> Spec:
    cr = {"Content-Range": f"bytes 0-{len(CORPO) - 1}/{len(CORPO) + 100}"}
    return Spec(servidor(entrega(cl=False, validators=False, extra=cr)))


@cenario
def verifica_content_range_total_menor_que_baixado_tambem_e_erro() -> Spec:
    cr = {"Content-Range": f"bytes 0-1/{len(CORPO) - 10}"}
    return Spec(servidor(entrega(cl=False, validators=False, extra=cr)))


@cenario
def verifica_etag_de_tamanho_maior_esgota_com_incompleto() -> Spec:
    et = {"ETag": f'"1793725707.93-{len(CORPO) + 50}"'}
    return Spec(servidor(entrega(cl=False, validators=False, extra=et)))


@cenario
def verifica_etag_de_tamanho_menor_que_baixado_e_aceito() -> Spec:
    et = {"ETag": '"1793725707.93-100"'}
    return Spec(servidor(entrega(cl=False, validators=False, extra=et)))


@cenario
def verifica_expected_size_do_chamador_maior_esgota_com_incompleto() -> Spec:
    return Spec(
        servidor(entrega(cl=False, validators=False)),
        kwargs={"expected_size": len(CORPO) + 100},
    )


@cenario
def verifica_expected_size_do_chamador_menor_e_aceito() -> Spec:
    return Spec(
        servidor(entrega(cl=False, validators=False)),
        kwargs={"expected_size": 100},
    )


@cenario
def verifica_expected_size_nao_positivo_e_ignorado() -> Spec:
    return Spec(
        servidor(entrega(cl=False, validators=False)),
        kwargs={"expected_size": 0},
    )


@cenario
def verifica_sem_tamanho_e_sem_newline_final_levanta_corrompido() -> Spec:
    return Spec(servidor(entrega(CORPO[:-1], cl=False, validators=False)))


@cenario
def verifica_com_content_length_aceita_sem_newline_final() -> Spec:
    return Spec(servidor(entrega(CORPO[:-1])))


@cenario
def verifica_tamanho_heuristico_menor_que_corpo_mantem_a_guarda_do_newline() -> Spec:
    et = {"ETag": '"1793725707.93-100"'}
    return Spec(servidor(entrega(CORPO[:-1], cl=False, validators=False, extra=et)))


@cenario
def verifica_html_com_status_200_levanta_corrompido() -> Spec:
    html = b"<html><body>Access denied</body></html>"
    return Spec(servidor(entrega(html)))


@cenario
def verifica_arquivo_vazio() -> Spec:
    return Spec(
        servidor(
            lambda req, ctx: httpx2.Response(
                200, headers={"Content-Length": "0"}, content=b""
            ),
        )
    )


@cenario
def verifica_so_cabecalho_aceito_por_padrao() -> Spec:
    return Spec(servidor(entrega(b"a;b\n")))


@cenario
def verifica_so_cabecalho_recusado_com_allow_header_only_falso() -> Spec:
    return Spec(servidor(entrega(b"a;b\n")), kwargs={"allow_header_only": False})


@cenario
def verifica_expect_header_aceita() -> Spec:
    return Spec(
        servidor(entrega()),
        kwargs={"expect_header": lambda linha: linha.startswith(b"a;b")},
    )


@cenario
def verifica_expect_header_recusa() -> Spec:
    return Spec(servidor(entrega()), kwargs={"expect_header": lambda linha: False})


def _zip_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        info = zipfile.ZipInfo("dados.csv", date_time=(2026, 1, 1, 0, 0, 0))
        # Fixo: o padrão depende do sistema (0 no Windows) e muda os bytes do ZIP.
        info.create_system = 3
        zf.writestr(info, CORPO)
    return buf.getvalue()


@cenario
def verifica_formato_zip_valido() -> Spec:
    z = _zip_bytes()
    return Spec(
        servidor(entrega(z, ctype="application/zip"), head=head_cheio(z)),
        target="dados.zip",
        kwargs={"expected_format": "zip"},
    )


@cenario
def verifica_formato_zip_com_corpo_csv_levanta() -> Spec:
    return Spec(
        servidor(entrega()), target="dados.zip", kwargs={"expected_format": "zip"}
    )


@cenario
def verifica_formato_csv_com_html_levanta() -> Spec:
    return Spec(
        servidor(entrega(b"<!DOCTYPE html><html></html>\n")),
        kwargs={"expected_format": "csv"},
    )


@cenario
def verifica_max_bytes_estourado_levanta_sem_repetir() -> Spec:
    return Spec(servidor(entrega()), kwargs={"max_bytes": 1000})


@cenario
def verifica_max_bytes_exato_passa() -> Spec:
    return Spec(servidor(entrega()), kwargs={"max_bytes": len(CORPO)})


@cenario
def verifica_payload_valido_depois_de_duas_falhas_do_corpo() -> Spec:
    return Spec(
        servidor(
            entrega(cut=100, erro=reset_conn, validators=False),
            entrega(cut=100, erro=reset_conn, validators=False),
            entrega(validators=False),
        ),
    )


@cenario
def gzip_com_content_length_comprimido_baixa_o_corpo_decodificado() -> Spec:
    gz = gzip.compress(CORPO)

    def comp(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        return httpx2.Response(
            200,
            headers={"Content-Encoding": "gzip", "Content-Length": str(len(gz))},
            content=gz,
        )

    return Spec(servidor(comp, head=lambda req, ctx: httpx2.Response(200)))


@cenario
def gzip_sem_content_length_com_expected_size_do_chamador() -> Spec:
    gz = gzip.compress(CORPO)

    def comp(req: httpx2.Request, ctx: Ctx) -> httpx2.Response:
        return httpx2.Response(
            200,
            headers={"Content-Encoding": "gzip", "Transfer-Encoding": "chunked"},
            stream=Corpo(gz),
        )

    return Spec(
        servidor(comp, head=lambda req, ctx: httpx2.Response(200)),
        kwargs={"expected_size": len(CORPO)},
    )


# ---- disco e interrupções ---------------------------------------------------


Uso = namedtuple("Uso", "total used free")
MARGEM = 100 * 1024 * 1024


def _espaco(livre: int) -> Callable[[pytest.MonkeyPatch, Ctx], None]:
    def aplica(mp: pytest.MonkeyPatch, ctx: Ctx) -> None:
        mp.setattr(shutil, "disk_usage", lambda p: Uso(10**12, 0, livre))

    return aplica


@cenario
def disco_sem_espaco_com_content_length() -> Spec:
    return Spec(servidor(entrega()), patches=_espaco(MARGEM + len(CORPO) - 1))


@cenario
def disco_espaco_exato_com_content_length_passa() -> Spec:
    return Spec(servidor(entrega()), patches=_espaco(MARGEM + len(CORPO)))


@cenario
def disco_sem_espaco_sem_content_length_usa_max_bytes() -> Spec:
    return Spec(
        servidor(entrega(cl=False)),
        kwargs={"max_bytes": 5_000_000},
        patches=_espaco(MARGEM + 4_999_999),
    )


@cenario
def disco_sem_espaco_sem_content_length_e_sem_max_bytes_usa_a_margem() -> Spec:
    return Spec(servidor(entrega(cl=False)), patches=_espaco(MARGEM - 1))


@cenario
def disco_sem_espaco_numa_retomada_conta_so_o_que_falta() -> Spec:
    falta = len(CORPO) - CORTE
    return Spec(
        servidor(entrega(cut=CORTE, erro=reset_conn), entrega()),
        patches=lambda mp, ctx: mp.setattr(
            shutil,
            "disk_usage",
            lambda p: Uso(
                10**12, 0, MARGEM + len(CORPO) if ctx.gets <= 1 else MARGEM + falta - 1
            ),
        ),
    )


@cenario
def disco_falha_ao_gravar_vira_storage_error() -> Spec:
    def aplica(mp: pytest.MonkeyPatch, ctx: Ctx) -> None:
        def falha(fd: int) -> None:
            raise OSError(28, "No space left on device")

        mp.setattr(os, "fsync", falha)

    return Spec(servidor(entrega(), entrega()), patches=aplica)


@cenario
def disco_falha_ao_promover_o_temporario_vaza_oserror() -> Spec:
    def aplica(mp: pytest.MonkeyPatch, ctx: Ctx) -> None:
        original = pathlib.Path.replace

        def falha(self: Path, target: Any) -> Any:
            if self.name.endswith(".tmp") and not str(target).endswith(".json"):
                raise OSError(18, "Invalid cross-device link")
            return original(self, target)

        mp.setattr(pathlib.Path, "replace", falha)

    return Spec(servidor(entrega()), patches=aplica)


def _falha_no_sidecar(exc: Callable[[], BaseException]):
    def aplica(mp: pytest.MonkeyPatch, ctx: Ctx) -> None:
        import quantilica.core.manifests as man
        import quantilica.core.sidecar as sidecar

        original = man.write_text_atomic

        def falha(path: Any, *a: Any, **kw: Any) -> Any:
            if str(path).endswith(".manifest.json"):
                raise exc()
            return original(path, *a, **kw)

        # O sidecar é gravado por `manifests` e, nas marcas (`verified_at`,
        # `confirmed_urls`), por `sidecar`: os dois usam o mesmo gravador.
        mp.setattr(man, "write_text_atomic", falha)
        mp.setattr(sidecar, "write_text_atomic", falha)

    return aplica


@cenario
def interrupcao_ao_gravar_o_manifesto_deixa_o_dado_sem_sidecar() -> Spec:
    from quantilica.core.exceptions import StorageError

    return Spec(
        servidor(entrega()),
        patches=_falha_no_sidecar(lambda: StorageError("disco cheio no sidecar")),
    )


@cenario
def interrupcao_do_usuario_ao_gravar_o_manifesto() -> Spec:
    return Spec(
        servidor(entrega()),
        patches=_falha_no_sidecar(lambda: KeyboardInterrupt()),
    )


@cenario
def sidecar_falha_ao_carimbar_na_deduplicacao_nao_derruba_o_download() -> Spec:
    from quantilica.core.exceptions import StorageError

    return Spec(
        servidor(entrega()),
        target="dados@20261223.csv",
        seed=lambda ctx: semear(ctx.root, "dados@20261201.csv"),
        kwargs={"deduplicate_by_sha256": True},
        patches=_falha_no_sidecar(lambda: StorageError("somente leitura")),
    )


@cenario
def sidecar_falha_ao_enriquecer_no_pulo_nao_derruba_o_download() -> Spec:
    from quantilica.core.exceptions import StorageError

    return Spec(
        servidor(entrega()),
        seed=lambda ctx: _existente(ctx),
        patches=_falha_no_sidecar(lambda: StorageError("somente leitura")),
    )


@cenario
def mtime_que_nao_da_para_ajustar_e_ignorado() -> Spec:
    def aplica(mp: pytest.MonkeyPatch, ctx: Ctx) -> None:
        def falha(*a: Any, **kw: Any) -> None:
            raise OSError(1, "Operation not permitted")

        mp.setattr(os, "utime", falha)

    return Spec(servidor(entrega()), patches=aplica)


@cenario
def last_modified_invalido_nao_ajusta_o_mtime() -> Spec:
    return Spec(servidor(entrega(extra={"Last-Modified": "ontem de tarde"})))


# --------------------------------------------------------------------------
# Execução e retrato do estado
# --------------------------------------------------------------------------

_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})$")
_CARIMBOS = {"fetched_at", "verified_at"}
_ALEATORIO = re.compile(r"(\.[^/\s]+?\.)[A-Za-z0-9_]{8}(\.tmp)")
_DECORRIDO = re.compile(r"elapsed=\d+\.\d+s")
_HEADERS_VISTOS = {
    "range",
    "if-range",
    "if-none-match",
    "if-modified-since",
    "user-agent",
    "x-teste",
    "accept-language",
}

_SOB_A_RAIZ = re.compile(r"<ROOT>[^\s'\"]*")


def _txt(valor: str, root: Path) -> str:
    # O caminho aparece com o separador do sistema e também na forma POSIX; depois
    # da raiz, o separador é sempre gravado como "/".
    valor = valor.replace(str(root), "<ROOT>").replace(root.as_posix(), "<ROOT>")
    valor = _SOB_A_RAIZ.sub(lambda m: m.group(0).replace("\\", "/"), valor)
    valor = _ALEATORIO.sub(r"\1<ALEATORIO>\2", valor)
    return _DECORRIDO.sub("elapsed=<T>", valor)


def _norm(obj: Any, root: Path, chave: str | None = None) -> Any:
    if isinstance(obj, dict):
        if chave == "confirmed_urls":
            # {endereço: hora da confirmação}: o endereço fica, a hora é carimbo.
            return {k: _norm(v, root, "verified_at") for k, v in obj.items()}
        return {k: _norm(v, root, k) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_norm(v, root) for v in obj]
    if isinstance(obj, str):
        if chave in _CARIMBOS:
            return "<ISO-UTC>" if _ISO.match(obj) else f"<INVALIDO:{obj}>"
        return _txt(obj, root)
    return obj


def _arvore(root: Path) -> dict[str, Any]:
    agora = time.time()
    saida: dict[str, Any] = {}
    for p in sorted(root.rglob("*")):
        rel = _txt(p.relative_to(root).as_posix(), root)
        if p.is_dir():
            saida[rel + "/"] = {}
            continue
        dados = p.read_bytes()
        m = p.stat().st_mtime
        entrada: dict[str, Any] = {
            "size": len(dados),
            "sha256": hashlib.sha256(dados).hexdigest(),
            "mtime": "<agora>" if abs(m - agora) < 3600 else round(m),
        }
        if p.name.endswith(".manifest.json"):
            # O sidecar guarda o caminho absoluto: tamanho e hash dos bytes
            # variam com a pasta temporária, o conteúdo normalizado não.
            del entrada["size"], entrada["sha256"]
            try:
                entrada["json"] = _norm(json.loads(dados), root)
            except ValueError:
                entrada["texto"] = _txt(dados.decode("utf-8", "replace"), root)
        saida[rel] = entrada
    return saida


def _excecao(exc: BaseException, root: Path) -> dict[str, Any]:
    causa = exc.__cause__
    return {
        "tipo": f"{type(exc).__module__}.{type(exc).__qualname__}",
        "mensagem": _txt(str(exc), root),
        "causa": (
            f"{type(causa).__module__}.{type(causa).__qualname__}: "
            f"{_txt(str(causa), root)}"
            if causa is not None
            else None
        ),
        "atributos": {
            nome: getattr(exc, nome)
            for nome in ("attempts", "source", "status_code")
            if hasattr(exc, nome)
        },
    }


class _Captura(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.linhas: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.linhas.append(f"{record.levelname} {record.getMessage()}")


def _sem_equivalente_no_assincrono(kwargs: dict[str, Any]) -> list[str]:
    """Os argumentos do cenário que o ``download_with_manifest`` assíncrono não tem."""
    aceitos = inspect.signature(AsyncHttpClient.download_with_manifest).parameters
    return sorted(k for k in kwargs if k not in aceitos)


def _chamada_sincrona(
    spec: Spec, opcoes: dict[str, Any], alvo: Any, kwargs: dict[str, Any]
) -> Callable[[], Path]:
    client = HttpClient(**opcoes)

    def chamar() -> Path:
        if spec.persistente:
            with client:
                return client.download_with_manifest(spec.url, alvo, **kwargs)
        return client.download_with_manifest(spec.url, alvo, **kwargs)

    return chamar


def _chamada_assincrona(
    spec: Spec, opcoes: dict[str, Any], alvo: Any, kwargs: dict[str, Any]
) -> Callable[[], Path]:
    client = AsyncHttpClient(**opcoes)

    async def baixar() -> Path:
        if spec.persistente:
            async with client:
                return await client.download_with_manifest(spec.url, alvo, **kwargs)
        return await client.download_with_manifest(spec.url, alvo, **kwargs)

    return lambda: asyncio.run(baixar())


def executar(
    nome: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    assincrono: bool = False,
) -> dict[str, Any]:
    """Roda o cenário ``nome`` e devolve o retrato completo do que ficou.

    Com ``assincrono=True`` o mesmo cenário (o mesmo servidor de mentira, as mesmas
    sementes) roda contra :class:`AsyncHttpClient`. Os argumentos que o assíncrono
    não tem (``max_bytes``, ``expect_header``...) e a opção ``jitter`` do cliente
    são omitidos, e o retrato os lista em ``sem_equivalente``.
    """
    root = tmp_path / "pasta"
    root.mkdir(parents=True)
    ctx = Ctx(root)
    spec = CENARIOS[nome]()

    pausas: list[float] = []

    def dorme(segundos: float) -> None:
        pausas.append(round(segundos, 6))
        ctx.now += segundos

    async def dorme_async(segundos: float) -> None:
        dorme(segundos)

    monkeypatch.setattr(time, "sleep", dorme)
    if not assincrono:
        # O relógio do laço de eventos é o ``time.monotonic``: o assíncrono (que
        # não tem prazo) fica com o real.
        monkeypatch.setattr(time, "monotonic", lambda: ctx.now)
    else:
        # ``async_retry_call`` fixa ``asyncio.sleep`` como padrão na definição.
        monkeypatch.setattr(asyncio, "sleep", dorme_async)
        monkeypatch.setitem(
            retry_mod.async_retry_call.__kwdefaults__, "sleep", dorme_async
        )

    if spec.seed is not None:
        spec.seed(ctx)
    if spec.patches is not None:
        spec.patches(monkeypatch, ctx)

    pedidos: list[dict[str, Any]] = []

    def handler(req: httpx2.Request) -> httpx2.Response:
        pedidos.append(
            {
                "metodo": req.method,
                "url": str(req.url),
                "cabecalhos": {
                    k: v for k, v in sorted(req.headers.items()) if k in _HEADERS_VISTOS
                },
            }
        )
        return spec.handler(req, ctx)

    logger = logging.getLogger(f"caracterizacao.{nome}")
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    captura = _Captura()
    logger.handlers = [captura]

    opcoes: dict[str, Any] = {
        "transport": httpx2.MockTransport(handler),
        "logger": logger,
        "attempts": 3,
        "retry_base_delay": 1.0,
        "jitter": 0.0,
    }
    opcoes.update(spec.client)

    progresso: list[list[int]] = []
    kwargs: dict[str, Any] = {
        "source_id": "fonte",
        "dataset_id": "conjunto",
        "producer": "caracterizacao",
        "chunk_size": PIECE,
    }
    kwargs.update(spec.kwargs)
    if spec.com_progress:
        kwargs["progress"] = lambda baixado, total: progresso.append([baixado, total])

    alvo: Any = root / spec.target
    if spec.alvo_str:
        alvo = str(alvo)

    sem_equivalente: list[str] = []
    if assincrono:
        sem_equivalente = _sem_equivalente_no_assincrono(kwargs)
        for chave in sem_equivalente:
            del kwargs[chave]
        opcoes.pop("jitter")
        # O assíncrono não lê política de host e recusa recebê-la (ValueError);
        # nunca teve efeito ali, então o retrato não muda sem ela.
        opcoes.pop("host_policies", None)
        chamar = _chamada_assincrona(spec, opcoes, alvo, kwargs)
    else:
        chamar = _chamada_sincrona(spec, opcoes, alvo, kwargs)

    resultado: str | None = None
    excecao: dict[str, Any] | None = None
    try:
        devolvido = chamar()
        assert isinstance(devolvido, Path)
        resultado = f"Path:{_txt(devolvido.as_posix(), root).replace('<ROOT>/', '')}"
    except BaseException as exc:  # noqa: BLE001 - o dourado grava até KeyboardInterrupt
        excecao = _excecao(exc, root)

    estado = {
        "retorno": resultado,
        "excecao": excecao,
        "pedidos": pedidos,
        "pausas": pausas,
        "progresso": progresso,
        "log": [_txt(linha, root) for linha in captura.linhas],
        "arvore": _arvore(root),
    }
    if assincrono:
        estado["sem_equivalente"] = sem_equivalente
    return json.loads(json.dumps(estado, sort_keys=True))


# --------------------------------------------------------------------------
# Testes
# --------------------------------------------------------------------------

_obtidos: dict[str, Any] = {}


@pytest.fixture(scope="module")
def dourado():
    esperado = {} if REGERAR else json.loads(DOURADO.read_text(encoding="utf-8"))
    yield esperado
    if REGERAR:
        DOURADO.write_text(
            json.dumps(_obtidos, indent=1, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )


@pytest.mark.parametrize("nome", sorted(CENARIOS))
def test_cenario_bate_com_o_dourado(
    nome: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dourado: dict
) -> None:
    obtido = executar(nome, tmp_path, monkeypatch)
    if REGERAR:
        _obtidos[nome] = obtido
        return
    assert nome in dourado, f"cenário {nome} sem retrato no dourado"
    assert obtido == dourado[nome]


def test_o_dourado_nao_tem_cenario_orfao() -> None:
    if REGERAR:
        pytest.skip("regravando o dourado")
    esperado = json.loads(DOURADO.read_text(encoding="utf-8"))
    assert sorted(esperado) == sorted(CENARIOS)


def test_executar_e_deterministico(tmp_path: Path, monkeypatch) -> None:
    """Duas execuções do mesmo cenário dão o mesmo retrato."""
    a = executar(
        "retomada_206_completa_com_range_e_if_range", tmp_path / "a", monkeypatch
    )
    b = executar(
        "retomada_206_completa_com_range_e_if_range", tmp_path / "b", monkeypatch
    )
    assert a == b
