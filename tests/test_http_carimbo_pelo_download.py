"""Carimbo pelo arquivo baixado: ``target_for_last_modified`` e o bruto intacto.

O nome do bruto leva a data de modificação do arquivo na fonte (``@AAAAMMDD``).
Quem monta o nome com a data de uma consulta anterior (HEAD) grava a edição nova
com o nome da velha se a fonte regrava o arquivo entre a consulta e o GET, e, se o
nome já existia, apaga a edição anterior. Aqui o servidor de mentira responde ao
HEAD com a data D-1 e ao GET com a data D, como no caso real.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
from collections.abc import Callable
from pathlib import Path

import httpx2
import pytest

from quantilica.core.exceptions import StorageError
from quantilica.core.http import HttpClient
from quantilica.core.lake import timed_version_path
from quantilica.core.manifests import read_manifest_sidecar

ANTES = "Mon, 21 Dec 2026 18:00:00 GMT"
DEPOIS = "Tue, 22 Dec 2026 03:54:48 GMT"
DEPOIS_TARDE = "Tue, 22 Dec 2026 15:10:00 GMT"
URL = "https://srv.test/dados/inf_diario_fi_2026-11.csv"

EDICAO_ANTIGA = b"a;b\n1;2\n"
EDICAO_NOVA = b"a;b\n1;2\n3;4\n"


def sha(dado: bytes) -> str:
    return hashlib.sha256(dado).hexdigest()


class Fonte:
    """Servidor de mentira: o HEAD diz uma data e o GET entrega outra."""

    def __init__(
        self,
        corpo: bytes,
        *,
        head: str | None = ANTES,
        get: str | None = DEPOIS,
        sem_data: bool = False,
    ) -> None:
        self.corpo = corpo
        self.head = head
        self.get = get
        self.sem_data = sem_data
        self.pedidos: list[str] = []
        self.ranges: list[str] = []
        self.por_tentativa: int | None = None
        """Se definido, o GET sem ``Range`` corta o corpo e derruba a conexão."""

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        self.pedidos.append(request.method)
        data = self.head if request.method == "HEAD" else self.get
        cab = {"Content-Length": str(len(self.corpo))}
        if data and not self.sem_data:
            cab["Last-Modified"] = data
        if request.method == "HEAD":
            return httpx2.Response(200, headers=cab)
        rng = request.headers.get("Range")
        if rng:
            self.ranges.append(rng)
            ini = int(rng.removeprefix("bytes=").rstrip("-"))
            corpo = self.corpo[ini:]
            cab["Content-Length"] = str(len(corpo))
            cab["Content-Range"] = (
                f"bytes {ini}-{len(self.corpo) - 1}/{len(self.corpo)}"
            )
            return httpx2.Response(206, headers=cab, content=corpo)
        if self.por_tentativa is not None:
            return httpx2.Response(
                200, headers=cab, stream=_Cortado(self.corpo[: self.por_tentativa])
            )
        return httpx2.Response(200, headers=cab, content=self.corpo)

    @property
    def gets(self) -> int:
        return self.pedidos.count("GET")


class _Cortado(httpx2.SyncByteStream):
    def __init__(self, dado: bytes) -> None:
        self.dado = dado

    def __iter__(self):
        for i in range(0, len(self.dado), 100):
            yield self.dado[i : i + 100]
        raise httpx2.ReadError("conexão derrubada")


def cliente(fonte: Fonte) -> HttpClient:
    return HttpClient(
        attempts=3, retry_base_delay=0.0, transport=httpx2.MockTransport(fonte)
    )


def nome_pela_data(pasta: Path) -> Callable[[dt.datetime], Path]:
    """O ``path_builder`` do fetcher: o dia da data do arquivo, no nome."""

    def montar(modificado: dt.datetime) -> Path:
        return pasta / f"inf_diario_fi_2026-11@{modificado.date():%Y%m%d}.csv"

    return montar


def baixar(fonte: Fonte, alvo: Path, *, ligado: bool = True, **extra: object) -> Path:
    destino = (
        {"target_for_last_modified": nome_pela_data(alvo.parent)} if ligado else {}
    )
    with cliente(fonte) as c:
        return c.download_with_manifest(
            URL,
            alvo,
            source_id="cvm",
            dataset_id="fi-inf-diario",
            producer="teste",
            **destino,  # type: ignore[arg-type]
            **extra,  # type: ignore[arg-type]
        )


def gravar(
    pasta: Path,
    nome: str,
    corpo: bytes,
    *,
    mtime: str | None = None,
    manifesto: bool = True,
) -> Path:
    """Uma edição já no disco, com o manifesto de um download de verdade."""
    caminho = pasta / nome
    caminho.write_bytes(corpo)
    if manifesto:
        (pasta / f"{nome}.manifest.json").write_text(
            json.dumps(
                {
                    "manifest_version": 2,
                    "source_id": "cvm",
                    "dataset_id": "fi-inf-diario",
                    "producer": "teste",
                    "sha256": sha(corpo),
                    "size_bytes": len(corpo),
                    "url": URL,
                    "path": str(caminho),
                    "fetched_at": "2026-12-21T19:00:00Z",
                    "source_meta": None,
                }
            ),
            encoding="utf-8",
        )
    if mtime:
        epoca = dt.datetime.strptime(mtime, "%a, %d %b %Y %H:%M:%S GMT")
        epoca = epoca.replace(tzinfo=dt.UTC).timestamp()
        os.utime(caminho, (epoca, epoca))
    return caminho


def retrato(*caminhos: Path) -> dict[str, tuple[bytes, int]]:
    """Bytes e mtime de cada arquivo (e do sidecar), para provar que nada mudou."""
    saida: dict[str, tuple[bytes, int]] = {}
    for c in caminhos:
        for f in (c, c.with_name(f"{c.name}.manifest.json")):
            if f.exists():
                saida[f.name] = (f.read_bytes(), f.stat().st_mtime_ns)
    return saida


def restos(pasta: Path) -> list[str]:
    return sorted(p.name for p in pasta.iterdir() if p.name.endswith(".tmp"))


# --------------------------------------------------------------------------
# HEAD diz D-1, GET entrega D
# --------------------------------------------------------------------------


def test_head_d_menos_1_get_d_grava_em_d_e_preserva_a_edicao_anterior(
    tmp_path: Path,
) -> None:
    antiga = gravar(
        tmp_path, "inf_diario_fi_2026-11@20261221.csv", EDICAO_ANTIGA, mtime=ANTES
    )
    antes = retrato(antiga)
    fonte = Fonte(EDICAO_NOVA)

    # O chamador montou o alvo com a data do HEAD (D-1) e pediu o download.
    resultado = baixar(fonte, antiga, force=True)

    nova = tmp_path / "inf_diario_fi_2026-11@20261222.csv"
    assert resultado == nova
    assert nova.read_bytes() == EDICAO_NOVA
    assert retrato(antiga) == antes  # byte a byte, mtime e manifesto inclusive
    manifesto = read_manifest_sidecar(nova)
    assert manifesto is not None
    assert manifesto.path == str(nova.absolute())
    assert manifesto.sha256 == sha(EDICAO_NOVA)
    assert manifesto.source_meta is not None
    assert manifesto.source_meta.last_modified == "2026-12-22T03:54:48Z"
    assert restos(tmp_path) == []
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(
        [
            antiga.name,
            f"{antiga.name}.manifest.json",
            nova.name,
            f"{nova.name}.manifest.json",
        ]
    )


def test_mtime_do_arquivo_novo_e_o_last_modified_do_get(tmp_path: Path) -> None:
    alvo = tmp_path / "inf_diario_fi_2026-11@20261221.csv"
    resultado = baixar(Fonte(EDICAO_NOVA), alvo)
    assert resultado.name == "inf_diario_fi_2026-11@20261222.csv"
    esperado = dt.datetime(2026, 12, 22, 3, 54, 48, tzinfo=dt.UTC).timestamp()
    assert resultado.stat().st_mtime == pytest.approx(esperado)


def test_head_e_get_concordam_o_nome_e_o_de_sempre(tmp_path: Path) -> None:
    alvo = tmp_path / "inf_diario_fi_2026-11@20261222.csv"
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)
    resultado = baixar(fonte, alvo)
    assert resultado == alvo
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        alvo.name,
        f"{alvo.name}.manifest.json",
    ]


# --------------------------------------------------------------------------
# Mesmo dia, conteúdo diferente / mesmo conteúdo
# --------------------------------------------------------------------------


def test_mesmo_dia_conteudo_diferente_vai_para_o_nome_com_hora(
    tmp_path: Path,
) -> None:
    primeira = gravar(
        tmp_path, "inf_diario_fi_2026-11@20261222.csv", EDICAO_ANTIGA, mtime=DEPOIS
    )
    antes = retrato(primeira)
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS_TARDE, get=DEPOIS_TARDE)

    resultado = baixar(fonte, primeira)

    irmao = tmp_path / "inf_diario_fi_2026-11@20261222T151000.csv"
    assert resultado == irmao
    assert irmao.read_bytes() == EDICAO_NOVA
    assert retrato(primeira) == antes
    manifesto = read_manifest_sidecar(irmao)
    assert manifesto is not None
    assert manifesto.path == str(irmao.absolute())
    assert manifesto.sha256 == sha(EDICAO_NOVA)
    assert restos(tmp_path) == []


def test_mesmo_conteudo_nao_duplica_e_preserva_o_manifesto(tmp_path: Path) -> None:
    existente = gravar(
        tmp_path, "inf_diario_fi_2026-11@20261222.csv", EDICAO_NOVA, mtime=DEPOIS
    )
    manifesto_antes = json.loads(
        existente.with_name(f"{existente.name}.manifest.json").read_text()
    )
    inode = existente.stat().st_ino
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS_TARDE, get=DEPOIS_TARDE)

    resultado = baixar(fonte, existente, force=True)

    assert resultado == existente
    assert existente.read_bytes() == EDICAO_NOVA
    assert existente.stat().st_ino == inode  # o dado não foi regravado
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        existente.name,
        f"{existente.name}.manifest.json",
    ]
    manifesto = json.loads(
        existente.with_name(f"{existente.name}.manifest.json").read_text()
    )
    for campo in ("sha256", "size_bytes", "path", "url", "fetched_at"):
        assert manifesto[campo] == manifesto_antes[campo]
    # O mtime acompanha o Last-Modified do GET: o `check` seguinte acha em dia.
    esperado = dt.datetime(2026, 12, 22, 15, 10, 0, tzinfo=dt.UTC).timestamp()
    assert existente.stat().st_mtime == pytest.approx(esperado)


def test_mesmo_conteudo_sem_manifesto_grava_o_manifesto(tmp_path: Path) -> None:
    existente = gravar(
        tmp_path,
        "inf_diario_fi_2026-11@20261222.csv",
        EDICAO_NOVA,
        manifesto=False,
    )
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)
    assert baixar(fonte, existente, force=True) == existente
    manifesto = read_manifest_sidecar(existente)
    assert manifesto is not None and manifesto.sha256 == sha(EDICAO_NOVA)
    assert [p.name for p in tmp_path.iterdir() if "T" in p.name] == []


def test_nome_e_nome_com_hora_ocupados_por_outro_conteudo_falha_sem_apagar(
    tmp_path: Path,
) -> None:
    a = gravar(
        tmp_path, "inf_diario_fi_2026-11@20261222.csv", b"a;b\n9;9\n", mtime=DEPOIS
    )
    b = gravar(
        tmp_path,
        "inf_diario_fi_2026-11@20261222T035448.csv",
        b"a;b\n8;8\n",
        mtime=DEPOIS,
    )
    antes = retrato(a, b)
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)

    with pytest.raises(StorageError, match="nothing was changed"):
        baixar(fonte, a, force=True)

    assert retrato(a, b) == antes
    assert restos(tmp_path) == []
    assert sorted(p.name for p in tmp_path.iterdir() if p.is_file()) == sorted(
        [a.name, f"{a.name}.manifest.json", b.name, f"{b.name}.manifest.json"]
    )


def test_o_irmao_com_hora_ja_com_o_mesmo_conteudo_e_reaproveitado(
    tmp_path: Path,
) -> None:
    primeira = gravar(tmp_path, "inf_diario_fi_2026-11@20261222.csv", EDICAO_ANTIGA)
    irmao = gravar(
        tmp_path,
        "inf_diario_fi_2026-11@20261222T151000.csv",
        EDICAO_NOVA,
        mtime=DEPOIS_TARDE,
    )
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS_TARDE, get=DEPOIS_TARDE)
    assert baixar(fonte, primeira, force=True) == irmao
    assert len([p for p in tmp_path.iterdir() if not p.name.endswith(".json")]) == 2


# --------------------------------------------------------------------------
# Arquivo local truncado e sem manifesto
# --------------------------------------------------------------------------


def test_existente_que_nao_confere_com_o_proprio_manifesto_e_substituido(
    tmp_path: Path,
) -> None:
    alvo = gravar(tmp_path, "inf_diario_fi_2026-11@20261222.csv", EDICAO_NOVA)
    alvo.write_bytes(EDICAO_NOVA[:5])  # cópia truncada: o manifesto ainda diz o todo
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)

    assert baixar(fonte, alvo) == alvo

    assert alvo.read_bytes() == EDICAO_NOVA
    manifesto = read_manifest_sidecar(alvo)
    assert manifesto is not None and manifesto.sha256 == sha(EDICAO_NOVA)
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        alvo.name,
        f"{alvo.name}.manifest.json",
    ]


def test_existente_sem_manifesto_e_diferente_nunca_e_sobrescrito(
    tmp_path: Path,
) -> None:
    alvo = gravar(
        tmp_path,
        "inf_diario_fi_2026-11@20261222.csv",
        EDICAO_ANTIGA,
        mtime=DEPOIS,
        manifesto=False,
    )
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)

    resultado = baixar(fonte, alvo, force=True)

    assert alvo.read_bytes() == EDICAO_ANTIGA
    assert resultado.name == "inf_diario_fi_2026-11@20261222T035448.csv"
    assert resultado.read_bytes() == EDICAO_NOVA


def test_manifesto_sem_o_arquivo_com_outro_conteudo_tambem_ocupa_o_nome(
    tmp_path: Path,
) -> None:
    alvo = gravar(tmp_path, "inf_diario_fi_2026-11@20261222.csv", EDICAO_ANTIGA)
    sidecar = alvo.with_name(f"{alvo.name}.manifest.json")
    texto = sidecar.read_text()
    alvo.unlink()  # retenção só do sidecar: o registro da edição segue
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS_TARDE, get=DEPOIS_TARDE)

    resultado = baixar(fonte, alvo, force=True)

    assert sidecar.read_text() == texto
    assert resultado.name == "inf_diario_fi_2026-11@20261222T151000.csv"


# --------------------------------------------------------------------------
# GET sem Last-Modified
# --------------------------------------------------------------------------


def test_get_sem_last_modified_mantem_o_destino_pedido(tmp_path: Path) -> None:
    alvo = tmp_path / "inf_diario_fi_2026-11@20261221.csv"
    fonte = Fonte(EDICAO_NOVA, sem_data=True)
    assert baixar(fonte, alvo) == alvo
    assert alvo.read_bytes() == EDICAO_NOVA
    manifesto = read_manifest_sidecar(alvo)
    assert manifesto is not None and manifesto.path == str(alvo.absolute())


def test_get_sem_last_modified_com_outro_conteudo_no_nome_vai_para_irmao(
    tmp_path: Path,
) -> None:
    alvo = gravar(tmp_path, "inf_diario_fi_2026-11@20261221.csv", EDICAO_ANTIGA)
    antes = retrato(alvo)
    fonte = Fonte(EDICAO_NOVA, sem_data=True)

    resultado = baixar(fonte, alvo, force=True)

    assert retrato(alvo) == antes
    assert re.fullmatch(r"inf_diario_fi_2026-11@\d{8}T\d{6}\.csv", resultado.name), (
        resultado.name
    )
    assert resultado.read_bytes() == EDICAO_NOVA


# --------------------------------------------------------------------------
# Frescor, retomada, deduplicação, validações
# --------------------------------------------------------------------------


def test_arquivo_baixado_sob_o_nome_certo_nao_e_baixado_de_novo(
    tmp_path: Path,
) -> None:
    alvo = tmp_path / "inf_diario_fi_2026-11@20261221.csv"
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)
    primeira = baixar(fonte, alvo)  # o HEAD já diz D, o alvo pedido é o D-1
    assert primeira.name == "inf_diario_fi_2026-11@20261222.csv"
    assert fonte.gets == 1

    segunda = baixar(fonte, alvo)
    assert segunda == primeira
    assert fonte.gets == 1  # só o HEAD
    terceira = baixar(fonte, primeira)
    assert terceira == primeira and fonte.gets == 1


def test_segunda_edicao_do_dia_no_nome_com_hora_nao_e_baixada_de_novo(
    tmp_path: Path,
) -> None:
    gravar(tmp_path, "inf_diario_fi_2026-11@20261222.csv", EDICAO_ANTIGA, mtime=DEPOIS)
    alvo = tmp_path / "inf_diario_fi_2026-11@20261222.csv"
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS_TARDE, get=DEPOIS_TARDE)
    primeira = baixar(fonte, alvo)
    assert primeira.name == "inf_diario_fi_2026-11@20261222T151000.csv"
    assert fonte.gets == 1

    assert baixar(fonte, alvo) == primeira
    assert fonte.gets == 1


def test_retomada_por_range_grava_no_nome_pelo_get(tmp_path: Path) -> None:
    corpo = b"a;b\n" + b"1;2\n" * 400
    alvo = tmp_path / "inf_diario_fi_2026-11@20261221.csv"
    fonte = Fonte(corpo)
    fonte.por_tentativa = 1000  # a primeira resposta cai no meio
    resultado = baixar(fonte, alvo, chunk_size=100)
    assert resultado.name == "inf_diario_fi_2026-11@20261222.csv"
    assert resultado.read_bytes() == corpo
    assert fonte.gets >= 2
    assert fonte.ranges  # a segunda resposta continuou o parcial por Range
    assert restos(tmp_path) == []


def test_deduplicacao_por_sha256_vale_no_nome_final(tmp_path: Path) -> None:
    gravar(tmp_path, "inf_diario_fi_2026-11@20261220.csv", EDICAO_NOVA)
    alvo = tmp_path / "inf_diario_fi_2026-11@20261221.csv"
    fonte = Fonte(EDICAO_NOVA)
    resultado = baixar(fonte, alvo, deduplicate_by_sha256=True)
    assert resultado.name == "inf_diario_fi_2026-11@20261220.csv"
    assert not (tmp_path / "inf_diario_fi_2026-11@20261222.csv").exists()


def test_formato_invalido_nao_toca_no_existente(tmp_path: Path) -> None:
    antiga = gravar(tmp_path, "dados@20261221.zip", b"PK\x03\x04velho")
    antes = retrato(antiga)
    fonte = Fonte(b"<html>manutencao</html>")
    with (
        HttpClient(attempts=1, transport=httpx2.MockTransport(fonte)) as c,
        pytest.raises(Exception, match="zip|ZIP|payload|Payload|format"),
    ):
        c.download_with_manifest(
            "https://srv.test/dados.zip",
            antiga,
            source_id="cvm",
            dataset_id="x",
            producer="t",
            force=True,
            expected_format="zip",
            target_for_last_modified=lambda m: tmp_path / f"dados@{m:%Y%m%d}.zip",
        )
    assert retrato(antiga) == antes
    assert restos(tmp_path) == []


def test_head_em_dia_pelo_nome_do_head_nao_pede_o_get(tmp_path: Path) -> None:
    gravar(tmp_path, "inf_diario_fi_2026-11@20261222.csv", EDICAO_NOVA, mtime=DEPOIS)
    alvo = tmp_path / "inf_diario_fi_2026-11@20261221.csv"
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)
    resultado = baixar(fonte, alvo)
    assert resultado.name == "inf_diario_fi_2026-11@20261222.csv"
    assert fonte.gets == 0


# --------------------------------------------------------------------------
# Sem a opção: o comportamento de sempre (caracterização)
# --------------------------------------------------------------------------


def test_sem_a_opcao_o_nome_pedido_vale_e_o_conteudo_e_sobrescrito(
    tmp_path: Path,
) -> None:
    antiga = gravar(
        tmp_path, "inf_diario_fi_2026-11@20261221.csv", EDICAO_ANTIGA, mtime=ANTES
    )
    fonte = Fonte(EDICAO_NOVA)
    resultado = baixar(fonte, antiga, ligado=False, force=True)
    assert resultado == antiga
    assert antiga.read_bytes() == EDICAO_NOVA  # o defeito que a opção evita
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        antiga.name,
        f"{antiga.name}.manifest.json",
    ]


# --------------------------------------------------------------------------
# timed_version_path
# --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("nome", "esperado"),
    [
        ("x@20261222.zip", "x@20261222T035448.zip"),
        ("x_2026-11@20261222.csv", "x_2026-11@20261222T035448.csv"),
        ("x@20261221T010203.zip", "x@20261222T035448.zip"),
        ("x@20261222.csv.zip", "x@20261222T035448.csv.zip"),
        ("sem_carimbo.zip", "sem_carimbo@20261222T035448.zip"),
    ],
)
def test_timed_version_path(nome: str, esperado: str, tmp_path: Path) -> None:
    quando = dt.datetime(2026, 12, 22, 3, 54, 48, tzinfo=dt.UTC)
    assert timed_version_path(tmp_path / nome, quando) == tmp_path / esperado


def test_timed_version_path_converte_para_utc_e_aceita_naive(tmp_path: Path) -> None:
    br = dt.timezone(dt.timedelta(hours=-3))
    local = dt.datetime(2026, 12, 22, 0, 54, 48, tzinfo=br)
    assert (
        timed_version_path(tmp_path / "x@20261221.zip", local).name
        == "x@20261222T035448.zip"
    )
    ingenuo = dt.datetime(2026, 12, 22, 3, 54, 48)
    assert (
        timed_version_path(tmp_path / "x@20261221.zip", ingenuo).name
        == "x@20261222T035448.zip"
    )


def test_o_nome_com_hora_e_a_versao_vigente_no_lake(tmp_path: Path) -> None:
    from quantilica.core.lake import select_current

    nomes = [
        "p/x@20261221.zip",
        "p/x@20261222.zip",
        "p/x@20261222T035448.zip",
    ]
    assert list(select_current(nomes)) == ["p/x@20261222T035448.zip"]
