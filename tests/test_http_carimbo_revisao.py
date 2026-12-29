"""Carimbo pelo download: os casos que a revisão independente achou (rodada 2).

Cada teste aqui reprovava com a primeira versão de ``target_for_last_modified``:
edição velha de um nó defasado que ganhava a vigência (A2), GET sem ``Last-Modified``
que duplicava o arquivo a cada noite (A3), dois processos no mesmo destino (A4),
dado íntegro com manifesto de outra edição tratado como corrompido ou com o
``sha256`` errado mantido (A5) e a mensagem do conteúdo sem nome livre (M1).
"""

from __future__ import annotations

import errno
import io
import json
import os
import threading
import zipfile
from pathlib import Path

import httpx2
import pytest
from test_http_carimbo_pelo_download import (
    ANTES,
    DEPOIS,
    DEPOIS_TARDE,
    EDICAO_ANTIGA,
    EDICAO_NOVA,
    URL,
    Fonte,
    baixar,
    cliente,
    gravar,
    nome_pela_data,
    restos,
    retrato,
    sha,
)

import quantilica.core.http_stamp as stamp_mod
from quantilica.core.exceptions import StorageError
from quantilica.core.http import HttpClient
from quantilica.core.lake import select_current
from quantilica.core.manifests import read_manifest_sidecar

TERCEIRA = b"a;b\n7;7\n8;8\n"
NOME = "inf_diario_fi_2026-11"


def com_lm(caminho: Path, iso: str) -> None:
    """Registra no manifesto o ``Last-Modified`` de origem (como um download real)."""
    sidecar = caminho.with_name(f"{caminho.name}.manifest.json")
    corpo = json.loads(sidecar.read_text())
    corpo["source_meta"] = {"last_modified": iso, "modified_source": "header"}
    sidecar.write_text(json.dumps(corpo))


def vigente(pasta: Path) -> str:
    nomes = [
        p.name
        for p in pasta.iterdir()
        if p.is_file() and not p.name.endswith(".manifest.json")
    ]
    return list(select_current(nomes))[0]


def zip_de(texto: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("a.csv", texto)
    return buf.getvalue()


# --------------------------------------------------------------------------
# A2: a edição sem hora pode ser a mais nova
# --------------------------------------------------------------------------


def test_edicao_velha_de_no_defasado_nao_e_gravada_e_o_ocupante_e_devolvido(
    tmp_path: Path,
) -> None:
    """`@D` (sem hora) tem Last-Modified de 15:10; um nó defasado serve a de 03:54."""
    ocupante = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_NOVA, mtime=DEPOIS_TARDE)
    com_lm(ocupante, "2026-12-22T15:10:00Z")
    antes = retrato(ocupante)
    fonte = Fonte(EDICAO_ANTIGA, head=DEPOIS, get=DEPOIS)

    resultado = baixar(fonte, ocupante, force=True)

    assert resultado == ocupante
    assert retrato(ocupante) == antes
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        ocupante.name,
        f"{ocupante.name}.manifest.json",
    ]
    assert restos(tmp_path) == []
    assert vigente(tmp_path) == ocupante.name


def test_edicao_velha_usa_o_mtime_quando_o_manifesto_nao_tem_data(
    tmp_path: Path,
) -> None:
    ocupante = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_NOVA, mtime=DEPOIS_TARDE)
    fonte = Fonte(EDICAO_ANTIGA, head=DEPOIS, get=DEPOIS)
    assert baixar(fonte, ocupante, force=True) == ocupante
    assert ocupante.read_bytes() == EDICAO_NOVA


def test_no_defasado_nao_faz_o_check_seguinte_entrar_em_laco(tmp_path: Path) -> None:
    """Nem o HEAD defasado manda baixar uma edição que o disco já supera."""
    ocupante = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_NOVA, mtime=DEPOIS_TARDE)
    com_lm(ocupante, "2026-12-22T15:10:00Z")
    fonte = Fonte(EDICAO_ANTIGA, head=DEPOIS, get=DEPOIS)
    alvo = tmp_path / f"{NOME}@20261222.csv"
    # O ocupante está em dia com o HEAD de 03:54 (a fonte, defasada, diz algo mais
    # velho): nenhum GET.
    assert baixar(fonte, alvo) == ocupante
    assert fonte.gets == 0


def test_a_fonte_volta_a_edicao_anterior_com_data_nova_grava_com_a_hora_nova(
    tmp_path: Path,
) -> None:
    """A (03:54), B (15:10) e, às 18:00, a fonte volta a servir A: a vigente é A."""
    a = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_ANTIGA, mtime=DEPOIS)
    b = gravar(tmp_path, f"{NOME}@20261222T151000.csv", EDICAO_NOVA, mtime=DEPOIS_TARDE)
    antes = retrato(a, b)
    noite = "Tue, 22 Dec 2026 18:00:00 GMT"
    fonte = Fonte(EDICAO_ANTIGA, head=noite, get=noite)

    resultado = baixar(fonte, a, force=True)

    c = tmp_path / f"{NOME}@20261222T180000.csv"
    assert resultado == c
    assert c.read_bytes() == EDICAO_ANTIGA
    assert retrato(a, b) == antes
    assert vigente(tmp_path) == c.name


# --------------------------------------------------------------------------
# A3: GET sem Last-Modified
# --------------------------------------------------------------------------


def test_get_sem_data_usa_a_do_head_para_o_irmao_e_nao_duplica_por_noite(
    tmp_path: Path,
) -> None:
    existente = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_ANTIGA, mtime=DEPOIS)
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS_TARDE, get=None)

    primeira = baixar(fonte, existente, force=True)
    assert primeira.name == f"{NOME}@20261222T151000.csv"
    arquivos = sorted(p.name for p in tmp_path.iterdir())

    # A fonte parada: nenhuma cópia nova, nem GET.
    gets = fonte.gets
    assert baixar(fonte, existente) == primeira
    assert sorted(p.name for p in tmp_path.iterdir()) == arquivos
    assert fonte.gets == gets


def test_sem_data_nenhuma_o_mesmo_conteudo_nao_e_gravado_de_novo(
    tmp_path: Path,
) -> None:
    gravar(tmp_path, f"{NOME}@20261221.csv", EDICAO_ANTIGA)
    nova = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_NOVA)
    fonte = Fonte(EDICAO_NOVA, sem_data=True)
    alvo = tmp_path / f"{NOME}@20261223.csv"  # o nome de hoje, calculado sem data

    for _ in range(3):  # três noites
        assert baixar(fonte, alvo, force=True) == nova
    assert sorted(p.name for p in tmp_path.iterdir() if p.is_file()) == sorted(
        [
            f"{NOME}@20261221.csv",
            f"{NOME}@20261221.csv.manifest.json",
            nova.name,
            f"{nova.name}.manifest.json",
        ]
    )


def test_data_do_plano_serve_ao_irmao_quando_o_get_e_o_head_nao_trazem(
    tmp_path: Path,
) -> None:
    import datetime as dt

    existente = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_ANTIGA, mtime=DEPOIS)
    fonte = Fonte(EDICAO_NOVA, sem_data=True)
    plano = dt.datetime(2026, 12, 22, 15, 10, 0, tzinfo=dt.UTC)
    with cliente(fonte) as c:
        resultado = c.download_with_manifest(
            URL,
            existente,
            source_id="cvm",
            dataset_id="x",
            producer="t",
            force=True,
            source_modified=plano,
            modified_source="header",
            target_for_last_modified=nome_pela_data(tmp_path),
        )
    assert resultado.name == f"{NOME}@20261222T151000.csv"


# --------------------------------------------------------------------------
# A4: dois processos no mesmo destino
# --------------------------------------------------------------------------


def test_outro_processo_grava_o_destino_no_meio_e_nada_e_sobrescrito(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    alvo = tmp_path / f"{NOME}@20261222.csv"
    real = os.link
    chamadas: list[str] = []

    def link_com_corrida(origem, destino, **kw):  # noqa: ANN001, ANN003, ANN202
        chamadas.append(str(destino))
        if len(chamadas) == 1:
            # Outro processo grava o destino depois que este decidiu que estava livre.
            Path(destino).write_bytes(TERCEIRA)
            os.utime(destino, (0, 1_700_000_000))  # uma edição antiga
        return real(origem, destino, **kw)

    monkeypatch.setattr(stamp_mod.os, "link", link_com_corrida)
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)

    resultado = baixar(fonte, alvo)

    assert alvo.read_bytes() == TERCEIRA  # o do outro processo, intacto
    assert resultado.name == f"{NOME}@20261222T035448.csv"
    assert resultado.read_bytes() == EDICAO_NOVA
    assert restos(tmp_path) == []


def test_outro_processo_grava_o_mesmo_conteudo_e_o_download_o_reconhece(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    alvo = tmp_path / f"{NOME}@20261222.csv"
    real = os.link
    primeira = []

    def link_com_corrida(origem, destino, **kw):  # noqa: ANN001, ANN003, ANN202
        if not primeira:
            primeira.append(1)
            Path(destino).write_bytes(EDICAO_NOVA)
        return real(origem, destino, **kw)

    monkeypatch.setattr(stamp_mod.os, "link", link_com_corrida)
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)
    assert baixar(fonte, alvo) == alvo
    assert sorted(p.name for p in tmp_path.iterdir() if p.is_file()) == [
        alvo.name,
        f"{alvo.name}.manifest.json",
    ]
    manifesto = read_manifest_sidecar(alvo)
    assert manifesto is not None and manifesto.sha256 == sha(EDICAO_NOVA)


def test_dois_downloads_simultaneos_no_mesmo_destino_guardam_os_dois(
    tmp_path: Path,
) -> None:
    alvo = tmp_path / f"{NOME}@20261222.csv"
    na_largada = threading.Barrier(2)
    resultados: dict[str, Path] = {}

    def trabalhar(rotulo: str, corpo: bytes) -> None:
        fonte = Fonte(corpo, head=DEPOIS, get=DEPOIS)
        primeira = []

        def destino(modificado):  # noqa: ANN001, ANN202
            if not primeira:  # os dois já decidiram "livre" antes de qualquer troca
                primeira.append(1)
                na_largada.wait(timeout=10)
            return nome_pela_data(tmp_path)(modificado)

        with HttpClient(attempts=1, transport=httpx2.MockTransport(fonte)) as c:
            resultados[rotulo] = c.download_with_manifest(
                URL,
                alvo,
                source_id="cvm",
                dataset_id="x",
                producer="t",
                target_for_last_modified=destino,
            )

    fios = [
        threading.Thread(target=trabalhar, args=("a", EDICAO_ANTIGA)),
        threading.Thread(target=trabalhar, args=("b", EDICAO_NOVA)),
    ]
    for f in fios:
        f.start()
    for f in fios:
        f.join(timeout=20)

    gravados = {p.read_bytes() for p in tmp_path.iterdir() if p.suffix == ".csv"}
    assert gravados == {EDICAO_ANTIGA, EDICAO_NOVA}
    assert resultados["a"] != resultados["b"]
    assert restos(tmp_path) == []


def test_sem_hard_link_a_troca_cai_para_o_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def sem_link(*a, **k):  # noqa: ANN002, ANN003, ANN202
        raise OSError(errno.EPERM, "sem hard link")

    monkeypatch.setattr(stamp_mod.os, "link", sem_link)
    alvo = tmp_path / f"{NOME}@20261222.csv"
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)
    assert baixar(fonte, alvo) == alvo
    assert alvo.read_bytes() == EDICAO_NOVA
    assert restos(tmp_path) == []


# --------------------------------------------------------------------------
# A5: dado íntegro com manifesto de outra edição
# --------------------------------------------------------------------------


def test_mesmo_conteudo_com_manifesto_de_outra_edicao_refaz_o_manifesto(
    tmp_path: Path,
) -> None:
    existente = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_NOVA, mtime=DEPOIS)
    sidecar = existente.with_name(f"{existente.name}.manifest.json")
    corpo = json.loads(sidecar.read_text())
    corpo["sha256"] = sha(EDICAO_ANTIGA)  # o manifesto é de outra edição
    corpo["size_bytes"] = len(EDICAO_ANTIGA)
    sidecar.write_text(json.dumps(corpo))
    fonte = Fonte(EDICAO_NOVA, head=DEPOIS, get=DEPOIS)

    assert baixar(fonte, existente, force=True) == existente

    manifesto = read_manifest_sidecar(existente)
    assert manifesto is not None
    assert manifesto.sha256 == sha(EDICAO_NOVA)
    assert manifesto.size_bytes == len(EDICAO_NOVA)
    assert existente.read_bytes() == EDICAO_NOVA


def test_terceira_edicao_do_dia_nao_sobrescreve_dado_integro_com_manifesto_alheio(
    tmp_path: Path,
) -> None:
    """O ZIP de `@D` é íntegro (abre), mas o manifesto é de outra edição, maior."""
    integro = zip_de("a;b\n1;2\n")
    existente = gravar(tmp_path, f"{NOME}@20261222.zip", integro, mtime=DEPOIS)
    sidecar = existente.with_name(f"{existente.name}.manifest.json")
    corpo = json.loads(sidecar.read_text())
    corpo["sha256"] = "0" * 64
    corpo["size_bytes"] = len(integro) + 5000
    sidecar.write_text(json.dumps(corpo))
    antes = existente.read_bytes()
    nova = zip_de("a;b\n9;9\n")
    fonte = Fonte(nova, head=DEPOIS_TARDE, get=DEPOIS_TARDE)
    url = "https://srv.test/dados/inf_diario_fi_2026-11.zip"
    with cliente(fonte) as c:
        resultado = c.download_with_manifest(
            url,
            existente,
            source_id="cvm",
            dataset_id="x",
            producer="t",
            force=True,
            expected_format="zip",
            target_for_last_modified=lambda m: tmp_path / f"{NOME}@{m:%Y%m%d}.zip",
        )
    assert existente.read_bytes() == antes
    assert resultado.name == f"{NOME}@20261222T151000.zip"
    assert resultado.read_bytes() == nova


def test_zip_truncado_com_prova_e_substituido(tmp_path: Path) -> None:
    integro = zip_de("a;b\n1;2\n")
    existente = gravar(tmp_path, f"{NOME}@20261222.zip", integro, mtime=DEPOIS)
    existente.write_bytes(integro[: len(integro) // 2])  # sem diretório central
    nova = zip_de("a;b\n9;9\n")
    fonte = Fonte(nova, head=DEPOIS, get=DEPOIS)
    with cliente(fonte) as c:
        resultado = c.download_with_manifest(
            "https://srv.test/dados/inf_diario_fi_2026-11.zip",
            existente,
            source_id="cvm",
            dataset_id="x",
            producer="t",
            force=True,
            expected_format="zip",
            target_for_last_modified=lambda m: tmp_path / f"{NOME}@{m:%Y%m%d}.zip",
        )
    assert resultado == existente
    assert existente.read_bytes() == nova


# --------------------------------------------------------------------------
# M1: o mesmo Last-Modified com um terceiro conteúdo
# --------------------------------------------------------------------------


def test_terceiro_conteudo_com_o_mesmo_last_modified_diz_os_dois_arquivos(
    tmp_path: Path,
) -> None:
    a = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_ANTIGA, mtime=DEPOIS)
    b = gravar(tmp_path, f"{NOME}@20261222T035448.csv", EDICAO_NOVA, mtime=DEPOIS)
    antes = retrato(a, b)
    fonte = Fonte(TERCEIRA, head=DEPOIS, get=DEPOIS)

    with pytest.raises(StorageError) as erro:
        baixar(fonte, a, force=True)

    msg = str(erro.value)
    assert a.name in msg or "@20261222.csv" in msg
    assert b.name in msg
    assert "move or rename" in msg
    assert retrato(a, b) == antes
    assert restos(tmp_path) == []


# --------------------------------------------------------------------------
# Sem a opção nada disso se aplica (o golden do download cobre o resto)
# --------------------------------------------------------------------------


def test_sem_a_opcao_o_ocupante_mais_novo_e_sobrescrito_como_sempre(
    tmp_path: Path,
) -> None:
    ocupante = gravar(tmp_path, f"{NOME}@20261222.csv", EDICAO_NOVA, mtime=ANTES)
    fonte = Fonte(EDICAO_ANTIGA, head=DEPOIS, get=DEPOIS)
    baixar(fonte, ocupante, ligado=False, force=True)
    assert ocupante.read_bytes() == EDICAO_ANTIGA
