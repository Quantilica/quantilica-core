"""Download idêntico confirma também o sidecar irmão que descreve a URL final.

Cenário real: a fonte renomeou o arquivo e o nome antigo passou a responder 301
para o novo. A versão guardada (a única com dado) veio do endereço antigo e o
sidecar dela guarda esse endereço; o sidecar que descreve o endereço novo é de um
irmão sem dado (mesma chave lógica e mesma extensão). Quem planeja a rodada
seguinte procura a confirmação pelo endereço final, então o ``verified_at``
precisa chegar a esse irmão, e só a ele.
"""

import datetime as dt
import hashlib
import json
import logging
import os
from pathlib import Path

import httpx2
import pytest

import quantilica.core.http as http_mod
import quantilica.core.lake as lake_mod
from quantilica.core.exceptions import StorageError
from quantilica.core.http import HttpClient

ANTIGA = "https://example.test/dados/arquivo_abr_2026.csv"
FINAL = "https://example.test/dados/arquivo-abr.csv"
CONTEUDO = b"a;b\n1;2\n"
SHA = hashlib.sha256(CONTEUDO).hexdigest()
OUTRO_SHA = hashlib.sha256(b"a;b\n3;4\n").hexdigest()
MTIME_NS = 1_700_000_000_000_000_000
"""O mtime fixo dos sidecars: o carimbo não pode mexer nele."""


def _fonte_renomeada(request: httpx2.Request) -> httpx2.Response:
    """O nome antigo responde 301 para o novo; o novo entrega o arquivo."""
    if request.url.path.endswith("arquivo_abr_2026.csv"):
        return httpx2.Response(301, headers={"Location": FINAL})
    headers = {"Content-Length": str(len(CONTEUDO))}
    if request.method == "HEAD":
        return httpx2.Response(200, headers=headers)
    return httpx2.Response(200, content=CONTEUDO, headers=headers)


def _sidecar(
    pasta: Path,
    nome: str,
    *,
    url: str,
    sha: str = SHA,
    fetched: object = "2026-11-02T10:00:00Z",
    requested: str | None = None,
    dado: bool = False,
    marca: str = "teste",
) -> Path:
    """Grava ``<nome>.manifest.json`` (e o dado, se ``dado``) e devolve o sidecar."""
    pasta.mkdir(parents=True, exist_ok=True)
    corpo = {
        "manifest_version": 2,
        "source_id": "fonte",
        "dataset_id": "conjunto",
        "producer": marca,
        "sha256": sha,
        "size_bytes": len(CONTEUDO),
        "url": url,
        # Como nos sidecars gravados antes dos metadados da origem: ``null``.
        "source_meta": {"requested_url": requested} if requested else None,
    }
    if fetched is not None:
        corpo["fetched_at"] = fetched
    if dado:
        (pasta / nome).write_bytes(CONTEUDO)
    sidecar = pasta / f"{nome}.manifest.json"
    sidecar.write_text(json.dumps(corpo, indent=2, sort_keys=True), encoding="utf-8")
    os.utime(sidecar, ns=(MTIME_NS, MTIME_NS))
    return sidecar


def _grupo(pasta: Path) -> dict[str, Path]:
    """Os 16 sidecars de um item renomeado (mesma chave e extensão).

    O legado ``arquivo.csv`` (o único com dado, sem ``@``) e 14 irmãos de novembro
    guardam o endereço antigo; o irmão de 03/12 guarda o endereço novo.
    """
    grupo = {
        "legado": _sidecar(
            pasta,
            "arquivo.csv",
            url=ANTIGA,
            requested=ANTIGA,
            fetched="2026-10-06T08:57:55Z",
            dado=True,
        )
    }
    for dia in range(4, 18):
        grupo[f"antigo{dia:02d}"] = _sidecar(
            pasta,
            f"arquivo@202611{dia:02d}.csv",
            url=ANTIGA,
            fetched=f"2026-11-{dia:02d}T09:00:00Z",
        )
    grupo["final"] = _sidecar(
        pasta, "arquivo@20261203.csv", url=FINAL, fetched="2026-12-03T07:45:23Z"
    )
    return grupo


def _baixa(pasta: Path, url: str = ANTIGA) -> Path:
    """Um novo download do item, com a deduplicação por sha256 ligada."""
    client = HttpClient(attempts=1, transport=httpx2.MockTransport(_fonte_renomeada))
    return client.download_with_manifest(
        url,
        pasta / "arquivo@20261219.csv",
        source_id="fonte",
        dataset_id="conjunto",
        producer="teste",
        deduplicate_by_sha256=True,
    )


def _carimbo(sidecar: Path) -> str | None:
    return json.loads(sidecar.read_text(encoding="utf-8")).get("verified_at")


def _carimbados(grupo: dict[str, Path]) -> set[str]:
    return {nome for nome, sidecar in grupo.items() if _carimbo(sidecar)}


def _instantaneo(grupo: dict[str, Path]) -> dict[str, tuple[bytes, int]]:
    """Bytes e mtime de cada sidecar: o que não pode mudar fica igual."""
    return {
        nome: (sidecar.read_bytes(), sidecar.stat().st_mtime_ns)
        for nome, sidecar in grupo.items()
    }


def _observacao(pasta: Path, url: str, tamanho: int) -> dt.datetime | None:
    """A última observação de ``url`` que quem planeja acharia nos sidecars.

    A regra de quem planeja a rodada seguinte: o sidecar descreve a URL pelo
    ``url`` ou pelo ``source_meta.requested_url`` e tem o ``size_bytes`` do item;
    vale o maior entre ``verified_at`` e ``fetched_at``.
    """
    melhor = None
    for sidecar in pasta.glob("*.manifest.json"):
        corpo = json.loads(sidecar.read_text(encoding="utf-8"))
        meta = corpo.get("source_meta") or {}
        if corpo["size_bytes"] != tamanho:
            continue
        if url not in (corpo["url"], meta.get("requested_url")):
            continue
        for chave in ("verified_at", "fetched_at"):
            if corpo.get(chave):
                momento = dt.datetime.fromisoformat(corpo[chave].replace("Z", "+00:00"))
                melhor = momento if melhor is None else max(melhor, momento)
    return melhor


def _espia_carimbos(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    """Registra cada alvo que ``mark_sidecar_verified`` recebe e segue o real."""
    real = http_mod.mark_sidecar_verified
    alvos: list[Path] = []

    def espia(alvo, **kwargs):
        alvos.append(Path(alvo))
        return real(alvo, **kwargs)

    monkeypatch.setattr(http_mod, "mark_sidecar_verified", espia)
    return alvos


def test_cas_sha256_carimba_o_irmao_da_url_final_quando_o_mantido_tem_a_url_antiga(
    tmp_path,
):
    """O cenário real: legado com a URL antiga e o irmão ``@`` com a URL final.

    O nome antigo responde 301 para o novo. O carimbo vai à versão mantida (o
    legado) e ao irmão que descreve a URL final: 2 dos 16 sidecars do item.
    """
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    antes = _instantaneo(grupo)
    # O item hoje: o tamanho e a URL final que a verificação do item registra.
    assert _observacao(pasta, FINAL, len(CONTEUDO)) == dt.datetime(
        2026, 12, 3, 7, 45, 23, tzinfo=dt.UTC
    )
    inicio = dt.datetime.now(dt.UTC).replace(microsecond=0)

    mantido = _baixa(pasta)

    assert mantido == pasta / "arquivo.csv"
    assert not (pasta / "arquivo@20261219.csv").exists()
    assert len(grupo) == 16
    assert _carimbados(grupo) == {"legado", "final"}
    # Nada mais muda: os outros 14 ficam byte a byte e com o mesmo mtime.
    depois = _instantaneo(grupo)
    for nome in set(grupo) - {"legado", "final"}:
        assert depois[nome] == antes[nome], nome
    # O irmão ganha só o ``verified_at``; mtime preservado.
    corpo = json.loads(grupo["final"].read_text(encoding="utf-8"))
    carimbo = dt.datetime.fromisoformat(corpo.pop("verified_at").replace("Z", "+00:00"))
    assert carimbo >= inicio
    assert corpo == json.loads(antes["final"][0])
    assert depois["final"][1] == MTIME_NS
    # O que quem planeja lê: a URL final foi observada agora.
    observada = _observacao(pasta, FINAL, len(CONTEUDO))
    assert observada is not None and observada >= inicio


def test_cas_sha256_so_o_irmao_mais_recente_da_url_final_e_carimbado(tmp_path):
    """O mais recente é o de maior ``fetched_at``, não o de maior ``@AAAAMMDD``."""
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    grupo["final_novo"] = _sidecar(
        pasta, "arquivo@20261201.csv", url=FINAL, fetched="2026-12-10T07:00:00Z"
    )
    grupo["final_velho"] = _sidecar(
        pasta, "arquivo@20261215.csv", url=FINAL, fetched="2026-11-30T07:00:00Z"
    )
    # Mais novo que todos, mas é do endereço antigo: não descreve a URL final.
    grupo["antigo_novissimo"] = _sidecar(
        pasta, "arquivo@20261211.csv", url=ANTIGA, fetched="2026-12-11T07:00:00Z"
    )

    _baixa(pasta)

    assert _carimbados(grupo) == {"legado", "final_novo"}


@pytest.mark.parametrize("fetched", [None, "nao-e-uma-data", 20261203])
def test_cas_sha256_irmao_sem_fetched_at_valido_perde_para_o_datado(tmp_path, fetched):
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    grupo["sem_data"] = _sidecar(
        pasta, "arquivo@20261215.csv", url=FINAL, fetched=fetched
    )

    _baixa(pasta)

    assert _carimbados(grupo) == {"legado", "final"}


@pytest.mark.parametrize("fetched", [None, "nao-e-uma-data", 20261203])
def test_cas_sha256_irmao_sem_fetched_at_valido_vale_quando_e_o_unico(
    tmp_path, fetched
):
    pasta = tmp_path / "ds"
    legado = _sidecar(pasta, "arquivo.csv", url=ANTIGA, requested=ANTIGA, dado=True)
    irmao = _sidecar(pasta, "arquivo@20261203.csv", url=FINAL, fetched=fetched)

    _baixa(pasta)

    assert _carimbo(legado) and _carimbo(irmao)


def test_cas_sha256_irmao_que_descreve_a_url_pelo_requested_url_tambem_vale(tmp_path):
    pasta = tmp_path / "ds"
    legado = _sidecar(pasta, "arquivo.csv", url=ANTIGA, requested=ANTIGA, dado=True)
    irmao = _sidecar(
        pasta,
        "arquivo@20261203.csv",
        url="https://example.test/dados/outro-destino.csv",
        requested=FINAL,
    )

    _baixa(pasta)

    assert _carimbo(legado) and _carimbo(irmao)


INTRUSOS = {
    "outro_sha": {"nome": "arquivo@20261215.csv", "sha": OUTRO_SHA},
    "outra_chave_com_o_mesmo_prefixo": {"nome": "arquivo_2@20261215.csv"},
    "outra_chave": {"nome": "outro@20261215.csv"},
    "outra_extensao": {"nome": "arquivo@20261215.xlsx"},
}
"""Sidecars da URL final, mais novos que o irmão certo, que não são irmãos dele."""


@pytest.mark.parametrize("intruso", INTRUSOS)
def test_cas_sha256_irmao_de_outro_sha_chave_ou_extensao_nao_e_carimbado(
    tmp_path, intruso
):
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    grupo[intruso] = _sidecar(
        pasta, url=FINAL, fetched="2026-12-15T07:00:00Z", **INTRUSOS[intruso]
    )

    _baixa(pasta)

    assert _carimbados(grupo) == {"legado", "final"}


@pytest.mark.parametrize("como", ["url", "requested_url"])
def test_cas_sha256_mantido_que_ja_descreve_a_url_nao_escreve_em_irmaos(
    tmp_path, monkeypatch, como
):
    """O download já veio do endereço do mantido: nenhuma escrita a mais."""
    pasta = tmp_path / "ds"
    por_url = {"url": FINAL, "requested": ANTIGA}
    por_requested = {"url": ANTIGA, "requested": FINAL}
    grupo = {
        "legado": _sidecar(
            pasta,
            "arquivo.csv",
            dado=True,
            fetched="2026-10-06T08:57:55Z",
            **(por_url if como == "url" else por_requested),
        )
    }
    for dia in range(4, 18):
        grupo[f"irmao{dia:02d}"] = _sidecar(
            pasta,
            f"arquivo@202611{dia:02d}.csv",
            url=FINAL,
            requested=FINAL,
            fetched=f"2026-11-{dia:02d}T09:00:00Z",
        )
    antes = _instantaneo(grupo)
    alvos = _espia_carimbos(monkeypatch)

    mantido = _baixa(pasta, FINAL)

    assert mantido == pasta / "arquivo.csv"
    assert alvos == [pasta / "arquivo.csv"]
    assert _carimbados(grupo) == {"legado"}
    depois = _instantaneo(grupo)
    for nome in set(grupo) - {"legado"}:
        assert depois[nome] == antes[nome], nome


def test_cas_sha256_falha_ao_carimbar_o_irmao_nao_derruba_o_download(
    tmp_path, monkeypatch, caplog
):
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    real = http_mod.mark_sidecar_verified

    def instavel(alvo, **kwargs):
        if Path(alvo).name == "arquivo@20261203.csv":
            # O erro da gravação atômica num disco cheio ou só de leitura.
            raise StorageError("disco cheio")
        return real(alvo, **kwargs)

    monkeypatch.setattr(http_mod, "mark_sidecar_verified", instavel)

    with caplog.at_level(logging.WARNING):
        mantido = _baixa(pasta)

    assert mantido == pasta / "arquivo.csv"
    assert not (pasta / "arquivo@20261219.csv").exists()
    assert _carimbados(grupo) == {"legado"}  # o mantido foi; o irmão falhou
    avisos = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(avisos) == 1
    assert "arquivo@20261203.csv" in avisos[0] and "disco cheio" in avisos[0]


def test_cas_sha256_falha_ao_varrer_a_pasta_nao_derruba_o_download(
    tmp_path, monkeypatch, caplog
):
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)

    def sem_acesso(*_args):
        raise PermissionError("pasta sem acesso")

    monkeypatch.setattr(http_mod, "_newest_sibling_describing", sem_acesso)

    with caplog.at_level(logging.WARNING):
        mantido = _baixa(pasta)

    assert mantido == pasta / "arquivo.csv"
    assert _carimbados(grupo) == {"legado"}
    avisos = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(avisos) == 1
    assert "arquivo.csv" in avisos[0] and "pasta sem acesso" in avisos[0]


def test_cas_sha256_legado_sem_manifesto_nao_ganha_sidecar_e_o_irmao_e_carimbado(
    tmp_path,
):
    pasta = tmp_path / "ds"
    pasta.mkdir()
    (pasta / "arquivo.csv").write_bytes(CONTEUDO)  # legado sem manifesto
    irmao = _sidecar(pasta, "arquivo@20261203.csv", url=FINAL)

    mantido = _baixa(pasta)

    assert mantido == pasta / "arquivo.csv"
    assert not (pasta / "arquivo.csv.manifest.json").exists()
    assert _carimbo(irmao)


def test_cas_sha256_sem_irmao_da_url_final_acrescenta_a_url_as_confirmadas(
    tmp_path, caplog
):
    """Nenhum sidecar descreve a URL final: o mantido a guarda em ``confirmed_urls``.

    É o caso do endereço novo para conteúdo já guardado: o ``url`` e o
    ``source_meta`` do mantido (quem capturou o quê) não mudam; os outros 14
    sidecars ficam byte a byte.
    """
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    sem_final = {nome: s for nome, s in grupo.items() if nome != "final"}
    grupo["final"].unlink()
    antes = _instantaneo(sem_final)
    corpo_antes = json.loads(grupo["legado"].read_text(encoding="utf-8"))
    inicio = dt.datetime.now(dt.UTC).replace(microsecond=0)

    with caplog.at_level(logging.INFO):
        mantido = _baixa(pasta)

    assert mantido == pasta / "arquivo.csv"
    assert _carimbados(sem_final) == {"legado"}
    depois = _instantaneo(sem_final)
    for nome in set(sem_final) - {"legado"}:
        assert depois[nome] == antes[nome], nome
    corpo = json.loads(grupo["legado"].read_text(encoding="utf-8"))
    confirmadas = corpo.pop("confirmed_urls")
    assert list(confirmadas) == [FINAL]
    confirmada = dt.datetime.fromisoformat(confirmadas[FINAL].replace("Z", "+00:00"))
    assert confirmada >= inicio
    corpo.pop("verified_at")
    # O que o download já enriquecia continua; o endereço da captura não muda.
    assert corpo.pop("source_meta")["requested_url"] == ANTIGA
    corpo_antes.pop("source_meta")
    assert corpo == corpo_antes
    assert corpo["url"] == ANTIGA
    assert depois["legado"][1] == MTIME_NS
    sobre_a_url = [
        r
        for r in caplog.records
        if r.name == http_mod.__name__
        and r.levelno >= logging.INFO
        and FINAL in r.getMessage()
    ]
    assert not sobre_a_url


def test_cas_sha256_url_confirmada_e_renovada_na_rodada_seguinte(tmp_path):
    """A segunda confirmação pela mesma URL só avança o horário dela."""
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    grupo["final"].unlink()
    _baixa(pasta)
    legado = grupo["legado"]
    corpo = json.loads(legado.read_text(encoding="utf-8"))
    corpo["confirmed_urls"][FINAL] = "2026-12-01T00:00:00Z"
    legado.write_text(json.dumps(corpo), encoding="utf-8")

    _baixa(pasta)

    novo = json.loads(legado.read_text(encoding="utf-8"))
    assert list(novo["confirmed_urls"]) == [FINAL]
    assert novo["confirmed_urls"][FINAL] > "2026-12-01T00:00:00Z"
    assert novo["url"] == ANTIGA


def test_cas_sha256_mantido_de_outro_sha_nao_recebe_a_url_confirmada(tmp_path, caplog):
    """Sidecar nunca descreve dado diferente: sem o mesmo sha256, só a linha de log."""
    pasta = tmp_path / "ds"
    legado = _sidecar(pasta, "arquivo.csv", url=ANTIGA, sha=OUTRO_SHA, dado=True)
    antes = legado.read_bytes()

    with caplog.at_level(logging.INFO):
        http_mod._mark_verified_sibling_for_url(
            pasta / "arquivo.csv", SHA, FINAL, logging.getLogger(http_mod.__name__)
        )

    assert legado.read_bytes() == antes
    linhas = [
        r.getMessage()
        for r in caplog.records
        if r.name == http_mod.__name__
        and r.levelno == logging.INFO
        and FINAL in r.getMessage()
    ]
    assert len(linhas) == 1


def test_cas_sha256_falha_ao_gravar_a_url_confirmada_nao_derruba_o_download(
    tmp_path, monkeypatch
):
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    grupo["final"].unlink()

    def quebra(*args, **kwargs):
        raise OSError("disco cheio")

    monkeypatch.setattr(http_mod, "mark_sidecar_url_confirmed", quebra)

    assert _baixa(pasta) == pasta / "arquivo.csv"


@pytest.mark.parametrize(
    "corpo",
    [b"{nao e json", b"[]", b'"texto"', b"null", b"\xff\xfe\x00"],
    ids=["json_quebrado", "lista", "texto", "nulo", "nao_utf8"],
)
def test_cas_sha256_sidecar_ilegivel_de_irmao_e_ignorado(tmp_path, corpo):
    pasta = tmp_path / "ds"
    grupo = _grupo(pasta)
    ruim = pasta / "arquivo@20261215.csv.manifest.json"
    ruim.write_bytes(corpo)

    _baixa(pasta)

    assert _carimbados(grupo) == {"legado", "final"}
    assert ruim.read_bytes() == corpo


def _pasta_grande(pasta: Path) -> dict[str, Path]:
    """O grupo do item no meio de centenas de sidecars que não são irmãos dele."""
    grupo = _grupo(pasta)
    for i in range(150):
        _sidecar(pasta, f"outro{i:03d}@20261203.csv", url=FINAL, marca="NAO-LER")
        _sidecar(pasta, f"arquivo_{i:03d}@20261203.csv", url=FINAL, marca="NAO-LER")
        _sidecar(pasta, f"arquivo@2026120{i % 10}.xlsx", url=FINAL, marca="NAO-LER")
    return grupo


def test_cas_sha256_nao_le_o_json_de_sidecars_de_outras_chaves_ou_extensoes(
    tmp_path, monkeypatch
):
    pasta = tmp_path / "ds"
    grupo = _pasta_grande(pasta)
    lidos: list[str] = []
    real = json.loads

    def espia(texto, *args, **kwargs):
        lidos.append(str(texto))
        return real(texto, *args, **kwargs)

    monkeypatch.setattr(json, "loads", espia)

    _baixa(pasta)

    assert _carimbados(grupo) == {"legado", "final"}
    assert lidos  # a espia vê as leituras
    assert not [texto for texto in lidos if "NAO-LER" in texto]


def test_cas_sha256_so_calcula_a_chave_de_nomes_que_comecam_por_ela(
    tmp_path, monkeypatch
):
    """A varredura corta pelo prefixo do nome antes do cálculo da chave lógica."""
    pasta = tmp_path / "ds"
    grupo = _pasta_grande(pasta)
    calculadas: list[str] = []
    real = lake_mod.file_key

    def espia(nome):
        calculadas.append(str(getattr(nome, "name", nome)))
        return real(nome)

    monkeypatch.setattr(lake_mod, "file_key", espia)

    _baixa(pasta)

    assert _carimbados(grupo) == {"legado", "final"}
    assert calculadas  # a espia vê as chamadas
    assert not [nome for nome in calculadas if nome.startswith("outro")]
