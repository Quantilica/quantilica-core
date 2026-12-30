"""Sequências aleatórias de noites com o carimbo pelo download LIGADO.

Cada noite o servidor de mentira entrega uma situação: edição nova, fonte parada, nó
defasado (HEAD e GET com a data de uma edição velha), GET sem ``Last-Modified``, HEAD
defasado, o mesmo ``Last-Modified`` com outro conteúdo; e o disco sofre: dado apagado
com o manifesto mantido, queda entre o dado e o manifesto. Invariantes conferidas
depois de cada noite:

1. nenhum conteúdo já gravado some nem muda (um nome gravado guarda sempre os mesmos
   bytes), salvo o que o próprio teste apagou;
2. o manifesto de cada dado descreve esse dado (``sha256`` e tamanho), salvo o dado
   deixado por uma queda entre o dado e o manifesto, que só volta a ser descrito
   quando um download revisita o mesmo conteúdo (``victims``);
3. a versão vigente (``select_current``) é a de ``Last-Modified`` mais novo que o
   download recebeu e guardou (empate: a que chegou depois);
4. fonte parada por duas noites seguidas faz zero GET na segunda.
"""

from __future__ import annotations

import datetime as dt
import email.utils
import hashlib
import json
import os
import random
import re
from pathlib import Path
from typing import Any

import httpx2
import pytest

import quantilica.core.http_download as dl_mod
from quantilica.core.exceptions import StorageError
from quantilica.core.http import HttpClient
from quantilica.core.lake import select_current
from quantilica.core.manifests import read_manifest_sidecar

NOME = "inf_diario_fi_2026-11"
URL = f"https://srv.test/dados/{NOME}.csv"
INICIO = dt.datetime(2026, 12, 20, 0, 0, 1, tzinfo=dt.UTC)
HOJE = dt.date(2026, 12, 30)


def http_date(quando: dt.datetime | None) -> str | None:
    return None if quando is None else email.utils.format_datetime(quando, usegmt=True)


def sha(dado: bytes) -> str:
    return hashlib.sha256(dado).hexdigest()


class Noite:
    """O que a fonte entrega numa noite."""

    def __init__(
        self,
        corpo: bytes,
        head: dt.datetime | None,
        get: dt.datetime | None,
        rotulo: str,
    ) -> None:
        self.corpo, self.head, self.get, self.rotulo = corpo, head, get, rotulo

    def alvo(self, pasta: Path) -> Path:
        """O nome que o chamador monta com a data do HEAD (ou a de hoje)."""
        dia = self.head.date() if self.head is not None else HOJE
        return pasta / f"{NOME}@{dia:%Y%m%d}.csv"


class Servidor:
    def __init__(self, noite: Noite) -> None:
        self.noite = noite
        self.gets = 0

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        n = self.noite
        cab = {"Content-Length": str(len(n.corpo))}
        quando = n.head if request.method == "HEAD" else n.get
        if quando is not None:
            cab["Last-Modified"] = http_date(quando) or ""
        if request.method == "HEAD":
            return httpx2.Response(200, headers=cab)
        self.gets += 1
        return httpx2.Response(200, headers=cab, content=n.corpo)


class Mundo:
    def __init__(self, pasta: Path, rng: random.Random) -> None:
        self.pasta, self.rng = pasta, rng
        self.historia: list[tuple[dt.datetime, bytes]] = []
        self.proximo = 0
        self.vigentes: list[tuple[dt.datetime, int, str, str]] = []
        self.ordem = 0
        self.victims: set[str] = set()
        self.ultima: tuple[Noite, bool] | None = None
        self.lm_manifesto: dict[str, dt.datetime | None] = {}
        """O ``Last-Modified`` que o manifesto de cada versão (ou fantasma) registra."""
        self.reparados: set[str] = set()
        self.fantasmas: set[str] = set()
        """Versões cujo dado foi apagado e cujo manifesto ficou."""

    def lm_do_topo(self, dia: dt.datetime) -> dt.datetime | None:
        """O ``Last-Modified`` do manifesto da versão mais alta do dia."""
        nomes = [
            n
            for n in [*self.estado(), *self.fantasmas]
            if n.split("@")[1][:8] == f"{dia:%Y%m%d}"
        ]
        if not nomes:
            return None
        topo = list(select_current(nomes))[0]
        if topo in self.victims:
            return None
        return self.lm_manifesto.get(topo)

    # -- a fonte ------------------------------------------------------------
    def novo_corpo(self) -> bytes:
        self.proximo += 1
        return (
            b"a;b\n" + b"1;2\n" * self.rng.randint(1, 40) + f"{self.proximo}\n".encode()
        )

    def sortear(self) -> Noite:
        r = self.rng
        atual = self.historia[-1] if self.historia else None
        escolhas = ["novo", "novo", "novo_mesmo_dia", "parado", "defasado", "sem_lm"]
        escolhas += ["head_defasado", "mesmo_lm", "sem_data", "volta", "volta"]
        escolhas += ["get_defasado", "get_defasado"]
        escolha = r.choice(escolhas) if atual is not None else "novo"
        if escolha in ("novo", "novo_mesmo_dia") or atual is None:
            salto = (
                r.randint(1, 3600 * 12)
                if escolha == "novo_mesmo_dia"
                else r.randint(3600, 3600 * 30)
            )
            base = atual[0] if atual else INICIO
            quando = base + dt.timedelta(seconds=salto)
            corpo = self.novo_corpo()
            self.historia.append((quando, corpo))
            return Noite(corpo, quando, quando, escolha)
        quando, corpo = atual
        if escolha == "parado":
            return Noite(corpo, quando, quando, escolha)
        if escolha == "defasado":
            velha = r.choice(self.historia)
            return Noite(velha[1], velha[0], velha[0], escolha)
        if escolha == "sem_lm":
            return Noite(corpo, quando, None, escolha)
        if escolha == "head_defasado":
            velha = r.choice(self.historia)
            return Noite(corpo, velha[0], quando, escolha)
        if escolha == "get_defasado":
            # o HEAD já vê a edição nova; o GET cai numa réplica que serve uma velha
            velha = r.choice(self.historia)
            novo = quando + dt.timedelta(seconds=r.randint(1, 3600 * 8))
            return Noite(velha[1], novo, velha[0], escolha)
        if escolha == "volta":
            # a fonte volta a uma edição anterior, com a data nova
            velha = r.choice(self.historia)[1]
            novo = quando + dt.timedelta(seconds=r.randint(1, 3600 * 20))
            self.historia.append((novo, velha))
            return Noite(velha, novo, novo, escolha)
        if escolha == "mesmo_lm":
            novo = self.novo_corpo()
            self.historia.append((quando, novo))
            return Noite(novo, quando, quando, escolha)
        # sem_data: só com um conteúdo que já está no disco
        no_disco = {sha(f.read_bytes()) for f in self.dados()}
        if sha(corpo) in no_disco:
            return Noite(corpo, None, None, escolha)
        return Noite(corpo, quando, quando, "parado")

    # -- o disco ------------------------------------------------------------
    def dados(self) -> list[Path]:
        return sorted(
            p
            for p in self.pasta.iterdir()
            if p.is_file() and p.suffix == ".csv" and not p.name.startswith(".")
        )

    def estado(self) -> dict[str, str]:
        return {p.name: sha(p.read_bytes()) for p in self.dados()}

    # -- uma noite ----------------------------------------------------------
    def rodar(
        self, noite: Noite, *, queda: bool = False
    ) -> tuple[Path | None, int, bool]:
        servidor = Servidor(noite)
        alvo = noite.alvo(self.pasta)

        def destino(modificado: dt.datetime) -> Path:
            return self.pasta / f"{NOME}@{modificado.date():%Y%m%d}.csv"

        original = dl_mod._write_manifest
        if queda:

            def cair(*a: Any, **k: Any) -> None:
                raise RuntimeError("queda entre o dado e o manifesto")

            dl_mod._write_manifest = cair  # type: ignore[assignment]
        try:
            with HttpClient(
                attempts=1,
                retry_base_delay=0.0,
                transport=httpx2.MockTransport(servidor),
            ) as c:
                caminho = c.download_with_manifest(
                    URL,
                    alvo,
                    source_id="cvm",
                    dataset_id="x",
                    producer="t",
                    target_for_last_modified=destino,
                )
            return caminho, servidor.gets, False
        except StorageError:
            return None, servidor.gets, True
        except RuntimeError:
            return None, servidor.gets, False
        finally:
            dl_mod._write_manifest = original  # type: ignore[assignment]


def conferir(
    mundo: Mundo,
    antes: dict[str, str],
    noite: Noite,
    caminho: Path | None,
    gets: int,
    sem_nome_livre: bool,
) -> None:
    depois = mundo.estado()
    # o conteúdo que a fonte entregou e ficou (ou já estava) no caminho devolvido tem
    # de ter o manifesto certo: um manifesto divergente é refeito
    if (
        caminho is not None
        and gets > 0
        and caminho.name in depois
        and depois[caminho.name] == sha(noite.corpo)
    ):
        manifesto = read_manifest_sidecar(caminho)
        assert manifesto is not None and manifesto.sha256 == depois[caminho.name], (
            f"{noite.rotulo}: manifesto de {caminho.name} não foi refeito"
        )
    # 1. nada que estava gravado mudou ou sumiu
    for nome, digest in antes.items():
        assert depois.get(nome) == digest, f"{noite.rotulo}: {nome} mudou ou sumiu"
    # 2. manifesto descreve o dado
    for arquivo in mundo.dados():
        manifesto = read_manifest_sidecar(arquivo)
        if manifesto is None:
            if arquivo.name not in mundo.victims:
                raise AssertionError(f"{arquivo.name} sem manifesto")
            continue
        ok = (
            manifesto.sha256 == depois[arquivo.name]
            and manifesto.size_bytes == arquivo.stat().st_size
        )
        if ok:
            mundo.victims.discard(arquivo.name)
        else:
            assert arquivo.name in mundo.victims, (
                f"{noite.rotulo}: manifesto de {arquivo.name} não descreve o dado"
            )


def registrar(
    mundo: Mundo, antes: dict[str, str], noite: Noite, caminho: Path | None, gets: int
) -> None:
    """Atualiza o modelo do que foi recebido e guardado (para a invariante 3)."""
    if gets == 0:
        return
    conhecida = noite.get or noite.head
    if conhecida is None:
        return
    depois = mundo.estado()
    mundo.ordem += 1
    novos = [n for n in depois if n not in antes]
    for nome in novos:
        if depois[nome] == sha(noite.corpo):
            mundo.vigentes.append((conhecida, mundo.ordem, depois[nome], nome))
            mundo.lm_manifesto[nome] = noite.get
    if (
        caminho is not None
        and not novos
        and depois.get(caminho.name) == sha(noite.corpo)
    ):
        if caminho.name in mundo.reparados:
            mundo.lm_manifesto[caminho.name] = noite.get
        # mesmo conteúdo reconfirmado: a data nova vale para ele
        mundo.vigentes = [
            (max(lm, conhecida), mundo.ordem, h, n)
            if n == caminho.name
            else (lm, o, h, n)
            for lm, o, h, n in mundo.vigentes
        ]


def vigente_esperado(mundo: Mundo) -> str | None:
    existentes = mundo.estado()
    candidatos = [e for e in mundo.vigentes if e[3] in existentes]
    if not candidatos:
        return None
    return max(candidatos, key=lambda e: (e[0], e[1]))[2]


@pytest.mark.parametrize("semente", range(100))
def test_sequencias_aleatorias_com_o_carimbo_ligado(
    tmp_path: Path, semente: int
) -> None:
    rng = random.Random(semente)
    mundo = Mundo(tmp_path, rng)
    for _ in range(22):
        # eventos do disco
        if mundo.dados() and rng.random() < 0.08:
            vitima = rng.choice(mundo.dados())
            vitima.unlink()  # o dado some, o manifesto fica (retenção só do sidecar)
            mundo.vigentes = [e for e in mundo.vigentes if e[3] != vitima.name]
            mundo.fantasmas.add(vitima.name)
        if mundo.dados() and rng.random() < 0.08:
            # o manifesto de um dado íntegro passa a descrever outra edição
            alvo_div = rng.choice(mundo.dados())
            if alvo_div.name not in mundo.victims and read_manifest_sidecar(alvo_div):
                sidecar = alvo_div.with_name(f"{alvo_div.name}.manifest.json")
                corpo = json.loads(sidecar.read_text())
                corpo["sha256"] = "f" * 64
                sidecar.write_text(json.dumps(corpo))
                mundo.victims.add(alvo_div.name)
                mundo.reparados.add(alvo_div.name)
        noite = mundo.sortear()
        antes = mundo.estado()
        dia_stale = None
        if noite.get is not None:
            topo_lm = mundo.lm_do_topo(noite.get)
            if topo_lm is not None and noite.get < topo_lm:
                dia_stale = noite.get
        queda = rng.random() < 0.08
        caminho, gets, sem_nome_livre = mundo.rodar(noite, queda=queda)
        if queda:
            for arquivo in mundo.dados():
                manifesto = read_manifest_sidecar(arquivo)
                if manifesto is None or manifesto.sha256 != sha(arquivo.read_bytes()):
                    mundo.victims.add(arquivo.name)
        conferir(mundo, antes, noite, caminho, gets, sem_nome_livre)
        if dia_stale is not None and not queda:
            # uma edição mais velha que a versão mais alta do dia não cria arquivo
            dia = f"{dia_stale:%Y%m%d}"
            criados = [n for n in mundo.estado() if n not in antes]
            assert not [n for n in criados if n.split("@")[1][:8] == dia], (
                f"semente {semente}: {noite.rotulo} gravou uma edição velha {criados}"
            )
        registrar(mundo, antes, noite, caminho, gets)
        # 3. a vigente é a de Last-Modified mais novo recebido e guardado
        esperado = vigente_esperado(mundo)
        if esperado is not None and not mundo.victims:
            nomes = list(mundo.estado())
            if nomes:
                atual = list(select_current(nomes))[0]
                assert mundo.estado()[atual] == esperado, (
                    f"semente {semente}, noite {noite.rotulo}: vigente errada"
                )
        # 4. fonte parada por duas noites: zero GET na segunda
        ok_idle = (
            not queda
            and not sem_nome_livre
            and caminho is not None
            and noite.rotulo not in ("sem_data", "head_defasado", "get_defasado")
        )
        if ok_idle:
            _, gets2, _ = mundo.rodar(noite)
            assert gets2 == 0, f"semente {semente}: {noite.rotulo} baixou de novo"
        elif queda:
            continue
    # nenhum temporário ficou
    assert not [p for p in tmp_path.iterdir() if re.search(r"\.tmp$", p.name)]
    assert not [p for p in tmp_path.iterdir() if p.name.startswith(".")]


def test_a_propriedade_nao_e_vazia(tmp_path: Path) -> None:
    """A suíte de sequências exercita de fato mais de um nome por dia."""
    rng = random.Random(3)
    mundo = Mundo(tmp_path, rng)
    for _ in range(30):
        noite = mundo.sortear()
        mundo.rodar(noite)
    nomes = list(mundo.estado())
    assert any("T" in n.split("@")[1] for n in nomes)
    os.sync()


# --------------------------------------------------------------------------
# Com a opção desligada o comportamento é o de sempre
# --------------------------------------------------------------------------


@pytest.mark.parametrize("semente", range(30))
def test_sem_a_opcao_segue_o_modelo_do_comportamento_antigo(
    tmp_path: Path, semente: int
) -> None:
    """Sem ``target_for_last_modified``: HEAD, GET só se defasado, troca no mesmo nome.

    Modelo do que o cliente sempre fez: o alvo pedido é o único arquivo (mais o seu
    manifesto); o GET só acontece se o arquivo falta, tem tamanho diferente do
    ``Content-Length`` ou o mtime é anterior ao ``Last-Modified`` do HEAD; o conteúdo
    novo SUBSTITUI o antigo no mesmo nome e o manifesto o descreve.
    """
    rng = random.Random(1000 + semente)
    alvo = tmp_path / f"{NOME}@20261222.csv"
    base = INICIO
    corpo_no_disco: bytes | None = None
    mtime_no_disco: dt.datetime | None = None
    for _ in range(25):
        base += dt.timedelta(seconds=rng.randint(0, 3600 * 8))
        corpo = b"a;b\n" + b"1;2\n" * rng.randint(1, 5) + f"{rng.random()}\n".encode()
        tem_data = rng.random() < 0.85
        noite = Noite(
            corpo, base if tem_data else None, base if tem_data else None, "x"
        )
        servidor = Servidor(noite)
        defasado = (
            corpo_no_disco is None
            or len(corpo_no_disco) != len(corpo)
            or (
                tem_data
                and mtime_no_disco is not None
                and mtime_no_disco < base - dt.timedelta(seconds=1)
            )
        )
        with HttpClient(
            attempts=1, retry_base_delay=0.0, transport=httpx2.MockTransport(servidor)
        ) as c:
            caminho = c.download_with_manifest(
                URL, alvo, source_id="cvm", dataset_id="x", producer="t"
            )
        assert caminho == alvo
        assert servidor.gets == (1 if defasado else 0)
        if defasado:
            corpo_no_disco = corpo
            mtime_no_disco = base if tem_data else None
            if not tem_data:
                mtime_no_disco = dt.datetime.fromtimestamp(
                    alvo.stat().st_mtime, tz=dt.UTC
                )
        assert alvo.read_bytes() == corpo_no_disco
        manifesto = read_manifest_sidecar(alvo)
        assert manifesto is not None and manifesto.sha256 == sha(corpo_no_disco)
        assert sorted(p.name for p in tmp_path.iterdir()) == [
            alvo.name,
            f"{alvo.name}.manifest.json",
        ]
