"""A extração passa por uma pasta provisória: o destino só muda quando ela termina."""

from __future__ import annotations

import bz2
import copy
import errno
import io
import os
import pickle
import shutil
import subprocess
import tarfile
import threading
import warnings
import zipfile
from pathlib import Path

import pytest

from quantilica.core import files_extract
from quantilica.core.exceptions import (
    CorruptPayloadError,
    QuantilicaError,
    StorageError,
)
from quantilica.core.files import check_payload, decompress_archive
from quantilica.core.lake_profile import lake_parquet_files
from quantilica.core.storage import BaseDataRepository, LocalStorage

DADO = b"a;b\n" + b"1;2\n" * 2000
posix = pytest.mark.skipif(os.name == "nt", reason="permissões e symlinks POSIX")
nao_root = pytest.mark.skipif(
    not hasattr(os, "geteuid") or os.geteuid() == 0, reason="root ignora permissão"
)
sem_7z = pytest.mark.skipif(
    not any(shutil.which(b) for b in ("7z", "7zz", "7za")), reason="sem 7-Zip"
)
FORMATOS = ["zip", "tar", pytest.param("7z", marks=sem_7z)]


def _arquivo(pasta: Path, formato: str, membros: dict[str, bytes]) -> Path:
    arquivo = pasta / f"a.{formato}"
    if formato == "zip":
        with zipfile.ZipFile(arquivo, "w") as zf:
            for nome, dados in membros.items():
                zf.writestr(nome, dados)
    elif formato == "tar":
        with tarfile.open(arquivo, "w") as tf:
            for nome, dados in membros.items():
                info = tarfile.TarInfo(nome)
                info.size = len(dados)
                tf.addfile(info, io.BytesIO(dados))
    else:
        fonte = pasta / "fonte"
        for nome, dados in membros.items():
            (fonte / nome).parent.mkdir(parents=True, exist_ok=True)
            (fonte / nome).write_bytes(dados)
        subprocess.run(
            ["7z", "a", "-bd", str(arquivo), "."],
            cwd=fonte,
            check=True,
            capture_output=True,
        )
    return arquivo


def _arvore(pasta: Path) -> dict[str, bytes | None]:
    return {
        p.relative_to(pasta).as_posix(): p.read_bytes() if p.is_file() else None
        for p in sorted(pasta.rglob("*"))
    }


@pytest.mark.parametrize("formato", ["zip", "tar"])
@pytest.mark.parametrize("ruim", ["../fora", "sub/../../fora"])
def test_membro_recusado_nao_mexe_no_destino(
    tmp_path: Path, formato: str, ruim: str
) -> None:
    arquivo = _arquivo(tmp_path, formato, {"k.csv": DADO, ruim: DADO})
    destino = tmp_path / "d"
    destino.mkdir()
    (destino / "k.csv").write_text("antigo")

    with pytest.raises(StorageError):
        decompress_archive(arquivo, destino)

    assert _arvore(destino) == {"k.csv": b"antigo"}


def test_sobrescrito_fica_como_estava_se_o_membro_seguinte_falha(
    tmp_path: Path,
) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"k.csv": DADO, "z.csv": DADO})
    bruto = bytearray(arquivo.read_bytes())
    bruto[bruto.rfind(b"1;2\n")] ^= 0xFF  # CRC do segundo
    arquivo.write_bytes(bytes(bruto))
    destino = tmp_path / "d"
    destino.mkdir()
    (destino / "k.csv").write_text("antigo")

    with pytest.raises(StorageError):
        decompress_archive(arquivo, destino)

    assert _arvore(destino) == {"k.csv": b"antigo"}


@sem_7z
def test_falha_do_7z_nao_apaga_arquivo_de_outra_thread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bom = _arquivo(tmp_path, "zip", {"vizinho.csv": DADO})
    destino = tmp_path / "d"
    destino.mkdir()
    original = subprocess.run

    def falha_depois_do_vizinho(*args, **kwargs):
        thread = threading.Thread(target=decompress_archive, args=(bom, destino))
        thread.start()
        thread.join()
        return original([args[0][0], "x", str(tmp_path / "nada.7z")], **kwargs)

    (tmp_path / "ruim.7z").write_bytes(b"x")
    monkeypatch.setattr(files_extract.subprocess, "run", falha_depois_do_vizinho)
    with pytest.raises(StorageError):
        decompress_archive(tmp_path / "ruim.7z", destino)

    assert _arvore(destino) == {"vizinho.csv": DADO}


@sem_7z
def test_7z_que_sobrescreve_e_falha_preserva_o_antigo(tmp_path: Path) -> None:
    arquivo = _arquivo(tmp_path, "7z", {"k.csv": os.urandom(200_000)})
    arquivo.write_bytes(arquivo.read_bytes()[:100_000])
    destino = tmp_path / "d"
    destino.mkdir()
    (destino / "k.csv").write_text("antigo")

    with pytest.raises(StorageError):
        decompress_archive(arquivo, destino)

    assert _arvore(destino) == {"k.csv": b"antigo"}


@pytest.mark.parametrize("formato", FORMATOS)
def test_junta_com_o_que_ja_existe(tmp_path: Path, formato: str) -> None:
    arquivo = _arquivo(
        tmp_path, formato, {"sub/novo.csv": DADO, "n/x.csv": DADO, "k.csv": DADO}
    )
    destino = tmp_path / "d"
    (destino / "sub").mkdir(parents=True)
    (destino / "sub" / "meu.txt").write_text("fica")
    (destino / "k.csv").write_text("antigo")

    decompress_archive(arquivo, destino)

    assert _arvore(destino) == {
        "k.csv": DADO,
        "n": None,
        "n/x.csv": DADO,
        "sub": None,
        "sub/meu.txt": b"fica",
        "sub/novo.csv": DADO,
    }


@pytest.mark.parametrize("formato", FORMATOS)
@pytest.mark.parametrize("conflito", ["pasta_no_lugar", "arquivo_no_lugar"])
def test_conflito_arquivo_pasta_nao_mexe_no_destino(
    tmp_path: Path, formato: str, conflito: str
) -> None:
    arquivo = _arquivo(tmp_path, formato, {"a.csv": DADO, "sub/b.csv": DADO})
    destino = tmp_path / "d"
    destino.mkdir()
    if conflito == "pasta_no_lugar":
        (destino / "a.csv").mkdir()
    else:
        (destino / "sub").write_text("sou arquivo")
    antes = _arvore(destino)

    with pytest.raises((OSError, StorageError)):
        decompress_archive(arquivo, destino)

    assert _arvore(destino) == antes


@posix
@pytest.mark.parametrize("formato", ["zip", "tar"])
def test_symlink_interno_e_escrito_atraves_e_so_no_fim(
    tmp_path: Path, formato: str
) -> None:
    destino = tmp_path / "d"
    (destino / "real").mkdir(parents=True)
    (destino / "real" / "k.csv").write_text("antigo")
    (destino / "k.csv").symlink_to("real/k.csv")
    (destino / "atalho").symlink_to("real")

    ruim = _arquivo(tmp_path, formato, {"k.csv": DADO, "../fora": DADO})
    with pytest.raises(StorageError):
        decompress_archive(ruim, destino)
    assert (destino / "real" / "k.csv").read_text() == "antigo"

    bom = _arquivo(tmp_path, formato, {"k.csv": DADO, "atalho/n.csv": DADO})
    decompress_archive(bom, destino)
    assert (destino / "k.csv").is_symlink() and (destino / "atalho").is_symlink()
    assert (destino / "real" / "k.csv").read_bytes() == DADO
    assert (destino / "real" / "n.csv").read_bytes() == DADO


@posix
@pytest.mark.parametrize("formato", FORMATOS)
def test_symlink_para_fora_nao_e_atravessado(tmp_path: Path, formato: str) -> None:
    fora = tmp_path / "fora"
    fora.mkdir()
    destino = tmp_path / "d"
    destino.mkdir()
    (destino / "sub").symlink_to(fora)
    arquivo = _arquivo(tmp_path, formato, {"a.csv": DADO, "sub/b.csv": DADO})

    with pytest.raises(StorageError):
        decompress_archive(arquivo, destino)

    assert list(fora.iterdir()) == []
    assert [p.name for p in destino.iterdir()] == ["sub"]


@posix
@pytest.mark.parametrize("formato", FORMATOS)
def test_modo_igual_ao_da_extracao_direta(tmp_path: Path, formato: str) -> None:
    arquivo = _arquivo(tmp_path, formato, {"k.csv": DADO})
    destino = tmp_path / "d"
    destino.mkdir()
    (destino / "k.csv").write_text("antigo")
    (destino / "k.csv").chmod(0o600)

    decompress_archive(arquivo, destino)

    modo = (destino / "k.csv").stat().st_mode & 0o777
    if formato == "zip":
        assert modo == 0o600  # o ZIP mantém o modo de quem já existia


@nao_root
@pytest.mark.parametrize("formato", ["zip", "tar"])
def test_arquivo_somente_leitura_continua_recusado(
    tmp_path: Path, formato: str
) -> None:
    arquivo = _arquivo(tmp_path, formato, {"a.csv": DADO, "k.csv": DADO})
    destino = tmp_path / "d"
    destino.mkdir()
    (destino / "k.csv").write_text("antigo")
    (destino / "k.csv").chmod(0o400)

    with pytest.raises(PermissionError):
        decompress_archive(arquivo, destino)

    assert _arvore(destino) == {"k.csv": b"antigo"}


def test_falha_na_limpeza_nao_esconde_o_erro(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"a.csv": DADO})
    erro = OSError(errno.ENOSPC, "disco cheio")

    def falhar(*_a, **_k):
        raise erro

    def limpeza_quebrada(*_a, **_k):
        raise PermissionError(errno.EACCES, "não apaga")

    monkeypatch.setattr(zipfile.ZipFile, "extract", falhar)
    monkeypatch.setattr(files_extract.shutil, "rmtree", limpeza_quebrada)
    with warnings.catch_warnings(), pytest.raises(OSError) as pego:
        warnings.simplefilter("error")
        decompress_archive(arquivo, tmp_path / "d")

    assert pego.value is erro
    assert "não apaga" in "".join(pego.value.__notes__)


@pytest.mark.parametrize(
    "erro",
    [
        RecursionError("fundo demais"),
        RuntimeError("can't start new thread"),
        OSError(errno.EINVAL, "nome inválido na gravação"),
    ],
)
def test_nao_e_culpa_do_arquivo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, erro: Exception
) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"a.csv": DADO})

    def falhar(*_a, **_k):
        raise erro

    monkeypatch.setattr(zipfile.ZipFile, "extract", falhar)
    with pytest.raises(type(erro)) as pego:
        decompress_archive(arquivo, tmp_path / "d")
    assert pego.value is erro


def test_indice_com_deslocamento_impossivel_e_arquivo_ruim(tmp_path: Path) -> None:
    """``EINVAL`` na leitura: o índice aponta para antes do começo do arquivo."""
    arquivo = _arquivo(tmp_path, "zip", {"a.csv": DADO})
    bruto = bytearray(arquivo.read_bytes())
    fim = bruto.rfind(b"PK\x05\x06")
    bruto[fim + 16 : fim + 20] = (2**31).to_bytes(4, "little")
    arquivo.write_bytes(bytes(bruto))

    with pytest.raises(StorageError):
        decompress_archive(arquivo, tmp_path / "d")
    with pytest.raises(CorruptPayloadError):
        check_payload(arquivo)


@pytest.mark.parametrize("nome", ["a.zip", "a.tar", "a.tar.bz2"])
def test_erro_de_leitura_nao_vira_arquivo_corrompido(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, nome: str
) -> None:
    arquivo = tmp_path / nome
    if nome.endswith("zip"):
        _arquivo(tmp_path, "zip", {"a.csv": DADO})
    else:
        modo = "w:bz2" if nome.endswith("bz2") else "w"
        with tarfile.open(arquivo, modo) as tf:
            info = tarfile.TarInfo("a.csv")
            info.size = len(DADO)
            tf.addfile(info, io.BytesIO(DADO))

    def falhar(*_a):
        raise OSError(errno.EIO, "erro de leitura")

    monkeypatch.setattr(files_extract._SourceFile, "_read_into", falhar)
    monkeypatch.setattr(files_extract._SourceFile, "_read_all", falhar)
    with pytest.raises(OSError, match="erro de leitura"):
        decompress_archive(arquivo, tmp_path / "d")
    if nome.endswith("zip"):
        with pytest.raises(OSError, match="erro de leitura"):
            check_payload(arquivo)


@sem_7z
@posix
def test_disco_cheio_no_7z_e_oserror(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = tmp_path / "a.7z"
    arquivo.write_bytes(b"x")

    def cheio(cmd, **_k):
        return subprocess.CompletedProcess(
            cmd, 2, b"", b"\nSystem ERROR:\nerrno=28 : No space left on device\n"
        )

    monkeypatch.setattr(files_extract.subprocess, "run", cheio)
    with pytest.raises(OSError) as pego:
        decompress_archive(arquivo, tmp_path / "d")
    assert pego.value.errno == errno.ENOSPC


@sem_7z
@posix  # o 7-Zip falso é um script de shell
@pytest.mark.parametrize("nome", ["a.7z", "a.zip"])
def test_check_payload_com_saida_do_7z_que_nao_e_utf8(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, nome: str
) -> None:
    arquivo = tmp_path / nome
    if nome == "a.7z":
        arquivo.write_bytes(b"7z\xbc\xaf\x27\x1c" + b"x" * 40)
    else:
        _arquivo(tmp_path, "zip", {"a.csv": DADO})
        bruto = bytearray(arquivo.read_bytes())
        bruto[bruto.find(b"PK\x01\x02") + 10] = 99  # método que o Python não lê
        arquivo.write_bytes(bytes(bruto))
    falso = tmp_path / "7z"
    falso.write_text("#!/bin/sh\nprintf 'nome \\377 ruim\\n'\nexit 2\n")
    falso.chmod(0o755)
    monkeypatch.setattr("quantilica.core.files._find_7z", lambda: str(falso))

    with pytest.raises(CorruptPayloadError, match="ruim"):
        check_payload(arquivo)


class _ErroDeDisco(QuantilicaError, OSError):
    pass


@pytest.mark.parametrize("copiar", [copy.copy, lambda e: pickle.loads(pickle.dumps(e))])
def test_subclasse_de_oserror_mantem_errno_e_filename(copiar) -> None:
    # No Windows o errno sai do código do sistema (112: disco cheio).
    winerror = 112 if os.name == "nt" else None
    erro = _ErroDeDisco(errno.ENOSPC, "cheio", "/x", winerror, "/y")
    volta = copiar(erro)
    assert (volta.errno, volta.strerror, volta.filename, volta.filename2) == (
        errno.ENOSPC,
        "cheio",
        "/x",
        "/y",
    )
    assert str(volta) == str(erro) and volta.args == erro.args


def test_bz2_ruim_dentro_de_zip_sai_como_storage_error(tmp_path: Path) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"a.tar.bz2": bz2.compress(DADO)[:20]})
    interno = decompress_archive(arquivo, tmp_path / "d")
    with pytest.raises(StorageError):
        decompress_archive(interno, tmp_path / "e")


@posix
@pytest.mark.parametrize("formato", ["tar", pytest.param("7z", marks=sem_7z)])
def test_pasta_que_ja_existia_recebe_a_data_do_arquivo(
    tmp_path: Path, formato: str
) -> None:
    fonte = tmp_path / "fonte"
    (fonte / "sub").mkdir(parents=True)
    (fonte / "sub" / "a.csv").write_bytes(DADO)
    os.utime(fonte / "sub", (900_000_000, 900_000_000))
    arquivo = tmp_path / f"a.{formato}"
    if formato == "tar":
        with tarfile.open(arquivo, "w") as tf:
            tf.add(fonte / "sub", "sub")
    else:
        subprocess.run(
            ["7z", "a", "-bd", str(arquivo), "sub"],
            cwd=fonte,
            check=True,
            capture_output=True,
        )
    destino = tmp_path / "d"
    (destino / "sub").mkdir(parents=True)

    decompress_archive(arquivo, destino)

    assert int((destino / "sub").stat().st_mtime) == 900_000_000


def test_pasta_criada_entre_o_plano_e_a_troca_e_juntada(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"sub/a.csv": DADO, "sub/d/b.csv": DADO})
    destino = tmp_path / "d"
    original = files_extract._move

    def outro_chegou_antes(origem: str, final: str) -> None:
        (destino / "sub" / "d").mkdir(parents=True, exist_ok=True)
        (destino / "sub" / "d" / "outro.csv").write_text("outro")
        original(origem, final)

    monkeypatch.setattr(files_extract, "_move", outro_chegou_antes)
    decompress_archive(arquivo, destino)

    assert sorted(_arvore(destino)) == [
        "sub",
        "sub/a.csv",
        "sub/d",
        "sub/d/b.csv",
        "sub/d/outro.csv",
    ]


@pytest.mark.parametrize("formato", ["zip", "tar"])
def test_extracoes_simultaneas_com_a_mesma_subpasta(
    tmp_path: Path, formato: str
) -> None:
    arquivos = []
    for nome in ("a", "b"):
        (tmp_path / nome).mkdir()
        arquivos.append(_arquivo(tmp_path / nome, formato, {f"sub/{nome}.csv": DADO}))
    for volta in range(300):
        destino = tmp_path / f"d{volta}"
        erros: list[BaseException] = []
        largada = threading.Barrier(2)

        def extrair(arquivo: Path, destino=destino, erros=erros, largada=largada):
            largada.wait()
            try:
                decompress_archive(arquivo, destino)
            except BaseException as exc:
                erros.append(exc)

        threads = [threading.Thread(target=extrair, args=(a,)) for a in arquivos]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert erros == []
        assert sorted(_arvore(destino)) == ["sub", "sub/a.csv", "sub/b.csv"]


def test_falha_no_meio_das_trocas_diz_quantos_foram(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"a.csv": DADO, "b.csv": DADO, "c.csv": DADO})
    destino = tmp_path / "d"
    original = files_extract.os.replace
    feitas: list[str] = []

    def segunda_falha(origem: str, final: str) -> None:
        if feitas:
            raise OSError(errno.EIO, "erro de gravação")
        feitas.append(final)
        original(origem, final)

    monkeypatch.setattr(files_extract.os, "replace", segunda_falha)
    with pytest.raises(OSError) as pego:
        decompress_archive(arquivo, destino)

    assert f"1 de 3 itens já movidos para {destino}" in pego.value.__notes__


@sem_7z
@pytest.mark.parametrize(
    "saida",
    [
        b"ERROR: CRC Failed : errno=28.csv\n",
        b"ERROR: Data Error : a/errno=5 x.csv\n",
    ],
)
def test_nome_de_membro_nao_vira_erro_do_disco(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, saida: bytes
) -> None:
    arquivo = tmp_path / "a.7z"
    arquivo.write_bytes(b"x")
    monkeypatch.setattr(
        files_extract.subprocess,
        "run",
        lambda cmd, **_k: subprocess.CompletedProcess(cmd, 2, b"", saida),
    )
    with pytest.raises(StorageError):
        decompress_archive(arquivo, tmp_path / "d")


@sem_7z
def test_erro_do_disco_ao_abrir_a_saida_do_7z(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = tmp_path / "a.7z"
    arquivo.write_bytes(b"x")
    saida = b"ERROR: Cannot open output file : errno=28 : No space : /x/a.csv\n"
    monkeypatch.setattr(
        files_extract.subprocess,
        "run",
        lambda cmd, **_k: subprocess.CompletedProcess(cmd, 2, b"", saida),
    )
    with pytest.raises(OSError) as pego:
        decompress_archive(arquivo, tmp_path / "d")
    assert pego.value.errno == errno.ENOSPC


def _outra_montagem(monkeypatch: pytest.MonkeyPatch) -> None:
    """Renomear a partir da pasta provisória responde ``EXDEV``."""

    def recusar(original):
        def renomear(origem, final):
            if files_extract._STAGING_PREFIX in os.path.dirname(origem):
                raise OSError(errno.EXDEV, "outra montagem")
            original(origem, final)

        return renomear

    for nome in ("replace", "rename"):
        monkeypatch.setattr(files_extract.os, nome, recusar(getattr(os, nome)))


@posix
def test_outra_montagem_copia_e_reextrai_com_symlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = tmp_path / "a.tar"
    with tarfile.open(arquivo, "w") as tf:
        pasta = tarfile.TarInfo("sub")
        pasta.type = tarfile.DIRTYPE
        pasta.mode = 0o755
        tf.addfile(pasta)
        dado = tarfile.TarInfo("k.csv")
        dado.size, dado.mtime = len(DADO), 900_000_000
        tf.addfile(dado, io.BytesIO(DADO))
        atalho = tarfile.TarInfo("ln")
        atalho.type, atalho.linkname = tarfile.SYMTYPE, "k.csv"
        tf.addfile(atalho)
    destino = tmp_path / "d"
    _outra_montagem(monkeypatch)

    decompress_archive(arquivo, destino)
    decompress_archive(arquivo, destino)

    assert os.readlink(destino / "ln") == "k.csv"
    assert (destino / "k.csv").read_bytes() == DADO
    assert int((destino / "k.csv").stat().st_mtime) == 900_000_000
    assert sorted(p.name for p in destino.iterdir()) == ["k.csv", "ln", "sub"]


def test_copia_entre_montagens_que_falha_nao_e_arquivo_ruim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"sub/a.csv": DADO})
    destino = tmp_path / "d"
    _outra_montagem(monkeypatch)

    def falhar(*_a, **_k):
        raise shutil.Error([("a", "b", "sem espaço")])

    monkeypatch.setattr(files_extract.shutil, "copytree", falhar)
    with pytest.raises(shutil.Error):
        decompress_archive(arquivo, destino)
    assert list(destino.iterdir()) == []


@pytest.mark.parametrize("existe", [False, True])
def test_pasta_repetida_no_tar_fica_com_a_data_do_ultimo(
    tmp_path: Path, existe: bool
) -> None:
    arquivo = tmp_path / "a.tar"
    with tarfile.open(arquivo, "w") as tf:
        for data in (900_000_000, 800_000_000):
            pasta = tarfile.TarInfo("sub")
            pasta.type, pasta.mode, pasta.mtime = tarfile.DIRTYPE, 0o755, data
            tf.addfile(pasta)
        dado = tarfile.TarInfo("sub/k.csv")
        dado.size = len(DADO)
        tf.addfile(dado, io.BytesIO(DADO))
    destino = tmp_path / "d"
    if existe:
        (destino / "sub").mkdir(parents=True)

    decompress_archive(arquivo, destino)

    assert int((destino / "sub").stat().st_mtime) == 800_000_000


def _tar_com_hardlink(caminho: Path, alvo: str) -> Path:
    with tarfile.open(caminho, "w") as tf:
        link = tarfile.TarInfo("sub/h.csv")
        link.type, link.linkname = tarfile.LNKTYPE, alvo
        tf.addfile(link)
        dado = tarfile.TarInfo("k.csv")
        dado.size = len(DADO)
        tf.addfile(dado, io.BytesIO(DADO))
    return caminho


def test_hardlink_para_membro_ausente_e_storage_error(tmp_path: Path) -> None:
    arquivo = _tar_com_hardlink(tmp_path / "a.tar", "nao_existe.csv")
    with pytest.raises(StorageError):
        decompress_archive(arquivo, tmp_path / "d")
    assert list((tmp_path / "d").iterdir()) == []


@posix
def test_hardlink_para_arquivo_que_so_existe_no_destino(tmp_path: Path) -> None:
    arquivo = _tar_com_hardlink(tmp_path / "a.tar", "velho.csv")
    destino = tmp_path / "d"
    destino.mkdir()
    (destino / "velho.csv").write_text("velho")
    (destino / "velho.csv").chmod(0o400)

    decompress_archive(arquivo, destino)

    assert (destino / "sub" / "h.csv").samefile(destino / "velho.csv")
    assert (destino / "velho.csv").read_text() == "velho"
    assert (destino / "velho.csv").stat().st_mode & 0o777 == 0o400


def test_sobra_da_pasta_provisoria_nao_e_listada(tmp_path: Path) -> None:
    sobra = tmp_path / "ds" / f"{files_extract._STAGING_PREFIX}xx"
    sobra.mkdir(parents=True)
    (sobra / "a.parquet").write_bytes(b"x")
    (tmp_path / f"{files_extract._STAGING_PREFIX}yy").mkdir()
    (tmp_path / "ds" / "b.parquet").write_bytes(b"x")

    assert LocalStorage(tmp_path).list() == ["ds/b.parquet"]
    assert LocalStorage(tmp_path).list("ds") == ["ds/b.parquet"]
    assert BaseDataRepository(tmp_path).list_dataset_ids() == ["ds"]
    assert lake_parquet_files(tmp_path / "ds") == [tmp_path / "ds" / "b.parquet"]


def test_interrupcao_durante_a_extracao_limpa_a_pasta(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"a.csv": DADO, "b.csv": DADO})
    destino = tmp_path / "d"
    original = zipfile.ZipFile.extract

    def interromper(self, membro, destino_do_membro):
        if membro.filename == "b.csv":
            raise KeyboardInterrupt
        return original(self, membro, destino_do_membro)

    monkeypatch.setattr(zipfile.ZipFile, "extract", interromper)
    with pytest.raises(KeyboardInterrupt):
        decompress_archive(arquivo, destino)
    assert list(destino.iterdir()) == []


@nao_root
@pytest.mark.parametrize("formato", FORMATOS)
def test_pasta_somente_leitura_no_destino_e_recusada_antes(
    tmp_path: Path, formato: str
) -> None:
    arquivo = _arquivo(tmp_path, formato, {"a.csv": DADO, "sub/b.csv": DADO})
    destino = tmp_path / "d"
    (destino / "sub").mkdir(parents=True)
    (destino / "sub").chmod(0o500)

    with pytest.raises(PermissionError):
        decompress_archive(arquivo, destino)

    assert _arvore(destino) == {"sub": None}
    (destino / "sub").chmod(0o700)


def test_nome_que_nao_e_utf8_e_arquivo_ruim(tmp_path: Path) -> None:
    arquivo = _arquivo(tmp_path, "zip", {"é.csv": DADO})
    arquivo.write_bytes(arquivo.read_bytes().replace("é".encode(), b"\xff\xfe"))
    with pytest.raises(StorageError):
        decompress_archive(arquivo, tmp_path / "d")
    with pytest.raises(CorruptPayloadError):
        check_payload(arquivo)
