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
            cmd, 2, b"", b"ERROR: errno=28 : No space left on device : a.csv"
        )

    monkeypatch.setattr(files_extract.subprocess, "run", cheio)
    with pytest.raises(OSError) as pego:
        decompress_archive(arquivo, tmp_path / "d")
    assert pego.value.errno == errno.ENOSPC


@sem_7z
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
    erro = _ErroDeDisco(errno.ENOSPC, "cheio", "/x", None, "/y")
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
