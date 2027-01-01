"""Arquivo compactado ruim sai no erro documentado, sem deixar saída parcial."""

from __future__ import annotations

import bz2
import errno
import gzip
import io
import lzma
import pickle
import shutil
import tarfile
import zipfile
from pathlib import Path

import pytest

from quantilica.core.exceptions import CorruptPayloadError, StorageError
from quantilica.core.files import (
    check_payload,
    decompress_archive,
    extracted_archive,
)

DADO = b"a;b\n" + b"".join(b"%d;%d\n" % (i, i * 7919 % 100003) for i in range(3000))
sem_7z = pytest.mark.skipif(
    not any(shutil.which(b) for b in ("7z", "7zz", "7za")), reason="sem 7-Zip"
)


def _zip(metodo: int) -> bytes:
    saida = io.BytesIO()
    with zipfile.ZipFile(saida, "w", compression=metodo) as zf:
        zf.writestr("sub/um.csv", DADO)
        zf.writestr("dois.csv", DADO)
    return saida.getvalue()


def _tar(modo: str) -> bytes:
    saida = io.BytesIO()
    with tarfile.open(fileobj=saida, mode=modo) as tf:
        for nome in ("sub/um.csv", "dois.csv"):
            info = tarfile.TarInfo(nome)
            info.size = len(DADO)
            tf.addfile(info, io.BytesIO(DADO))
    return saida.getvalue()


def _estragar(dados: bytes, onde: int, quanto: int = 20) -> bytes:
    return dados[:onde] + bytes([0xFF]) * quanto + dados[onde + quanto :]


def _miolo_do_segundo(dados: bytes) -> int:
    with zipfile.ZipFile(io.BytesIO(dados)) as zf:
        info = zf.infolist()[1]
    return info.header_offset + 30 + len(info.filename) + info.compress_size // 2


def _zip_ruim(metodo: int) -> bytes:
    dados = _zip(metodo)
    return _estragar(dados, _miolo_do_segundo(dados))


def _zip_cabecalho(deslocamento: int, valor: int) -> bytes:
    """Muda um byte da entrada do primeiro membro no diretório central."""
    dados = bytearray(_zip(zipfile.ZIP_DEFLATED))
    dados[dados.find(b"PK\x01\x02") + deslocamento] = valor
    return bytes(dados)


RUINS = {
    "deflate.zip": _zip_ruim(zipfile.ZIP_DEFLATED),
    "bzip2.zip": _zip_ruim(zipfile.ZIP_BZIP2),
    "lzma.zip": _zip_ruim(zipfile.ZIP_LZMA),
    "crc.zip": _zip_ruim(zipfile.ZIP_STORED),
    "truncado.zip": _zip(zipfile.ZIP_DEFLATED)[:-30],
    "cifrado.zip": _zip_cabecalho(8, 1),
    "metodo.zip": _zip_cabecalho(10, 99),
    "truncado.tar.gz": _tar("w:gz")[:200],
    "truncado.tar.xz": _tar("w:xz")[:200],
    "truncado.tar.bz2": _tar("w:bz2")[:200],
    "truncado.tar": _tar("w")[: len(DADO) + 2000],
    "estragado.tar.gz": _estragar(_tar("w:gz"), 200),
    "estragado.tar.xz": _estragar(_tar("w:xz"), 200),
    "estragado.tar.bz2": _estragar(_tar("w:bz2"), 200),
}


@pytest.mark.parametrize("nome", RUINS)
def test_arquivo_ruim_vira_storage_error_sem_saida(tmp_path: Path, nome: str) -> None:
    arquivo = tmp_path / nome
    arquivo.write_bytes(RUINS[nome])
    destino = tmp_path / "destino"

    with pytest.raises(StorageError) as erro:
        decompress_archive(arquivo, destino)

    assert erro.value.__cause__ is not None
    assert list(destino.rglob("*")) == []


@pytest.mark.parametrize("nome", RUINS)
def test_arquivo_ruim_nao_deixa_temporario(tmp_path: Path, nome: str) -> None:
    arquivo = tmp_path / nome
    arquivo.write_bytes(RUINS[nome])
    with (
        pytest.raises(StorageError),
        extracted_archive(arquivo, dir=tmp_path / "t"),
    ):
        pass
    assert list((tmp_path / "t").iterdir()) == []


@sem_7z
@pytest.mark.parametrize(
    ("nome", "dados"),
    [
        ("um.csv.gz", gzip.compress(DADO)),
        ("um.csv.bz2", bz2.compress(DADO)),
        ("um.csv.xz", lzma.compress(DADO)),
    ],
)
def test_7z_que_falha_nao_deixa_saida(tmp_path: Path, nome: str, dados: bytes) -> None:
    arquivo = tmp_path / nome
    arquivo.write_bytes(dados[: len(dados) // 2])
    destino = tmp_path / "destino"
    destino.mkdir()
    (destino / "meu.txt").write_text("fica")

    with pytest.raises(StorageError):
        decompress_archive(arquivo, destino)

    assert [p.name for p in destino.rglob("*")] == ["meu.txt"]


def test_falha_preserva_o_que_ja_estava_no_destino(tmp_path: Path) -> None:
    arquivo = tmp_path / "a.zip"
    arquivo.write_bytes(RUINS["deflate.zip"])
    destino = tmp_path / "destino"
    (destino / "sub").mkdir(parents=True)
    (destino / "meu.txt").write_text("fica")
    # o membro que quebra já existia: continua como estava
    (destino / "dois.csv").write_text("antigo")

    with pytest.raises(StorageError):
        decompress_archive(arquivo, destino)

    assert sorted(p.name for p in destino.rglob("*")) == ["dois.csv", "meu.txt", "sub"]
    assert (destino / "dois.csv").read_text() == "antigo"


def test_tar_truncado_continua_sendo_eoferror(tmp_path: Path) -> None:
    arquivo = tmp_path / "t.tar.gz"
    arquivo.write_bytes(RUINS["truncado.tar.gz"])
    with pytest.raises(EOFError) as erro:
        decompress_archive(arquivo, tmp_path / "d")
    volta = pickle.loads(pickle.dumps(erro.value))
    assert isinstance(volta, StorageError) and isinstance(volta, EOFError)
    assert str(volta) == str(erro.value)


@pytest.mark.parametrize(
    "erro",
    [
        OSError(errno.ENOSPC, "disco cheio"),
        PermissionError(errno.EACCES, "sem permissão"),
    ],
)
@pytest.mark.parametrize("nome", ["a.zip", "a.tar"])
def test_erro_do_disco_sobe_como_e(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    erro: OSError,
    nome: str,
) -> None:
    arquivo = tmp_path / nome
    arquivo.write_bytes(
        _zip(zipfile.ZIP_DEFLATED) if nome.endswith("zip") else _tar("w")
    )

    def falhar(*_args: object, **_kwargs: object) -> None:
        raise erro

    if nome.endswith("zip"):
        monkeypatch.setattr(zipfile.ZipFile, "extract", falhar)
    else:
        monkeypatch.setattr(tarfile.TarFile, "makefile", falhar)

    with pytest.raises(type(erro)) as pego:
        decompress_archive(arquivo, tmp_path / "d")

    assert pego.value is erro
    assert [p for p in (tmp_path / "d").rglob("*") if p.is_file()] == []


@pytest.mark.parametrize(
    "nome", ["deflate.zip", "lzma.zip", "bzip2.zip", "cifrado.zip", "truncado.zip"]
)
def test_check_payload_recusa_zip_ruim(tmp_path: Path, nome: str) -> None:
    arquivo = tmp_path / nome
    arquivo.write_bytes(RUINS[nome])
    with pytest.raises(CorruptPayloadError):
        check_payload(arquivo)


def test_check_payload_nao_chama_erro_do_disco_de_arquivo_corrompido(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    arquivo = tmp_path / "a.zip"
    arquivo.write_bytes(_zip(zipfile.ZIP_DEFLATED))

    def falhar(*_args: object) -> None:
        raise OSError(errno.EIO, "erro de leitura")

    monkeypatch.setattr(zipfile.ZipFile, "testzip", falhar)
    with pytest.raises(OSError, match="erro de leitura"):
        check_payload(arquivo)
