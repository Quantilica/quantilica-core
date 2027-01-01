"""Caminhos hostis em TAR: nada é gravado nem devolvido fora do destino."""

from __future__ import annotations

import io
import sys
import tarfile
from pathlib import Path

import pytest

from quantilica.core.exceptions import StorageError
from quantilica.core.files import decompress_archive, extracted_archive


def _tar(destino: Path, nome: str, corpo: bytes = b"do arquivo") -> Path:
    with tarfile.open(destino, "w:gz") as tf:
        info = tarfile.TarInfo(nome)
        info.size = len(corpo)
        tf.addfile(info, io.BytesIO(corpo))
    return destino


def test_membro_absoluto_devolve_o_arquivo_extraido(tmp_path):
    """``/x`` é gravado em ``destino/x``; devolver ``/x`` seria o da máquina."""
    archive = _tar(tmp_path / "a.tar.gz", "/quantilica-teste/dados.csv")
    saida = tmp_path / "saida"

    path = decompress_archive(archive, output_dir=saida)

    assert path.resolve() == (saida / "quantilica-teste" / "dados.csv").resolve()
    assert path.read_bytes() == b"do arquivo"
    with extracted_archive(archive) as temporario:
        assert temporario.read_bytes() == b"do arquivo"


@pytest.mark.skipif(sys.platform != "win32", reason="letra de unidade só no Windows")
def test_membro_com_letra_de_unidade_e_recusado(tmp_path):
    archive = _tar(tmp_path / "a.tar.gz", "C:/quantilica-teste/dados.csv")

    with pytest.raises(StorageError):
        decompress_archive(archive, output_dir=tmp_path / "saida")


def test_membro_que_sobe_de_pasta_e_recusado(tmp_path):
    archive = _tar(tmp_path / "a.tar.gz", "../fora.csv")
    saida = tmp_path / "saida"

    with pytest.raises(StorageError):
        decompress_archive(archive, output_dir=saida)

    assert not (tmp_path / "fora.csv").exists()
