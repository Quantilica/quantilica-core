"""Caminhos hostis em TAR: nada é gravado nem devolvido fora do destino."""

from __future__ import annotations

import io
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
    da_maquina = tmp_path / "maquina" / "segredo.csv"
    da_maquina.parent.mkdir()
    da_maquina.write_bytes(b"da maquina")
    archive = _tar(tmp_path / "a.tar.gz", da_maquina.as_posix())
    saida = tmp_path / "saida"

    path = decompress_archive(archive, output_dir=saida)

    assert path.resolve().is_relative_to(saida.resolve())
    assert path.read_bytes() == b"do arquivo"
    with extracted_archive(archive) as temporario:
        assert temporario != da_maquina
        assert temporario.read_bytes() == b"do arquivo"
    assert da_maquina.read_bytes() == b"da maquina"


def test_membro_que_sobe_de_pasta_e_recusado(tmp_path):
    archive = _tar(tmp_path / "a.tar.gz", "../fora.csv")
    saida = tmp_path / "saida"

    with pytest.raises(StorageError):
        decompress_archive(archive, output_dir=saida)

    assert not (tmp_path / "fora.csv").exists()
