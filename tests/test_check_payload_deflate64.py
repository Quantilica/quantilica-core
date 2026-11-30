"""check_payload: ZIP com membro em método que o ``zipfile`` do Python não lê.

O INEP publica CSVs grandes em Deflate64 (método 9). ``ZipFile.testzip`` levanta
``NotImplementedError`` nesse caso; ``check_payload`` valida com o 7-Zip ou, sem
ele, confere o índice e o CRC dos membros legíveis.
"""

import logging
import shutil
import struct
import subprocess
import zipfile
from pathlib import Path

import pytest

from quantilica.core import files as files_module
from quantilica.core.exceptions import CorruptPayloadError
from quantilica.core.files import check_payload

FIXTURE = Path(__file__).parent / "fixtures" / "deflate64.zip"
DEFLATE64 = 9
HAS_7Z = any(shutil.which(tool) for tool in ("7z", "7zz", "7za"))
requires_7z = pytest.mark.skipif(not HAS_7Z, reason="requer 7z")


@pytest.fixture
def deflate64_zip(tmp_path: Path) -> Path:
    """Cópia do ZIP binário commitado (1 membro Deflate64 + 1 sem compressão)."""
    dest = tmp_path / "microdados.zip"
    shutil.copy(FIXTURE, dest)
    return dest


@pytest.fixture
def sem_7z(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(files_module.shutil, "which", lambda *_a, **_k: None)


def _member_data_range(path: Path, name: str) -> tuple[int, int]:
    """Intervalo ``[início, fim)`` dos bytes armazenados de um membro do ZIP."""
    with zipfile.ZipFile(path) as zf:
        info = zf.getinfo(name)
    raw = path.read_bytes()
    n_name, n_extra = struct.unpack_from("<HH", raw, info.header_offset + 26)
    start = info.header_offset + 30 + n_name + n_extra
    return start, start + info.compress_size


def _flip(path: Path, name: str) -> None:
    """Altera bytes no meio dos dados armazenados do membro ``name``."""
    start, end = _member_data_range(path, name)
    mid = (start + end) // 2
    data = bytearray(path.read_bytes())
    for i in range(mid, mid + 16):
        data[i] ^= 0xFF
    path.write_bytes(bytes(data))


def test_fixture_e_mesmo_deflate64(deflate64_zip: Path) -> None:
    with zipfile.ZipFile(deflate64_zip) as zf:
        methods = {i.filename: i.compress_type for i in zf.infolist()}
        assert methods["RESULTADOS.csv"] == DEFLATE64
        with pytest.raises(NotImplementedError):
            zf.testzip()


@requires_7z
def test_deflate64_com_7z_passa(deflate64_zip: Path) -> None:
    check_payload(deflate64_zip)


@requires_7z
def test_deflate64_gerado_pelo_7z_passa(tmp_path: Path) -> None:
    csv = tmp_path / "RESULTADOS_2025.csv"
    csv.write_text("id;nota\n" + "".join(f"{i};{i % 1000}\n" for i in range(3000)))
    out = tmp_path / "microdados_enem_2025.zip"
    subprocess.run(
        ["7z", "a", "-tzip", "-mm=Deflate64", "-bd", str(out), str(csv)],
        check=True,
        capture_output=True,
    )
    with zipfile.ZipFile(out) as zf:
        assert zf.infolist()[0].compress_type == DEFLATE64
    check_payload(out)


@requires_7z
def test_deflate64_corrompido_com_7z(deflate64_zip: Path) -> None:
    _flip(deflate64_zip, "RESULTADOS.csv")
    with pytest.raises(CorruptPayloadError, match="microdados.zip: ZIP inválido"):
        check_payload(deflate64_zip)


def test_deflate64_sem_7z_passa_com_aviso(
    deflate64_zip: Path, sem_7z: None, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger=files_module.__name__):
        check_payload(deflate64_zip)
    avisos = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(avisos) == 1
    assert "RESULTADOS.csv" in avisos[0]
    assert "LEIAME.txt" not in avisos[0]


def test_membro_legivel_corrompido_sem_7z(deflate64_zip: Path, sem_7z: None) -> None:
    _flip(deflate64_zip, "LEIAME.txt")
    with pytest.raises(CorruptPayloadError, match="microdados.zip"):
        check_payload(deflate64_zip)


@requires_7z
def test_membro_legivel_corrompido_com_7z(deflate64_zip: Path) -> None:
    _flip(deflate64_zip, "LEIAME.txt")
    with pytest.raises(CorruptPayloadError, match="microdados.zip"):
        check_payload(deflate64_zip)


def test_deflate64_truncado_sem_7z(deflate64_zip: Path, sem_7z: None) -> None:
    deflate64_zip.write_bytes(deflate64_zip.read_bytes()[:200])
    with pytest.raises(CorruptPayloadError, match="ZIP inválido"):
        check_payload(deflate64_zip)


def test_zip_normal_sem_aviso(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    src = tmp_path / "normal.zip"
    with zipfile.ZipFile(src, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("a.csv", "a;b\n1;2\n" * 100)
    with caplog.at_level(logging.WARNING, logger=files_module.__name__):
        check_payload(src)
    assert not caplog.records


def test_not_implemented_error_vira_corrupt_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rede de segurança: método novo que o índice não denuncia."""
    src = tmp_path / "estranho.zip"
    with zipfile.ZipFile(src, "w") as zf:
        zf.writestr("a.csv", "a;b\n1;2\n")

    def _boom(self: zipfile.ZipFile) -> None:
        raise NotImplementedError("That compression method is not supported")

    monkeypatch.setattr(zipfile.ZipFile, "testzip", _boom)
    with pytest.raises(CorruptPayloadError, match="estranho.zip: ZIP inválido"):
        check_payload(src)
