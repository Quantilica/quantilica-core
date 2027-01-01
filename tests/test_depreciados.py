"""API sem uso no ecossistema: avisa quando usada, não quando importada."""

from __future__ import annotations

import asyncio
import subprocess
import sys
import warnings

import httpx2

from quantilica.core.cache import FileCache
from quantilica.core.config import EnvSettings
from quantilica.core.http import AsyncHttpClient
from quantilica.core.sync import FtpFreshnessProbe


def _avisa_aqui(nome, uso):
    with warnings.catch_warnings(record=True) as avisos:
        warnings.simplefilter("always")
        uso()
    (aviso,) = [a for a in avisos if a.category is DeprecationWarning]
    assert nome in str(aviso.message)
    assert "MAJOR" in str(aviso.message)
    # stacklevel certo: o aviso aponta para quem usou o nome.
    assert aviso.filename == __file__


def test_file_cache_avisa(tmp_path):
    _avisa_aqui("FileCache", lambda: FileCache(tmp_path))


def test_env_settings_avisa():
    _avisa_aqui("EnvSettings", lambda: EnvSettings("X_"))


def test_ftp_freshness_probe_avisa():
    _avisa_aqui("FtpFreshnessProbe", lambda: FtpFreshnessProbe(object()))


def test_download_assincrono_com_manifesto_avisa(tmp_path):
    transporte = httpx2.MockTransport(lambda _: httpx2.Response(200, content=b"x"))

    async def baixa():
        await AsyncHttpClient(transport=transporte).download_with_manifest(
            "http://exemplo.test/a.bin",
            tmp_path / "a.bin",
            source_id="s",
            dataset_id="d",
            producer="p",
        )

    _avisa_aqui("AsyncHttpClient.download_with_manifest", lambda: asyncio.run(baixa()))
    assert (tmp_path / "a.bin").read_bytes() == b"x"


def test_importar_o_pacote_nao_avisa():
    codigo = (
        "import quantilica.core, quantilica.core.cache, quantilica.core.config;"
        "from quantilica.core import FtpFreshnessProbe"
    )
    subprocess.run(
        [sys.executable, "-W", "error::DeprecationWarning", "-c", codigo], check=True
    )
