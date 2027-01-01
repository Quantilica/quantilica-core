"""API sem uso no ecossistema: avisa quando usada, não quando importada."""

from __future__ import annotations

import subprocess
import sys
import warnings

from quantilica.core.cache import FileCache
from quantilica.core.config import EnvSettings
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


def test_importar_o_pacote_nao_avisa():
    codigo = (
        "import quantilica.core, quantilica.core.cache, quantilica.core.config;"
        "from quantilica.core import FtpFreshnessProbe"
    )
    subprocess.run(
        [sys.executable, "-W", "error::DeprecationWarning", "-c", codigo], check=True
    )
