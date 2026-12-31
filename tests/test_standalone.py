"""``quantilica.core.standalone``: a casca da CLI autônoma dos fetchers."""

from __future__ import annotations

import sys
import types

import pytest

from quantilica.core.standalone import (
    EXIT_INTERRUPTED,
    load_host_app,
    standalone_main,
)


@pytest.fixture
def plugin_stub(monkeypatch):
    """Instala um módulo ``fetcher_ficticio.plugin`` e devolve-o para ajuste."""
    module = types.ModuleType("fetcher_ficticio.plugin")
    monkeypatch.setitem(sys.modules, "fetcher_ficticio.plugin", module)
    return module


def test_load_host_app_devolve_o_app(plugin_stub) -> None:
    plugin_stub.app = lambda argv: None
    app, erro = load_host_app("fetcher_ficticio.plugin")
    assert app is plugin_stub.app
    assert erro is None


@pytest.mark.parametrize("ausente", ["typer", "rich", "quantilica.cli.sdk"])
def test_load_host_app_com_host_ausente_devolve_o_erro(plugin_stub, ausente) -> None:
    def __getattr__(nome):
        raise ModuleNotFoundError(f"No module named {ausente!r}", name=ausente)

    plugin_stub.__getattr__ = __getattr__
    app, erro = load_host_app("fetcher_ficticio.plugin")
    assert app is None
    assert isinstance(erro, ImportError)
    assert erro.name == ausente


def test_load_host_app_propaga_importerror_de_fora_do_host(plugin_stub) -> None:
    def __getattr__(nome):
        raise ModuleNotFoundError("No module named 'outro'", name="outro")

    plugin_stub.__getattr__ = __getattr__
    with pytest.raises(ModuleNotFoundError, match="outro"):
        load_host_app("fetcher_ficticio.plugin")


def test_load_host_app_sem_app_no_plugin_propaga(plugin_stub) -> None:
    with pytest.raises(ImportError, match="cannot import name 'app'") as info:
        load_host_app("fetcher_ficticio.plugin")
    assert info.value.name == "fetcher_ficticio.plugin"


def test_main_sem_host_sai_1_e_orienta_a_instalacao(capsys) -> None:
    erro = ImportError("No module named 'typer'", name="typer")
    with pytest.raises(SystemExit) as saida:
        standalone_main(None, erro, install_name="bcb-sgs", argv=[])
    assert saida.value.code == 1
    stderr = capsys.readouterr().err
    assert stderr == (
        "Erro: CLI requer 'typer' e 'rich' (via quantilica-cli). "
        'Instale via "quantilica install bcb-sgs". '
        "Detalhe: No module named 'typer'\n"
    )


def test_main_passa_o_argv_ao_app_sem_tocar_sys_argv(monkeypatch) -> None:
    monkeypatch.setattr(sys, "argv", ["prog", "original"])
    recebido: list = []
    standalone_main(recebido.append, None, install_name="x", argv=["sync", "--verbose"])
    assert recebido == [["sync", "--verbose"]]
    assert sys.argv == ["prog", "original"]


def test_main_sem_argv_deixa_o_app_ler_sys_argv() -> None:
    # Passar a lista pronta desligaria a expansão de argumentos do click no Windows.
    recebido: list = []
    standalone_main(recebido.append, None, install_name="x")
    assert recebido == [None]


def test_main_repassa_o_codigo_de_saida_do_app() -> None:
    def app(argv):
        raise SystemExit(3)

    with pytest.raises(SystemExit) as saida:
        standalone_main(app, None, install_name="x", argv=[])
    assert saida.value.code == 3


def test_main_traduz_keyboardinterrupt_em_130() -> None:
    def app(argv):
        raise KeyboardInterrupt

    with pytest.raises(SystemExit) as saida:
        standalone_main(app, None, install_name="x", argv=[])
    assert saida.value.code == EXIT_INTERRUPTED == 130
