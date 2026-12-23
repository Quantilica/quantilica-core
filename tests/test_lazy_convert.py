"""``quantilica.core.lazy_convert``: o ``convert`` do plugin, com lake preguiçoso."""

from __future__ import annotations

import inspect
import sys
import types
from pathlib import Path

import pytest

from quantilica.core.lazy_convert import lazy_lake_convert

PACOTE = "fetcher_ficticio"


@pytest.fixture
def lake_stub(monkeypatch):
    """Instala ``fetcher_ficticio.lake`` com um conversor que registra a chamada."""
    chamadas: list[tuple] = []

    class Conversor:
        def convert(self, input_dir, lake_dir, *, datasets=None, force=False):
            chamadas.append((input_dir, lake_dir, datasets, force))
            return "resultado"

    module = types.ModuleType(f"{PACOTE}.lake")
    module.converter = Conversor()
    monkeypatch.setitem(sys.modules, f"{PACOTE}.lake", module)
    return chamadas


def test_delega_ao_conversor_do_lake(lake_stub, tmp_path: Path) -> None:
    convert = lazy_lake_convert(PACOTE, install_name="ficticio")
    resultado = convert(tmp_path, tmp_path / "lake", dataset=["a"], force=True)
    assert resultado == "resultado"
    assert lake_stub == [(tmp_path, tmp_path / "lake", ["a"], True)]


def test_padroes_sao_sem_filtro_e_sem_forcar(lake_stub, tmp_path: Path) -> None:
    lazy_lake_convert(PACOTE, install_name="ficticio")(tmp_path, tmp_path / "lake")
    assert lake_stub == [(tmp_path, tmp_path / "lake", None, False)]


def test_assinatura_e_a_que_o_fetcherapp_inspeciona() -> None:
    convert = lazy_lake_convert(PACOTE, install_name="ficticio")
    params = inspect.signature(convert).parameters
    assert list(params) == ["input_dir", "lake_dir", "dataset", "force"]
    assert params["dataset"].kind is inspect.Parameter.KEYWORD_ONLY
    assert params["dataset"].default is None
    assert params["force"].default is False


def test_sem_extra_analysis_levanta_importerror_com_instrucao(
    monkeypatch, tmp_path: Path
) -> None:
    monkeypatch.setitem(sys.modules, f"{PACOTE}.lake", None)
    convert = lazy_lake_convert(PACOTE, install_name="bcb-sgs")
    with pytest.raises(ImportError, match="--extra analysis") as info:
        convert(tmp_path, tmp_path / "lake")
    assert "quantilica install bcb-sgs --extra analysis" in str(info.value)
    assert "pip install" not in str(info.value)
    assert isinstance(info.value.__cause__, ImportError)


def test_criar_a_funcao_nao_importa_o_lake() -> None:
    """O lake só é importado quando ``convert`` roda."""
    pacote = "fetcher_nunca_importado"
    assert f"{pacote}.lake" not in sys.modules
    lazy_lake_convert(pacote, install_name="ficticio")
    assert f"{pacote}.lake" not in sys.modules


def test_docstring_padrao_e_a_informada() -> None:
    assert "ficticio" in (
        lazy_lake_convert(PACOTE, install_name="ficticio").__doc__ or ""
    )
    assert lazy_lake_convert(PACOTE, install_name="x", doc="Texto.").__doc__ == "Texto."
