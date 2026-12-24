"""``quantilica.core.testing``: os testes-padrão rodam contra um fetcher fictício."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytest.importorskip("typer")

FIXTURE = Path(__file__).parent / "fixtures" / "kit_ficticio"
sys.path.insert(0, str(FIXTURE))

from quantilica.core import docs  # noqa: E402
from quantilica.core.testing import FetcherKitTests  # noqa: E402


class _Ficticio(FetcherKitTests):
    package = "fetcher_ficticio"
    source_id = "ficticio"
    check_docs = False

    @classmethod
    def _root(cls) -> Path:
        return FIXTURE


class TestKitFicticio(_Ficticio):
    """Os testes-padrão passam inteiros contra o fetcher fictício."""


def test_a_base_nao_e_coletada_pelo_pytest() -> None:
    assert not FetcherKitTests.__name__.startswith("Test")


def test_distribuicao_errada_reprova(tmp_path: Path) -> None:
    class Errado(_Ficticio):
        pass

    with pytest.raises(AssertionError):
        Errado().test_distribuicao_segue_a_regra({"name": "outro-fetcher"})


def test_documentacao_delega_ao_assert_fetcher_docs(monkeypatch) -> None:
    chamadas: list[tuple] = []
    monkeypatch.setattr(
        docs,
        "assert_fetcher_docs",
        lambda *args, **kwargs: chamadas.append((args, kwargs)),
    )

    class ComDocs(_Ficticio):
        check_docs = True
        docs_strict = True
        extra_doc_datasets = ("so-bruto",)

    ComDocs().test_documentacao_dos_dados()
    assert chamadas == [
        (
            (FIXTURE / "docs", ["tabela-a", "so-bruto"], "ficticio"),
            {"strict": True},
        )
    ]


def test_documentacao_pulada_com_check_docs_falso() -> None:
    with pytest.raises(pytest.skip.Exception):
        _Ficticio().test_documentacao_dos_dados()
