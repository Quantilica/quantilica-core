"""Testes-padrão do molde de fetcher, parametrizados pelo pacote.

Todo fetcher copiava quatro arquivos de teste que só diferiam no nome do pacote: a
identidade declarada (``test_registry_info``), o import guard da CLI autônoma
(``test_cli_import_guard``), o import guard do ``convert`` sem o extra ``analysis``
(``test_convert_import_guard``) e a documentação dos dados (``test_docs``). Aqui
estão os quatro, uma só vez. O fetcher os adota com uma classe de cinco linhas
em ``tests/test_kit.py``::

    from quantilica.core.testing import FetcherKitTests


    class TestKit(FetcherKitTests):
        package = "exemplo_fetcher"
        source_id = "exemplo"

O que o fetcher precisa ter para passar:

- ``<package>/cli.py`` expõe ``app`` e ``_PLUGIN_ERROR`` no módulo (o resultado de
  :func:`quantilica.core.standalone.load_host_app`) e ``main(argv)``;
- ``<package>/plugin.py`` expõe ``app``, ``fetcher`` (o ``FetcherApp``, com
  ``info_declared`` e ``info``) e ``convert``;
- ``<package>/lake.py`` expõe ``converter`` (``datasets()`` e ``source_id``);
- ``pyproject.toml`` na pasta acima de ``tests/`` e ``docs/`` ao lado dele.

Variações por fetcher são atributos de classe (:attr:`FetcherKitTests.docs_strict`,
:attr:`FetcherKitTests.extra_doc_datasets`, ...); o que for específico de uma fonte
continua em testes próprios do fetcher.

Este módulo importa ``pytest``: só os testes dos fetchers o usam (grupo ``dev``).
"""

from __future__ import annotations

import importlib
import inspect
import sys
import tomllib
from collections.abc import Iterator, Sequence
from pathlib import Path
from types import ModuleType
from typing import Any, ClassVar

import pytest

#: Módulos do host que o guard da CLI bloqueia para simular o ``quantilica-cli``
#: ausente.
HOST_MODULES = ("typer", "rich", "quantilica.cli", "quantilica.cli.sdk")


class FetcherKitTests:
    """Os quatro testes-padrão de um fetcher.

    Herde e declare ``package`` e ``source_id``.

    O nome não começa por ``Test`` de propósito: o pytest só coleta a subclasse
    do fetcher (``class TestKit(FetcherKitTests)``), nunca esta base.
    """

    #: Pacote Python do fetcher (``"exemplo_fetcher"``).
    package: ClassVar[str]
    #: Id da fonte (``FetcherInfo.id``; a distribuição é ``<source_id>-fetcher``).
    source_id: ClassVar[str]
    #: Nome em ``quantilica install <nome>``; ``None`` usa ``source_id``.
    install_name: ClassVar[str | None] = None
    #: Nome do ``FetcherApp`` em ``<package>.plugin`` (``"fetcher_app"`` em alguns).
    fetcher_attr: ClassVar[str] = "fetcher"
    #: ``strict=True`` de :func:`quantilica.core.docs.assert_fetcher_docs`.
    docs_strict: ClassVar[bool] = False
    #: Ids de dataset com página de dados que o conversor não declara (só bruto).
    extra_doc_datasets: ClassVar[Sequence[str]] = ()
    #: ``False`` pula a conferência da documentação (fonte sem ``docs/datasets``).
    check_docs: ClassVar[bool] = True

    # ------------------------------------------------------------------ apoio

    @classmethod
    def _install_name(cls) -> str:
        return cls.install_name or cls.source_id

    @classmethod
    def _root(cls) -> Path:
        """Raiz do repositório do fetcher: a pasta acima de ``tests/``."""
        return Path(inspect.getfile(cls)).resolve().parents[1]

    @classmethod
    def _module(cls, name: str) -> ModuleType:
        return importlib.import_module(f"{cls.package}.{name}")

    @pytest.fixture
    def project(self) -> dict[str, Any]:
        """A tabela ``[project]`` do ``pyproject.toml`` do fetcher."""
        text = (self._root() / "pyproject.toml").read_text(encoding="utf-8")
        return tomllib.loads(text)["project"]

    @pytest.fixture
    def sem_host(self) -> Iterator[ModuleType]:
        """Recarrega ``<package>.cli`` com ``typer``/``quantilica.cli`` bloqueados.

        Devolve o módulo ``cli`` recarregado (com ``app = None``). Ao sair,
        restaura os módulos do host e do pacote e recarrega o ``cli`` de novo.
        """
        pkg, plugin_key = self.package, f"{self.package}.plugin"
        cli = self._module("cli")
        saved_host = {key: sys.modules.get(key) for key in HOST_MODULES}
        had_plugin = plugin_key in sys.modules
        saved_plugin = sys.modules.get(plugin_key)
        saved_pkg = {
            name: mod
            for name, mod in sys.modules.items()
            if name == pkg or name.startswith(pkg + ".")
        }
        for key in saved_host:
            sys.modules[key] = None  # type: ignore[assignment]
        sys.modules.pop(plugin_key, None)
        try:
            yield importlib.reload(cli)
        finally:
            for key, saved in saved_host.items():
                if saved is None:
                    sys.modules.pop(key, None)
                else:
                    sys.modules[key] = saved
            if had_plugin:
                sys.modules[plugin_key] = saved_plugin  # type: ignore[assignment]
            else:
                sys.modules.pop(plugin_key, None)
            importlib.reload(cli)
            sys.modules.update(saved_pkg)
            if pkg in saved_pkg:
                importlib.reload(sys.modules[pkg])

    def _sem_lake(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Simula o extra ausente: importar ``<package>.lake`` falha."""
        monkeypatch.delattr(
            importlib.import_module(self.package), "lake", raising=False
        )
        monkeypatch.setitem(sys.modules, f"{self.package}.lake", None)

    # --------------------------------------------------------- identidade

    def test_info_declarado(self) -> None:
        """O ``FetcherInfo`` está declarado, tem o id da fonte e um órgão."""
        fetcher = getattr(self._module("plugin"), self.fetcher_attr)
        assert fetcher.info_declared is True
        assert fetcher.info.id == self.source_id
        assert fetcher.info.orgao

    def test_distribuicao_segue_a_regra(self, project: dict[str, Any]) -> None:
        """A distribuição se chama ``<id>-fetcher``."""
        fetcher = getattr(self._module("plugin"), self.fetcher_attr)
        assert project["name"] == f"{fetcher.info.id}-fetcher"

    def test_repositorio_segue_a_regra(self, project: dict[str, Any]) -> None:
        """O repositório (``urls.Repository``) se chama como a distribuição."""
        repo = project["urls"]["Repository"].rstrip("/")
        assert repo.rsplit("/", 1)[-1] == project["name"]

    # ------------------------------------------------- import guard da CLI

    def test_import_cli_sem_plugin_nao_levanta_erro(self, sem_host: ModuleType) -> None:
        """Importar ``cli`` sem o host não levanta ``ModuleNotFoundError``."""
        assert sem_host.app is None  # type: ignore[attr-defined]
        assert sem_host._PLUGIN_ERROR is not None  # type: ignore[attr-defined]

    def test_main_sem_plugin_sai_1_e_orienta_install(
        self, sem_host: ModuleType, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """``main()`` sai com 1 e manda instalar via ``quantilica install``."""
        with pytest.raises(SystemExit) as exc_info:
            sem_host.main([])  # type: ignore[attr-defined]
        assert exc_info.value.code == 1
        stderr = capsys.readouterr().err
        assert "Erro: CLI requer 'typer' e 'rich' (via quantilica-cli)." in stderr
        assert f'Instale via "quantilica install {self._install_name()}".' in stderr
        assert "Detalhe:" in stderr

    def test_importerror_interno_do_plugin_propaga(self) -> None:
        """``ImportError`` de módulo fora do host (bug do fetcher) não é engolido."""
        import types

        cli = self._module("cli")
        plugin_key = f"{self.package}.plugin"
        saved = sys.modules.get(plugin_key)
        stub = types.ModuleType(plugin_key)

        def __getattr__(name: str) -> Any:
            raise ModuleNotFoundError(
                "No module named 'outro_modulo'", name="outro_modulo"
            )

        stub.__getattr__ = __getattr__  # type: ignore[method-assign]
        sys.modules[plugin_key] = stub
        try:
            with pytest.raises(ModuleNotFoundError):
                importlib.reload(cli)
        finally:
            if saved is None:
                sys.modules.pop(plugin_key, None)
            else:
                sys.modules[plugin_key] = saved
            importlib.reload(cli)

    # ------------------------------------- import guard do convert (sem extra)

    def test_convert_sem_extra_analysis_sai_com_codigo_1(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Sem o extra, o comando ``convert`` sai com 1 e cita ``analysis``."""
        from typer.testing import CliRunner

        self._sem_lake(monkeypatch)
        app = self._module("plugin").app
        result = CliRunner().invoke(
            app, ["convert", "-i", str(tmp_path), "-o", str(tmp_path / "lake")]
        )
        assert result.exit_code == 1
        assert isinstance(result.exception, SystemExit), repr(result.exception)
        assert "analysis" in result.output

    def test_plugin_traduz_importerror_com_mensagem_acionavel(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A mensagem do ``ImportError`` manda instalar o extra, sem ``pip install``."""
        self._sem_lake(monkeypatch)
        plugin = self._module("plugin")
        with pytest.raises(ImportError, match="--extra analysis") as info:
            plugin.convert(tmp_path, tmp_path / "lake")
        assert "pip install" not in str(info.value)

    # ------------------------------------------------------ documentação

    def test_documentacao_dos_dados(self) -> None:
        """A pasta ``docs/`` cobre os datasets do conversor, conforme a norma."""
        if not self.check_docs:
            pytest.skip("check_docs = False")
        from quantilica.core import docs

        converter = self._module("lake").converter
        docs.assert_fetcher_docs(
            self._root() / "docs",
            [*converter.datasets(), *self.extra_doc_datasets],
            converter.source_id,
            strict=self.docs_strict,
        )
