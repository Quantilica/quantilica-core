"""O que mudou de arquivo continua sendo de ``http`` e de ``files``."""

from __future__ import annotations

import ast
import inspect
from pathlib import Path

from quantilica.core import files, files_extract, http


def test_files_reexporta_os_nomes_publicos_para_o_verificador_de_tipos():
    """``py.typed`` sem ``__all__``: só ``X as X`` conta como exportado."""
    assert not hasattr(files, "__all__")
    movidos = {
        nome
        for nome, obj in vars(files_extract).items()
        if not nome.startswith("_")
        and inspect.isfunction(obj)
        and obj.__module__ == files.__name__
    }
    assert movidos == {"decompress_archive", "extracted_archive"}

    arvore = ast.parse(Path(files.__file__).read_text(encoding="utf-8"))
    exportados = {
        alias.name
        for no in arvore.body
        if isinstance(no, ast.ImportFrom) and no.module == "files_extract"
        for alias in no.names
        if alias.asname == alias.name
    }
    assert movidos <= exportados


def test_files_mantem_o_modulo_das_funcoes_que_mudaram_de_arquivo():
    assert files.decompress_archive.__module__ == "quantilica.core.files"
    assert files.extracted_archive.__module__ == "quantilica.core.files"


def test_cliente_assincrono_mantem_o_nome_do_logger():
    assert http.AsyncHttpClient().logger.name == "quantilica.core.http"
