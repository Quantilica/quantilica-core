"""Tipos dos construtores de ``core.catalog``: tipo e execução concordam.

Roda o ``pyright`` sobre um trecho de uso e confere que ele recusa exatamente as
chamadas que falhariam em execução (sem ``entry_cls``) e aceita as que funcionam.
Pulado quando o ``pyright`` não está instalado.
"""

# ruff: noqa: E501
from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import quantilica.core

_SRC = Path(quantilica.core.__file__).resolve().parents[2]
_PYRIGHT = shutil.which("pyright") or str(Path(sys.executable).parent / "pyright")

pytestmark = pytest.mark.skipif(
    not Path(_PYRIGHT).exists() and shutil.which("pyright") is None,
    reason="pyright não está instalado",
)

#: Linhas com ``# erro`` devem ser recusadas; as demais, aceitas.
_USO = """
from dataclasses import dataclass
from functools import partial

from quantilica.core import catalog


@dataclass(frozen=True)
class DatasetEntry(catalog.DatasetEntry):
    source: str = "pgfn"
    tier: str = "padrao"


static_dataset = partial(catalog.static_dataset, entry_cls=DatasetEntry)
annual_datasets = partial(catalog.annual_datasets, entry_cls=DatasetEntry)

a = static_dataset("g", id="x", name="n", url="u")
b = annual_datasets("g", base_id="x", name_template="n", url_template="u", start_year=1)
c = catalog.static_dataset("g", id="x", name="n", url="u", entry_cls=DatasetEntry, tier="r1")
d = catalog.static_dataset("g", id="x", name="n", url="u", entry_cls=catalog.DatasetEntry, source="s")
e = catalog.monthly_datasets("g", base_id="x", name_template="n", url_template="u", start_year=1, entry_cls=DatasetEntry)
g = catalog.GroupInfo(name="g", entries=b)

assert_a: DatasetEntry = a
assert_b: list[DatasetEntry] = b

f1 = catalog.static_dataset("g", id="x", name="n", url="u")  # erro
f2 = catalog.annual_datasets("g", base_id="x", name_template="n", url_template="u", start_year=1)  # erro
f3 = catalog.monthly_datasets("g", base_id="x", name_template="n", url_template="u", start_year=1)  # erro
"""


def test_o_verificador_de_tipos_recusa_so_o_que_falha_em_execucao(
    tmp_path: Path,
) -> None:
    arquivo = tmp_path / "uso.py"
    arquivo.write_text(_USO, encoding="utf-8")
    (tmp_path / "pyrightconfig.json").write_text(
        json.dumps(
            {
                "include": ["uso.py"],
                "extraPaths": [str(_SRC)],
                "pythonVersion": "3.12",
                "typeCheckingMode": "basic",
            }
        ),
        encoding="utf-8",
    )
    proc = subprocess.run(
        [_PYRIGHT, "--outputjson", "--pythonpath", sys.executable],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=300,
    )
    try:
        saida = json.loads(proc.stdout)
    except json.JSONDecodeError:
        pytest.skip(f"pyright não rodou neste ambiente: {proc.stderr[-300:]}")
    linhas = _USO.splitlines()
    erradas = {
        d["range"]["start"]["line"] + 1
        for d in saida["generalDiagnostics"]
        if d["severity"] == "error"
    }
    esperadas = {n for n, linha in enumerate(linhas, 1) if linha.endswith("# erro")}
    assert esperadas and erradas == esperadas, saida["generalDiagnostics"]
