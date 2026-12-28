"""O submódulo do contrato do ledger não pesa no `import quantilica.core`."""

from __future__ import annotations

import subprocess
import sys


def _run(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=False
    )


def test_import_core_nao_importa_pydantic_nem_contrato() -> None:
    res = _run(
        "import sys, quantilica.core\n"
        "bad = [m for m in sys.modules if m == 'pydantic' or "
        "m.startswith('pydantic.') or "
        "m.startswith('quantilica.core.ledger_contract')]\n"
        "assert not bad, bad\n"
    )
    assert res.returncode == 0, res.stderr


def test_limits_e_texto_funcionam_sem_pydantic() -> None:
    res = _run(
        "import sys\n"
        "sys.modules['pydantic'] = None\n"
        "from quantilica.core.ledger_contract.limits import DEFAULT_LIMITS\n"
        "from quantilica.core.ledger_contract import _text\n"
        "from quantilica.core.ledger_contract import Limits, check_json_text\n"
        "assert DEFAULT_LIMITS.batch_max_items == 200\n"
        "assert _text.is_versioned('_versoes/x/a.csv')\n"
    )
    assert res.returncode == 0, res.stderr


def test_modelo_sem_pydantic_da_mensagem_clara() -> None:
    res = _run(
        "import sys\n"
        "sys.modules['pydantic'] = None\n"
        "import quantilica.core.ledger_contract as c\n"
        "try:\n"
        "    c.RunIn\n"
        "except ImportError as e:\n"
        "    print(e)\n"
        "else:\n"
        "    raise SystemExit('esperava ImportError')\n"
    )
    assert res.returncode == 0, res.stderr
    assert "ledger-contract" in res.stdout


def test_atributo_desconhecido_levanta_attribute_error() -> None:
    res = _run(
        "import quantilica.core.ledger_contract as c\n"
        "try:\n"
        "    c.Inexistente\n"
        "except AttributeError:\n"
        "    pass\n"
        "else:\n"
        "    raise SystemExit(1)\n"
    )
    assert res.returncode == 0, res.stderr
