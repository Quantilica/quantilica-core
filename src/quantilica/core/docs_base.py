"""Constantes, erros e leitura do Markdown das páginas de dataset.

Base de :mod:`quantilica.core.docs` e de ``docs_variaveis``; importe os nomes de
:mod:`quantilica.core.docs`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

FICHA_MARKER = "<!-- gerado:ficha -->"
LEGENDA_INICIO = "<!-- gerado:legenda-variaveis -->"
LEGENDA_FIM = "<!-- /gerado:legenda-variaveis -->"
REQUIRED_SECTIONS = (
    "Resumo",
    "Ficha técnica",
    "Origem e coleta",
    "Conteúdo",
    "Variáveis",
    "No lake",
    "Cuidados de uso",
    "Exemplos",
    "Referências",
)
VARIABLES_FIRST_COLUMN = "Coluna no lake"

_NUMERIC_TYPE = re.compile(r"^(u?int\d*|float\d*|double|decimal.*)$", re.IGNORECASE)
_FENCE = re.compile(r"^\s*(```|~~~)")
_H2 = re.compile(r"^##\s+(.*?)\s*#*\s*$")


class DocFormatError(ValueError):
    """Página ilegível ou cabeçalho fora do esquema; ``problems`` dá os motivos."""

    def __init__(self, problems: list[str]) -> None:
        self.problems = problems
        super().__init__("; ".join(problems))

    def __reduce__(self) -> tuple[Any, ...]:
        # the default would pass the joined message as ``problems``
        return type(self), (self.problems,), self.__dict__


@dataclass(frozen=True)
class DocProblem:
    """Um achado da verificação. ``severity`` é ``"error"`` ou ``"warning"``."""

    path: str
    message: str
    severity: str = "error"

    def __str__(self) -> str:
        label = "AVISO" if self.severity == "warning" else "ERRO"
        return f"[{label}] {self.path}: {self.message}"


def _section_body(text: str, title: str) -> str | None:
    """Texto entre ``## title`` e o próximo ``##`` (blocos de código respeitados)."""
    lines = text.splitlines()
    out: list[str] = []
    inside = False
    in_fence = False
    for line in lines:
        if _FENCE.match(line):
            in_fence = not in_fence
        elif not in_fence:
            match = _H2.match(line)
            if match:
                if inside:
                    break
                inside = match.group(1) == title
                continue
        if inside:
            out.append(line)
    return "\n".join(out) if inside else None


def _split_row(line: str) -> list[str]:
    line = line.strip()
    if line.startswith("|"):
        line = line[1:]
    if line.endswith("|") and not line.endswith("\\|"):
        line = line[:-1]
    return [c.strip() for c in re.split(r"(?<!\\)\|", line)]


def _variable_name(cell: str) -> str:
    """Nome de coluna escrito na primeira célula da tabela de variáveis.

    Nome entre crases vale **literalmente**: o texto entre a primeira e a última
    crase, com os espaços das pontas, que são parte do nome real da coluna no
    Parquet (``` ` NOME ` ``` é ``" NOME "``). Os espaços de fora das crases são
    o enchimento da tabela e saem. Sem crases, o nome é a célula aparada. O ``\\|`` que
    a tabela Markdown exige para um pipe dentro da célula volta a ser ``|``: a coluna
    ``Fração de Destilados|Lev|Cort`` é escrita ``Fração de Destilados\\|Lev\\|Cort``.
    """
    cell = cell.strip()
    if len(cell) >= 2 and cell.startswith("`") and cell.endswith("`"):
        return cell[1:-1].replace("\\|", "|")
    return cell.strip("`").strip().replace("\\|", "|")


def _variables_rows(text: str) -> tuple[list[str], list[list[str]]] | None:
    """Cabeçalho e linhas da tabela "Coluna no lake" da seção Variáveis.

    ``None`` se a seção ou a tabela não existir. A linha separadora fica de fora.
    """
    body = _section_body(text, "Variáveis")
    if body is None:
        return None
    header: list[str] | None = None
    rows: list[list[str]] = []
    for line in body.splitlines():
        if not line.strip().startswith("|"):
            if header is not None:
                break
            continue
        cells = _split_row(line)
        if header is None:
            if cells and cells[0].strip("` ").lower() == VARIABLES_FIRST_COLUMN.lower():
                header = cells
            continue
        first = cells[0] if cells else ""
        if re.fullmatch(r":?-{2,}:?", first.replace(" ", "")):
            continue
        rows.append(cells)
    return None if header is None else (header, rows)


def parse_variables_table(text: str) -> list[str] | None:
    """Nomes da primeira coluna da tabela "Coluna no lake" da seção Variáveis.

    As crases em volta do nome são removidas e o que está entre elas é o nome
    exato, inclusive com espaço nas pontas (``` ` NOME ` ``` devolve
    ``" NOME "``). ``None`` se a seção ou a tabela não existir.
    """
    table = _variables_rows(text)
    if table is None:
        return None
    names = (_variable_name(row[0]) for row in table[1])
    return [name for name in names if name]


def _cell(value: Any) -> str:
    if value is None or value == "":
        return "—"
    return str(value).replace("|", "\\|").replace("\n", " ")
