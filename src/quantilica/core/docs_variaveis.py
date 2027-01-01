"""Contrato de colunas e a tabela ``Variáveis`` das páginas de dataset.

Parte de :mod:`quantilica.core.docs`, de onde os nomes são importados.
"""

from __future__ import annotations

import importlib.util
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from quantilica.core.docs_base import (
    _FENCE,
    _H2,
    LEGENDA_FIM,
    LEGENDA_INICIO,
    VARIABLES_FIRST_COLUMN,
    DocFormatError,
    _cell,
    _split_row,
    _variable_name,
    _variables_rows,
)
from quantilica.core.docs_serie import (
    colunas_concretas,
    conferir_nomes,
    erros_de_colisao,
    ler_anos,
)

# --- contrato de colunas e tabela Variáveis ------------------------------------

CONTRATO_SUFIXO = ".columns.toml"
TIPOS_LEGIVEIS: dict[str, str] = {
    "string": "texto",
    "int32": "inteiro",
    "int64": "inteiro",
    "float64": "número",
    "decimal": "decimal",
    "date": "data",
    "timestamp": "data e hora",
    "timestamp_utc": "data e hora",
    "bool": "lógico",
    "time": "hora",
}
"""Tipo do contrato (``decimal(p,s)`` conta como ``decimal``) -> texto da coluna
``Tipo`` da tabela ``Variáveis``."""

VARIAVEIS_CABECALHO = (
    "Coluna no lake",
    "Na fonte",
    "Tipo",
    "Descrição",
    "Unidade / códigos",
    "Período",
)

_DECIMAL_CONTRATO = re.compile(r"^decimal\(\s*\d+\s*,\s*\d+\s*\)$")
_INT_ARROW = re.compile(r"^u?int\d+$")


@dataclass(frozen=True)
class ColunaContrato:
    """Uma ``[[coluna]]`` do contrato, só com os campos da documentação."""

    nome: str
    tipo: str
    nome_na_fonte: tuple[str, ...] = ()
    formato: str | None = None
    descricao: str | None = None
    unidade: str | None = None
    anos: tuple[int, int] | None = None  # série anual: ``nome`` é o modelo com {ano}

    @property
    def tipo_legivel(self) -> str:
        """Tipo em português da tabela ``Variáveis`` (``texto``, ``inteiro``...)."""
        return _tipo_legivel(self.tipo)


@dataclass(frozen=True)
class ContratoColunas:
    """Contrato de colunas de um dataset (``<dataset_id>.columns.toml``)."""

    dataset_id: str
    versao: int | None
    colunas: tuple[ColunaContrato, ...]
    origem: Path | None = field(default=None, compare=False)


def _tipo_legivel(tipo: str) -> str:
    chave = "decimal" if _DECIMAL_CONTRATO.match(tipo.strip()) else tipo.strip()
    try:
        return TIPOS_LEGIVEIS[chave]
    except KeyError:
        raise DocFormatError(
            [f"tipo {tipo!r} fora de {', '.join(sorted(TIPOS_LEGIVEIS))}, decimal(p,s)"]
        ) from None


def tipos_legiveis_do_arrow(tipo_arrow: str) -> frozenset[str] | None:
    """Textos de ``Tipo`` compatíveis com um tipo Arrow do ``schema.json``.

    ``string`` é ``texto``; ``int*``, ``inteiro``; ``float``/``double``, ``número``
    ou ``decimal``; ``decimal128``, ``decimal``; ``date32``, ``data``;
    ``timestamp``, ``data e hora``; ``time32``/``time64``, ``hora``; ``bool``,
    ``lógico``. ``None`` para um tipo sem equivalente (``null``, ``dictionary``,
    ``binary``, listas...).
    """
    nome = tipo_arrow.strip().lower()
    if nome in ("string", "large_string", "utf8", "large_utf8"):
        return frozenset({"texto"})
    if _INT_ARROW.match(nome):
        return frozenset({"inteiro"})
    if nome in ("float", "halffloat", "double") or re.match(r"^float\d+$", nome):
        return frozenset({"número", "decimal"})
    if nome.startswith("decimal"):
        return frozenset({"decimal"})
    if nome.startswith("date"):
        return frozenset({"data"})
    if nome.startswith("timestamp"):
        return frozenset({"data e hora"})
    if nome.startswith("time"):
        return frozenset({"hora"})
    if nome in ("bool", "boolean"):
        return frozenset({"lógico"})
    return None


def _texto_opcional(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _ler_contrato(path: Path) -> ContratoColunas:
    """Lê um ``.columns.toml`` (só nome, tipo, fonte, descrição, unidade, formato)."""
    where = path.name
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise DocFormatError([f"{where}: contrato ilegível: {exc}"]) from exc
    dataset = data.get("dataset")
    if not isinstance(dataset, dict) or not isinstance(dataset.get("id"), str):
        raise DocFormatError([f"{where}: falta [dataset] com id"])
    dataset_id = dataset["id"].strip()
    esperado = path.name.removesuffix(CONTRATO_SUFIXO)
    if dataset_id != esperado:
        raise DocFormatError(
            [f"{where}: id {dataset_id!r} diferente do nome do arquivo {esperado!r}"]
        )
    raw_cols = data.get("coluna")
    if not isinstance(raw_cols, list) or not raw_cols:
        raise DocFormatError([f"{where}: o contrato não declara nenhuma [[coluna]]"])
    colunas: list[ColunaContrato] = []
    for i, col in enumerate(raw_cols, 1):
        nome = col.get("nome") if isinstance(col, dict) else None
        tipo = col.get("tipo") if isinstance(col, dict) else None
        if not isinstance(nome, str) or not isinstance(tipo, str):
            raise DocFormatError([f"{where}: coluna #{i}: faltam nome e tipo"])
        fonte = col.get("nome_na_fonte", [])
        if isinstance(fonte, str):
            fonte = [fonte]
        if not isinstance(fonte, list) or not all(isinstance(v, str) for v in fonte):
            raise DocFormatError(
                [f"{where}: coluna {nome!r}: nome_na_fonte deve ser lista de textos"]
            )
        try:
            _tipo_legivel(tipo)
        except DocFormatError as exc:
            raise DocFormatError([f"{where}: coluna {nome!r}: {exc}"]) from None
        anos, erros = ler_anos(col, nome, fonte)
        if erros:
            raise DocFormatError([f"{where}: coluna {nome!r}: {e}" for e in erros])
        colunas.append(
            ColunaContrato(
                nome=nome,
                tipo=tipo.strip(),
                nome_na_fonte=tuple(fonte),
                formato=_texto_opcional(col.get("formato")),
                descricao=_texto_opcional(col.get("descricao")),
                unidade=_texto_opcional(col.get("unidade")),
                anos=anos,
            )
        )
    if colisoes := erros_de_colisao(colunas):
        raise DocFormatError([f"{where}: {e}" for e in colisoes])
    versao = dataset.get("contract_version")
    return ContratoColunas(
        dataset_id=dataset_id,
        versao=versao if isinstance(versao, int) else None,
        colunas=tuple(colunas),
        origem=path,
    )


def _contratos_do_dir(folder: Path) -> dict[str, ContratoColunas]:
    contratos: dict[str, ContratoColunas] = {}
    for path in sorted(folder.glob(f"*{CONTRATO_SUFIXO}")):
        contrato = _ler_contrato(path)
        contratos[contrato.dataset_id] = contrato
    return contratos


def ler_contratos(pacote_ou_dir: str | Path) -> dict[str, ContratoColunas]:
    """Contratos de colunas empacotados, por ``dataset_id``.

    ``pacote_ou_dir`` é uma pasta com ``<dataset_id>.columns.toml`` ou o nome de um
    pacote importável (``"anac_fetcher"``), cuja subpasta ``contratos/`` é lida.
    Pacote sem a subpasta devolve ``{}``. Levanta :class:`DocFormatError` com um
    contrato ilegível ou fora do formato, e ``ValueError`` se o pacote não existir.
    """
    if isinstance(pacote_ou_dir, Path) or Path(pacote_ou_dir).is_dir():
        folder = Path(pacote_ou_dir)
        if not folder.is_dir():
            raise ValueError(f"pasta de contratos não encontrada: {folder}")
        return _contratos_do_dir(folder)
    try:
        spec = importlib.util.find_spec(str(pacote_ou_dir))
    except (ImportError, ValueError):
        spec = None
    locations = list(spec.submodule_search_locations or []) if spec else []
    if not locations:
        raise ValueError(
            f"pacote ou pasta de contratos não encontrado: {pacote_ou_dir}"
        )
    folder = Path(locations[0]) / "contratos"
    return _contratos_do_dir(folder) if folder.is_dir() else {}


def contratos_do_repositorio(repo_dir: Path | str) -> dict[str, ContratoColunas]:
    """Contratos de ``src/<pacote>/contratos/*.columns.toml`` de um repositório."""
    contratos: dict[str, ContratoColunas] = {}
    for folder in sorted(Path(repo_dir).glob("src/*/contratos")):
        if not folder.is_dir():
            continue
        for dataset_id, contrato in _contratos_do_dir(folder).items():
            if dataset_id in contratos:
                raise DocFormatError(
                    [f"contrato de {dataset_id!r} repetido em {folder}"]
                )
            contratos[dataset_id] = contrato
    return contratos


def _periodo_texto(coluna: Mapping[str, Any] | None) -> str | None:
    if not coluna:
        return None
    inicio, fim = coluna.get("periodo_inicio"), coluna.get("periodo_fim")
    if not inicio or not fim:
        return None
    return str(inicio) if inicio == fim else f"{inicio} a {fim}"


def gerar_tabela_variaveis(
    contrato: ContratoColunas, schema_json: Mapping[str, Any] | None = None
) -> str:
    """Tabela Markdown ``Variáveis`` derivada do contrato (sem quebra final).

    Uma linha por coluna do contrato, na ordem dele (uma série anual vira uma
    linha por ano presente no ``schema_json``, com o ano no nome, na fonte e na
    descrição; sem ``schema_json`` fica o modelo com ``{ano}``): ``Coluna no
    lake`` é o ``nome``; ``Na fonte`` lista os ``nome_na_fonte`` separados por
    `` / ``; ``Tipo`` é o tipo em português (:data:`TIPOS_LEGIVEIS`);
    ``Descrição`` e ``Unidade / códigos`` vêm de ``descricao`` e ``unidade``;
    ``Período`` é o ``periodo_inicio a periodo_fim`` da coluna no ``schema_json``
    do dataset (``—`` sem ele). Campo vazio vira ``—``.
    """
    periodos = {
        str(c.get("nome")): c
        for c in (schema_json or {}).get("colunas", [])
        if isinstance(c, dict)
    }
    lines = [
        "| " + " | ".join(VARIAVEIS_CABECALHO) + " |",
        "|" + "---|" * len(VARIAVEIS_CABECALHO),
    ]
    for col in colunas_concretas(contrato.colunas, schema_json):
        fonte = " / ".join(f"`{n}`" for n in col.nome_na_fonte) or None
        cells = (
            f"`{col.nome}`",
            fonte,
            col.tipo_legivel,
            col.descricao,
            col.unidade,
            _periodo_texto(periodos.get(col.nome)),
        )
        lines.append("| " + " | ".join(_cell(c) if c else "—" for c in cells) + " |")
    return "\n".join(lines)


def gerar_legenda_variaveis(contrato: ContratoColunas) -> str:
    """Texto curto que explica a tabela ``Variáveis`` de um dataset tipado.

    Descreve, em português, o que cada coluna da tabela quer dizer para quem lê o
    lake: o nome gravado e o nome na fonte, o tipo declarado no contrato (que é
    convertido na carga), os nulos (campo vazio, sentinelas do contrato e valor que
    não converte), a unidade e o período. A frase da unidade só entra quando o
    contrato declara alguma; a das datas, quando há coluna de data ou de hora.
    O texto é determinístico: depende só do contrato. Vai entre
    :data:`LEGENDA_INICIO` e :data:`LEGENDA_FIM` (ver :func:`atualizar_variaveis`).
    """
    tem_unidade = any(c.unidade for c in contrato.colunas)
    tem_data = any(
        c.tipo_legivel in ("data", "data e hora", "hora") for c in contrato.colunas
    )
    tem_varias_fontes = any(len(c.nome_na_fonte) > 1 for c in contrato.colunas)
    linhas = [
        "Cada linha é uma coluna do Parquet do lake, na ordem do arquivo.",
        "",
        "- **Coluna no lake**: o nome gravado no arquivo, já padronizado. "
        "**Na fonte**: o cabeçalho com que a fonte publica a coluna"
        + (
            "; quando há mais de um, a fonte mudou o nome ao longo do tempo e todos "
            "levam à mesma coluna do lake."
            if tem_varias_fontes
            else "."
        ),
        "- **Tipo**: o tipo declarado no contrato de colunas. O valor é convertido na "
        "carga e gravado já com esse tipo (`texto`, `inteiro`, `decimal`, `número`, "
        "`data`, `data e hora`, `hora` ou `lógico`); `decimal` guarda o valor exato, "
        "sem arredondamento de ponto flutuante."
        + (
            " As datas e horas são lidas no formato da fonte e gravadas no padrão "
            "do lake."
            if tem_data
            else ""
        ),
        "- **Nulos**: o campo vazio e os marcadores de ausência que o contrato declara "
        "(as sentinelas) viram nulo. O valor que não converte ao tipo "
        "também vira nulo e é contado no rodapé do Parquet; se passa do limite do "
        "contrato, a carga falha em vez de gravar dado ruim.",
    ]
    if tem_unidade:
        linhas.append(
            "- **Unidade / códigos**: a unidade de medida da coluna ou o significado "
            "dos códigos; `—` quando o contrato não informa."
        )
    linhas.append(
        "- **Período**: o primeiro e o último período, nas partições do lake, em que a "
        "coluna aparece; `—` quando o dataset não tem partição de período."
    )
    return "\n".join(linhas)


def _section_span(lines: list[str], title: str) -> tuple[int, int] | None:
    """``(linha do título, fim exclusivo)`` da seção ``## title``."""
    start: int | None = None
    in_fence = False
    for i, line in enumerate(lines):
        if _FENCE.match(line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        match = _H2.match(line)
        if match:
            if start is not None:
                return start, i
            if match.group(1) == title:
                start = i
    return None if start is None else (start, len(lines))


def atualizar_variaveis(pagina_md: str, tabela: str, legenda: str | None = None) -> str:
    """Troca a tabela sob ``## Variáveis`` por ``tabela``, preservando o resto.

    O texto livre antes e depois da tabela, as outras seções e a quebra final da
    página ficam como estão. Sem tabela "Coluna no lake" na seção, ``tabela`` entra
    no fim da seção. Levanta :class:`DocFormatError` se a página não tem a seção.

    Com ``legenda`` (:func:`gerar_legenda_variaveis`), o texto entra logo abaixo do
    título da seção, entre :data:`LEGENDA_INICIO` e :data:`LEGENDA_FIM`: a página que
    já tem o bloco o troca, e a que não tem o ganha, sem mexer na introdução escrita
    à mão. Sem ``legenda`` (o padrão) o bloco, se existir, fica como está.
    """
    texto = _atualizar_tabela_variaveis(pagina_md, tabela)
    return texto if legenda is None else _aplicar_legenda(texto, legenda)


def _aplicar_legenda(pagina_md: str, legenda: str) -> str:
    lines = pagina_md.split("\n")
    span = _section_span(lines, "Variáveis")
    if span is None:  # pragma: no cover - a tabela já exigiu a seção
        raise DocFormatError(["a página não tem a seção '## Variáveis'"])
    start, end = span
    bloco = [LEGENDA_INICIO, "", *legenda.strip("\n").split("\n"), "", LEGENDA_FIM]
    ini = next(
        (i for i in range(start + 1, end) if lines[i].strip() == LEGENDA_INICIO), None
    )
    if ini is not None:
        fim = next(
            (i for i in range(ini + 1, end) if lines[i].strip() == LEGENDA_FIM), None
        )
        if fim is None:
            raise DocFormatError([f"marcador {LEGENDA_FIM} ausente na seção Variáveis"])
        return "\n".join([*lines[:ini], *bloco, *lines[fim + 1 :]])
    resto = lines[start + 1 :]
    if resto and resto[0].strip():
        resto.insert(0, "")
    return "\n".join([*lines[: start + 1], "", *bloco, *resto])


def _atualizar_tabela_variaveis(pagina_md: str, tabela: str) -> str:
    lines = pagina_md.split("\n")
    span = _section_span(lines, "Variáveis")
    if span is None:
        raise DocFormatError(["a página não tem a seção '## Variáveis'"])
    start, end = span
    table_lines = tabela.strip("\n").split("\n")

    first: int | None = None
    in_fence = False
    for i in range(start + 1, end):
        if _FENCE.match(lines[i]):
            in_fence = not in_fence
            continue
        if in_fence or not lines[i].strip().startswith("|"):
            continue
        cells = _split_row(lines[i])
        if cells and cells[0].strip("` ").lower() == VARIABLES_FIRST_COLUMN.lower():
            first = i
            break
    if first is not None:
        last = first
        while last + 1 < end and lines[last + 1].strip().startswith("|"):
            last += 1
        return "\n".join([*lines[:first], *table_lines, *lines[last + 1 :]])

    body_end = end
    while body_end - 1 > start and not lines[body_end - 1].strip():
        body_end -= 1
    head = lines[:body_end]
    if head[-1].strip():
        head.append("")
    tail = lines[body_end:]
    if tail and tail[0].strip():
        tail.insert(0, "")
    return "\n".join([*head, *table_lines, *tail])


def _cell_tipo(text: str) -> str:
    return text.strip().strip("`").strip().lower()


def _conferir_contrato(
    rel_schema: str,
    contrato: ContratoColunas,
    schema: Mapping[str, Any],
    parts: set[str],
    page_text: str,
) -> list[str]:
    """Achados do dataset com contrato (a), (b) e (c) do docstring do módulo."""
    schema_cols = [str(c["nome"]) for c in schema["colunas"]]
    ignoradas = parts | {c for c in schema_cols if _reservada(c)}
    out = conferir_nomes(rel_schema, contrato.colunas, schema_cols, ignoradas)

    table = _variables_rows(page_text)
    if table is None:
        return out
    header, rows = table
    idx = next(
        (i for i, h in enumerate(header) if h.strip("` ").lower() == "tipo"), None
    )
    if idx is None:
        out.append("a tabela de variáveis não tem a coluna 'Tipo'")
        return out
    arrow = {
        str(c["nome"]): [str(t) for t in c.get("tipos", [])] for c in schema["colunas"]
    }
    for row in rows:
        nome = _variable_name(row[0]) if row else ""
        if nome not in arrow or nome in parts or idx >= len(row):
            continue
        escrito = _cell_tipo(row[idx])
        for tipo in arrow[nome]:
            aceitos = tipos_legiveis_do_arrow(tipo)
            if aceitos is None:
                out.append(
                    f"variável {nome!r}: o tipo {tipo!r} do esquema não tem "
                    "equivalente na coluna 'Tipo'"
                )
            elif escrito not in aceitos:
                out.append(
                    f"variável {nome!r}: Tipo {row[idx]!r} não confere com o "
                    f"tipo {tipo!r} do esquema (esperado: "
                    + " ou ".join(sorted(aceitos))
                    + ")"
                )
    return out


def _reservada(nome: str) -> bool:
    return nome == "_origem" or nome.startswith(("geom_", "bbox_"))
