"""Testes de quantilica.core.docs (norma de documentação dos dados)."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from quantilica.core.docs import (
    DocFormatError,
    assert_fetcher_docs,
    check_fetcher_docs,
    parse_dataset_page,
    parse_variables_table,
    schema_from_lake,
    update_ficha,
    write_schema,
)

SECTIONS = [
    "Resumo",
    "Ficha técnica",
    "Origem e coleta",
    "Conteúdo",
    "Variáveis",
    "No lake",
    "Cuidados de uso",
    "Exemplos",
    "Referências",
]

HEADER = """\
---
dataset:
  id: {id}
  fonte: {fonte}
  titulo: Vendas
  resumo: Vendas mensais.
  orgao: Órgão X
  pagina_oficial: https://example.org/vendas
  licenca: CC-BY 4.0 (https://example.org/licenca)
  periodicidade: mensal
  cobertura: {{inicio: 2020-01, fim: {fim}}}
  unidade: uma venda
  granularidade: {{espacial: Brasil, temporal: mês}}
  formato_bruto: CSV, latin-1, ponto e vírgula
  lake: {{estado: {estado}, particoes: {particoes}, chave: [id_venda],
    colunas: 3{falta}}}
{colecao}  unidades_de_medida: {unidades}
  dados_pessoais: nenhum
  eras:
    - {{desde: 2022-01, mudanca: "novo layout"}}
  revisado_em: 2026-11-07
  versao_fetcher: 1.2.3
---
"""

VARS = """\
| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `id_venda` | ID | int | id | | |
| `valor` | VLR | double | valor | R$ | |
| `uf` | UF | string | estado | | |
"""


def page(
    *,
    id: str = "vendas",
    fonte: str = "alfa",
    fim: str = "em-curso",
    estado: str = "convertido",
    particoes: str = "[ano, mes]",
    unidades: str = "{valor: R$}",
    variables: str = VARS,
    sections: list[str] | None = None,
    marker: bool = True,
    falta: str | None = None,
    colecao: str | None = None,
) -> str:
    text = HEADER.format(
        id=id,
        fonte=fonte,
        fim=fim,
        estado=estado,
        particoes=particoes,
        unidades=unidades,
        falta=f', falta: "{falta}"' if falta else "",
        colecao=f"  colecao: {colecao}\n" if colecao else "",
    )
    text += "\n# Vendas\n\n"
    for title in sections or SECTIONS:
        text += f"## {title}\n\n"
        if title == "Ficha técnica" and marker:
            text += "<!-- gerado:ficha -->\n\n"
        if title == "Variáveis":
            text += variables + "\n"
        if title == "Exemplos":
            text += "```sql\n## nao e secao\nselect 1;\n```\n\n"
    return text


SCHEMA = {
    "fonte": "alfa",
    "dataset": "vendas",
    "gerado_em": "2026-11-07T00:00:00+00:00",
    "particoes": ["ano", "mes"],
    "colunas": [
        {"nome": "id_venda", "tipos": ["int64"]},
        {"nome": "valor", "tipos": ["double"]},
        {"nome": "uf", "tipos": ["string"]},
    ],
    "arquivos": 2,
}


def make_docs(
    root: Path,
    text: str | None = None,
    schema: dict | None = SCHEMA,
    readme: bool = True,
) -> Path:
    docs = root / "docs"
    (docs / "datasets").mkdir(parents=True)
    if readme:
        (docs / "README.md").write_text("# Alfa\n", encoding="utf-8")
    (docs / "datasets" / "vendas.md").write_text(text or page(), encoding="utf-8")
    if schema is not None:
        (docs / "datasets" / "vendas.schema.json").write_text(
            json.dumps(schema), encoding="utf-8"
        )
    return docs


def messages(problems, severity="error") -> str:
    return "\n".join(p.message for p in problems if p.severity == severity)


# --- caminho feliz -------------------------------------------------------------


def test_valid_docs_have_no_problems(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []
    assert_fetcher_docs(docs, ["vendas"], "alfa")


def test_parse_header_and_sections(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    header, sections = parse_dataset_page(docs / "datasets" / "vendas.md")
    assert header.id == "vendas"
    assert header.cobertura_inicio == "2020-01"
    assert header.cobertura_fim == "em-curso"
    assert header.lake_particoes == ["ano", "mes"]
    assert header.revisado_em == "2026-11-07"
    assert header.dados_pessoais is None
    assert header.unidades_de_medida == {"valor": "R$"}
    assert sections == SECTIONS  # '## nao e secao' dentro do bloco de código é ignorado


def test_variables_table_strips_backticks(tmp_path: Path) -> None:
    assert parse_variables_table(page()) == ["id_venda", "valor", "uf"]


def test_variables_table_keeps_exact_name_between_backticks() -> None:
    variables = VARS + (
        "| ` ESQ` | A | int | a | | |\n"
        "| `DIR ` | B | int | b | | |\n"
        "| ` AMBOS ` | C | int | c | | |\n"
        "| `  ` | D | int | d | | |\n"
        "| SEM_CRASE | E | int | e | | |\n"
    )
    assert parse_variables_table(page(variables=variables)) == [
        "id_venda",
        "valor",
        "uf",
        " ESQ",
        "DIR ",
        " AMBOS ",
        "  ",
        "SEM_CRASE",
    ]


def test_variables_table_unescapes_pipe_in_name() -> None:
    variables = VARS + (
        "| `Fração de Destilados\\|Lev\\|Cort` | A | text | a | | |\n"
        "| `Associado` | B | text | b com \\| na descrição | | |\n"
    )
    assert parse_variables_table(page(variables=variables)) == [
        "id_venda",
        "valor",
        "uf",
        "Fração de Destilados|Lev|Cort",
        "Associado",
    ]


# --- regras de erro -------------------------------------------------------------


def test_missing_page_and_orphan_page(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    out = messages(check_fetcher_docs(docs, ["vendas", "outro"], "alfa"))
    assert "dataset declarado sem página" in out
    out = messages(check_fetcher_docs(docs, [], "alfa"))
    assert "página sem dataset correspondente" in out


def test_missing_readme(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, readme=False)
    assert "página da fonte ausente" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


def test_id_and_fonte_must_match(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(id="outro", fonte="beta"))
    out = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "id 'outro'" in out
    assert "fonte 'beta'" in out


@pytest.mark.parametrize(
    ("kwargs", "needle"),
    [
        ({"estado": "pronto"}, "lake.estado"),
        ({"fim": "ontem"}, "cobertura.fim"),
        ({"fim": "2024-13"}, "cobertura.fim"),
    ],
)
def test_invalid_header_values(tmp_path: Path, kwargs, needle) -> None:
    docs = make_docs(tmp_path, page(**kwargs))
    assert needle in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_missing_required_field_and_bad_dates(tmp_path: Path) -> None:
    text = page().replace("  licenca: CC-BY 4.0 (https://example.org/licenca)\n", "")
    text = text.replace("revisado_em: 2026-11-07", "revisado_em: ontem")
    text = text.replace("dados_pessoais: nenhum", "dados_pessoais: [x]")
    docs = make_docs(tmp_path, text)
    out = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "campo obrigatório ausente: licenca" in out
    assert "revisado_em" in out
    assert "dados_pessoais" in out


def test_dados_pessoais_list_is_valid(tmp_path: Path) -> None:
    text = page().replace(
        "dados_pessoais: nenhum",
        "dados_pessoais:\n    - {coluna: nome, categoria: nome}",
    )
    path = tmp_path / "p.md"
    path.write_text(text, encoding="utf-8")
    header, _ = parse_dataset_page(path)
    assert header.dados_pessoais == [{"coluna": "nome", "categoria": "nome"}]


def test_no_front_matter(tmp_path: Path) -> None:
    path = tmp_path / "p.md"
    path.write_text("# sem cabeçalho\n", encoding="utf-8")
    with pytest.raises(DocFormatError):
        parse_dataset_page(path)


def test_missing_section(tmp_path: Path) -> None:
    secs = [s for s in SECTIONS if s != "Exemplos"]
    docs = make_docs(tmp_path, page(sections=secs))
    assert "seções ausentes: Exemplos" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


def test_sections_out_of_order(tmp_path: Path) -> None:
    secs = SECTIONS.copy()
    secs[0], secs[2] = secs[2], secs[0]
    docs = make_docs(tmp_path, page(sections=secs))
    assert "fora de ordem" in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_missing_marker(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(marker=False))
    assert "gerado:ficha" in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_convertido_requires_schema(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, schema=None)
    assert "sem esquema" in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_so_bruto_does_not_need_schema(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(estado="so-bruto", particoes="null"), schema=None)
    text = (docs / "datasets" / "vendas.md").read_text(encoding="utf-8")
    text = text.replace("chave: [id_venda], colunas: 3", "chave: null, colunas: null")
    (docs / "datasets" / "vendas.md").write_text(text, encoding="utf-8")
    # so-bruto não vai ao lake: o conversor não o declara e não há esquema.
    assert check_fetcher_docs(docs, [], "alfa") == []


def test_partitions_must_match_schema(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(particoes="[ano]"))
    assert "partições" in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_dictionary_must_cover_schema_exactly(tmp_path: Path) -> None:
    variables = VARS.replace("| `uf` | UF | string | estado | | |\n", "")
    variables += "| `fantasma` | X | int | x | | |\n"
    docs = make_docs(tmp_path, page(variables=variables))
    out = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "fora do dicionário: uf" in out
    assert "não estão no esquema: fantasma" in out


def test_partition_columns_may_be_in_dictionary_or_not(tmp_path: Path) -> None:
    variables = VARS + "| `ano` | A | int | ano | | |\n"
    docs = make_docs(tmp_path, page(variables=variables))
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []


def test_dictionary_without_table(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(variables="sem tabela\n"))
    assert "sem tabela" in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_units_warning_for_numeric_non_key_columns(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(unidades="null"))
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert "unidades_de_medida" in messages(problems, "warning")
    assert "valor" in messages(problems, "warning")
    assert "id_venda" not in messages(problems, "warning")  # é chave
    assert_fetcher_docs(docs, ["vendas"], "alfa")  # aviso não derruba


def test_assert_lists_problems(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, readme=False)
    with pytest.raises(AssertionError, match="página da fonte ausente"):
        assert_fetcher_docs(docs, ["vendas"], "alfa")


# --- estados, coleção, gramática do id e strict ---------------------------------


def lake_page(docs: Path, name: str, text: str) -> None:
    (docs / "datasets" / f"{name}.md").write_text(text, encoding="utf-8")


def test_estados_are_four() -> None:
    from quantilica.core.docs import LAKE_ESTADOS

    assert LAKE_ESTADOS == ("convertido", "parcial", "so-bruto", "catalogado")


def test_header_parses_colecao_and_falta(tmp_path: Path) -> None:
    docs = make_docs(
        tmp_path,
        page(estado="parcial", falta="anexos de 2010 a 2015", colecao="vendas"),
    )
    header, _ = parse_dataset_page(docs / "datasets" / "vendas.md")
    assert header.colecao == "vendas"
    assert header.lake_falta == "anexos de 2010 a 2015"
    assert header.parcial and not header.convertido and not header.catalogado


def test_header_without_new_fields(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    header, _ = parse_dataset_page(docs / "datasets" / "vendas.md")
    assert header.colecao is None
    assert header.lake_falta is None


def test_parcial_with_falta_is_clean(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(estado="parcial", falta="metade do bruto"))
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []
    assert check_fetcher_docs(docs, ["vendas"], "alfa", strict=True) == []


def test_parcial_without_falta_warns_then_errors_strict(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(estado="parcial"))
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert "lake.falta" in messages(problems, "warning")
    assert_fetcher_docs(docs, ["vendas"], "alfa")
    strict = check_fetcher_docs(docs, ["vendas"], "alfa", strict=True)
    assert "lake.falta" in messages(strict)
    with pytest.raises(AssertionError, match="lake.falta"):
        assert_fetcher_docs(docs, ["vendas"], "alfa", strict=True)


def test_parcial_gets_convertido_checks_as_warnings(tmp_path: Path) -> None:
    variables = VARS.replace("| `uf` | UF | string | estado | | |\n", "")
    docs = make_docs(
        tmp_path,
        page(estado="parcial", falta="x", particoes="[ano]", variables=variables),
    )
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    warned = messages(problems, "warning")
    assert "partições" in warned
    assert "fora do dicionário: uf" in warned
    assert_fetcher_docs(docs, ["vendas"], "alfa")
    strict = messages(check_fetcher_docs(docs, ["vendas"], "alfa", strict=True))
    assert "partições" in strict
    assert "fora do dicionário: uf" in strict


def test_parcial_without_schema(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(estado="parcial", falta="x"), schema=None)
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert "parcial sem esquema" in messages(problems, "warning")
    assert "parcial sem esquema" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa", strict=True)
    )


def catalogado_page(**kwargs) -> str:
    return page(estado="catalogado", particoes="null", **kwargs).replace(
        "chave: [id_venda], colunas: 3", "chave: null, colunas: null"
    )


def test_catalogado_page_without_declaration_is_allowed(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(), schema=SCHEMA)
    lake_page(docs, "futuro", catalogado_page(id="futuro"))
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert problems == []
    assert check_fetcher_docs(docs, ["vendas"], "alfa", strict=True) == []


def test_catalogado_page_is_still_structurally_checked(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    lake_page(docs, "futuro", catalogado_page(id="outro", marker=False))
    out = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "id 'outro'" in out
    assert "gerado:ficha" in out


def test_converted_orphan_page_still_errors(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    lake_page(docs, "solta", page(id="solta"))
    assert "página sem dataset correspondente" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


def so_bruto_page(**kwargs) -> str:
    return page(estado="so-bruto", particoes="null", **kwargs).replace(
        "chave: [id_venda], colunas: 3", "chave: null, colunas: null"
    )


def test_so_bruto_page_without_declaration_is_allowed(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(), schema=SCHEMA)
    lake_page(docs, "anexos", so_bruto_page(id="anexos"))
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []
    assert check_fetcher_docs(docs, ["vendas"], "alfa", strict=True) == []


def test_so_bruto_declared_by_converter_warns(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, so_bruto_page(id="vendas"), schema=None)
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert "so-bruto declarado pelo conversor" in messages(problems, "warning")
    assert "so-bruto declarado" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa", strict=True)
    )


def test_so_bruto_with_schema_warns(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, so_bruto_page(id="vendas"))
    problems = check_fetcher_docs(docs, [], "alfa")
    assert messages(problems) == ""
    assert "so-bruto não tem esquema" in messages(problems, "warning")


def test_catalogado_with_schema_warns_then_errors_strict(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, catalogado_page(id="vendas"))
    problems = check_fetcher_docs(docs, [], "alfa")
    assert messages(problems) == ""
    assert "catalogado não pode ter esquema" in messages(problems, "warning")
    strict = check_fetcher_docs(docs, [], "alfa", strict=True)
    assert "catalogado não pode ter esquema" in messages(strict)


def test_catalogado_declared_by_converter_warns(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, catalogado_page(id="vendas"), schema=None)
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert "catalogado declarado pelo conversor" in messages(problems, "warning")
    assert "catalogado declarado" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa", strict=True)
    )


def test_schema_without_page(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    (docs / "datasets" / "fantasma.schema.json").write_text(
        json.dumps(SCHEMA), encoding="utf-8"
    )
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert "sem página correspondente" in messages(problems, "warning")
    assert "sem página correspondente" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa", strict=True)
    )


def test_dataset_id_grammar_warns_then_errors_strict(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(id="vendas_2020"))
    (docs / "datasets" / "vendas.md").rename(docs / "datasets" / "vendas_2020.md")
    (docs / "datasets" / "vendas.schema.json").rename(
        docs / "datasets" / "vendas_2020.schema.json"
    )
    problems = check_fetcher_docs(docs, ["vendas_2020"], "alfa")
    assert messages(problems) == ""
    warned = messages(problems, "warning")
    assert "gramatica" in warned
    assert "periodo" in warned
    strict = messages(check_fetcher_docs(docs, ["vendas_2020"], "alfa", strict=True))
    assert "gramatica" in strict and "periodo" in strict


def test_dataset_id_repeats_source(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(id="vendas-alfa"))
    (docs / "datasets" / "vendas.md").rename(docs / "datasets" / "vendas-alfa.md")
    (docs / "datasets" / "vendas.schema.json").rename(
        docs / "datasets" / "vendas-alfa.schema.json"
    )
    problems = check_fetcher_docs(docs, ["vendas-alfa"], "alfa")
    assert "repeticao" in messages(problems, "warning")


def test_declared_dataset_without_page_also_checked(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    problems = check_fetcher_docs(docs, ["vendas", "Ruim_2020"], "alfa")
    assert "dataset declarado sem página" in messages(problems)
    assert "gramatica" in messages(problems, "warning")


def test_colecao_from_header_allows_long_id(tmp_path: Path) -> None:
    long_id = "tabela-" + "x" * 50
    docs = make_docs(tmp_path, page(id=long_id, colecao="tabela"))
    (docs / "datasets" / "vendas.md").rename(docs / "datasets" / f"{long_id}.md")
    (docs / "datasets" / "vendas.schema.json").rename(
        docs / "datasets" / f"{long_id}.schema.json"
    )
    assert check_fetcher_docs(docs, [long_id], "alfa") == []


def test_colecao_header_without_prefix_warns(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(colecao="outra"))
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert "colecao" in messages(problems, "warning")
    assert messages(problems) == ""


def test_strict_does_not_change_existing_warnings(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(unidades="null"))
    strict = check_fetcher_docs(docs, ["vendas"], "alfa", strict=True)
    assert messages(strict) == ""
    assert "unidades_de_medida" in messages(strict, "warning")


# --- ficha ----------------------------------------------------------------------


def test_update_ficha_is_idempotent_and_local(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    path = docs / "datasets" / "vendas.md"
    assert update_ficha(path) is True
    once = path.read_text(encoding="utf-8")
    assert "| Dataset | `alfa/vendas` |" in once
    assert once.index("<!-- gerado:ficha -->") < once.index("## Origem e coleta")
    assert "## Origem e coleta" in once
    assert update_ficha(path) is False
    assert path.read_text(encoding="utf-8") == once
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []


def test_update_ficha_replaces_stale_block(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    path = docs / "datasets" / "vendas.md"
    text = path.read_text(encoding="utf-8").replace(
        "<!-- gerado:ficha -->\n", "<!-- gerado:ficha -->\n\n| velho | x |\n"
    )
    path.write_text(text, encoding="utf-8")
    update_ficha(path)
    assert "velho" not in path.read_text(encoding="utf-8")


def test_update_ficha_without_marker(tmp_path: Path) -> None:
    docs = make_docs(tmp_path, page(marker=False))
    with pytest.raises(DocFormatError):
        update_ficha(docs / "datasets" / "vendas.md")


# --- schema_from_lake -----------------------------------------------------------


def test_schema_from_lake(tmp_path: Path) -> None:
    base = tmp_path / "alfa" / "vendas"
    for mes, valor_dtype in ((1, pl.Float64), (2, pl.Utf8)):
        d = base / "ano=2024" / f"mes={mes}"
        d.mkdir(parents=True)
        pl.DataFrame(
            {"id_venda": [1], "valor": pl.Series([1], dtype=valor_dtype)}
            if valor_dtype is pl.Float64
            else {"id_venda": [1], "valor": ["1"], "extra": ["x"]}
        ).write_parquet(d / "part.parquet")
    (base / "_dataset.json").write_text("{}", encoding="utf-8")
    ignored = base / "ano=2024" / "mes=2" / "x.parquet.tmp"
    ignored.write_bytes(b"lixo")
    hidden = base / "_staging"
    hidden.mkdir()
    pl.DataFrame({"zzz": [1]}).write_parquet(hidden / "a.parquet")

    schema = schema_from_lake(tmp_path, "alfa", "vendas")
    assert schema["fonte"] == "alfa"
    assert schema["dataset"] == "vendas"
    assert schema["particoes"] == ["ano", "mes"]
    assert schema["arquivos"] == 2
    cols = {c["nome"]: c["tipos"] for c in schema["colunas"]}
    assert cols["id_venda"] == ["int64"]
    assert cols["valor"] == ["double", "string"] or cols["valor"] == [
        "double",
        "large_string",
    ]
    assert "extra" in cols
    assert "zzz" not in cols
    assert "gerado_em" in schema


def test_schema_from_lake_missing(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        schema_from_lake(tmp_path, "alfa", "nada")


def test_write_schema_keeps_file_when_unchanged(tmp_path: Path) -> None:
    path = tmp_path / "a.schema.json"
    first = {**SCHEMA, "gerado_em": "2026-01-01T00:00:00+00:00"}
    assert write_schema(path, first) is True
    again = {**SCHEMA, "gerado_em": "2027-01-01T00:00:00+00:00"}
    assert write_schema(path, again) is False
    assert json.loads(path.read_text(encoding="utf-8"))["gerado_em"].startswith("2026")
    assert write_schema(path, {**again, "arquivos": 9}) is True


# --- nomes de coluna com espaço nas pontas ---------------------------------------


VARS_2 = VARS.replace("| `uf` | UF | string | estado | | |\n", "")


def schema_with(*names: str) -> dict:
    """Esquema de referência com estas colunas (o cabeçalho declara 3)."""
    return {
        **SCHEMA,
        "colunas": [{"nome": n, "tipos": ["string"]} for n in names],
    }


@pytest.mark.parametrize("name", [" ESQ", "DIR ", " AMBOS ", "  DOIS  "])
def test_dictionary_with_exact_name_has_no_problems(tmp_path: Path, name: str) -> None:
    variables = f"{VARS_2}| `{name}` | X | string | x | | |\n"
    docs = make_docs(
        tmp_path,
        page(variables=variables),
        schema_with("id_venda", "valor", name),
    )
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []


@pytest.mark.parametrize("name", [" ESQ", "DIR ", " AMBOS "])
def test_trimmed_name_in_old_page_warns_with_exact_name(
    tmp_path: Path, name: str
) -> None:
    variables = f"{VARS_2}| `{name.strip()}` | X | string | x | | |\n"
    docs = make_docs(
        tmp_path,
        page(variables=variables),
        schema_with("id_venda", "valor", name),
    )
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""  # aviso, não erro
    warning = messages(problems, "warning")
    assert f"{name.strip()!r} difere do nome exato" in warning
    assert f"coluna no lake, {name!r}," in warning
    assert f"`{name}`" in warning
    assert_fetcher_docs(docs, ["vendas"], "alfa")


def test_trimmed_name_does_not_hide_a_missing_column(tmp_path: Path) -> None:
    # esquema tem " ESQ" e "outra"; a página aparou " ESQ" e não tem "outra"
    variables = f"{VARS_2}| `ESQ` | X | string | x | | |\n"
    docs = make_docs(
        tmp_path,
        page(variables=variables),
        schema_with("id_venda", "valor", " ESQ", "outra"),
    )
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert "fora do dicionário: outra" in messages(problems)
    assert "ESQ" not in messages(problems)
    assert "difere do nome exato" in messages(problems, "warning")


def test_exact_names_take_precedence_over_trimmed_match(tmp_path: Path) -> None:
    # colunas "A" e " A": a página escreve as duas exatas, sem aviso
    variables = f"{VARS_2}| `A` | X | string | x | | |\n| ` A` | X | string | x | | |\n"
    docs = make_docs(
        tmp_path,
        page(variables=variables),
        schema_with("id_venda", "valor", "A", " A"),
    )
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert "difere do nome exato" not in messages(problems, "warning")


def test_unknown_name_with_spaces_is_still_an_error(tmp_path: Path) -> None:
    variables = f"{VARS}| ` OUTRA ` | X | string | x | | |\n"
    docs = make_docs(tmp_path, page(variables=variables))
    assert "não estão no esquema:  OUTRA " in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


@pytest.mark.parametrize("written", [" Bônus ", "Bônus ", " Bônus"])
def test_spaced_name_in_page_with_trimmed_schema_warns(
    tmp_path: Path, written: str
) -> None:
    # esquema aparado, página com espaços: a diferença é só de espaços
    variables = f"{VARS_2}| `{written}` | X | string | x | | |\n"
    docs = make_docs(
        tmp_path,
        page(variables=variables),
        schema_with("id_venda", "valor", "Bônus"),
    )
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    warning = messages(problems, "warning")
    assert f"{written!r} difere do nome exato da coluna no lake, 'Bônus'," in warning
    assert "escreva `Bônus`" in warning


def test_several_spaced_variants_of_one_column_all_warn(tmp_path: Path) -> None:
    variables = (
        f"{VARS_2}| `X ` | X | string | x | | |\n| ` X` | X | string | x | | |\n"
    )
    docs = make_docs(
        tmp_path,
        page(variables=variables),
        schema_with("id_venda", "valor", "X"),
    )
    problems = check_fetcher_docs(docs, ["vendas"], "alfa")
    assert messages(problems) == ""
    assert messages(problems, "warning").count("difere do nome exato") == 2
