"""Testes de quantilica.core.docs (norma de documentação dos dados)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import polars as pl
import pytest

from quantilica.core.docs import (
    LEGENDA_FIM,
    LEGENDA_INICIO,
    DocFormatError,
    assert_fetcher_docs,
    atualizar_variaveis,
    check_fetcher_docs,
    contratos_do_repositorio,
    gerar_legenda_variaveis,
    gerar_tabela_variaveis,
    ler_contratos,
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


# --- contrato de colunas: tabela Variáveis e checagens ---------------------------

CONTRATO = """\
[dataset]
id = "vendas"
contract_version = 2

[[coluna]]
nome = "id_venda"
nome_na_fonte = ["ID", "id_venda_antigo"]
tipo = "int64"
descricao = "Identificador da venda."

[[coluna]]
nome = "valor"
nome_na_fonte = "VLR"
tipo = "float64"
descricao = "Valor vendido."
unidade = "R$"

[[coluna]]
nome = "uf"
tipo = "string"
descricao = "Estado da venda."
"""

TODOS_OS_TIPOS = """\
[dataset]
id = "tipos"

[[coluna]]
nome = "a_texto"
tipo = "string"
descricao = "a"
[[coluna]]
nome = "b_int32"
tipo = "int32"
descricao = "b"
[[coluna]]
nome = "c_int64"
tipo = "int64"
descricao = "c"
[[coluna]]
nome = "d_decimal"
tipo = "decimal(18, 2)"
descricao = "d"
[[coluna]]
nome = "e_numero"
tipo = "float64"
descricao = "e"
[[coluna]]
nome = "f_data"
tipo = "date"
formato = "ymd"
descricao = "f"
[[coluna]]
nome = "g_data_hora"
tipo = "timestamp"
formato = "iso"
descricao = "g"
[[coluna]]
nome = "h_data_hora_utc"
tipo = "timestamp_utc"
formato = "iso"
descricao = "h"
[[coluna]]
nome = "i_logico"
tipo = "bool"
verdadeiro = ["S"]
falso = ["N"]
descricao = "i"
"""


def write_contrato(root: Path, text: str = CONTRATO, name: str = "vendas") -> Path:
    folder = root / "src" / "alfa_fetcher" / "contratos"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.columns.toml"
    path.write_text(text, encoding="utf-8")
    return path


def contrato_de(text: str, tmp_path: Path, name: str):
    return ler_contratos(write_contrato(tmp_path, text, name).parent)[name]


def linhas(tabela: str) -> list[list[str]]:
    return [
        [c.strip() for c in line.strip("|").split("|")]
        for line in tabela.splitlines()[2:]
    ]


def test_gerar_tabela_traduz_cada_tipo(tmp_path: Path) -> None:
    contrato = contrato_de(TODOS_OS_TIPOS, tmp_path, "tipos")
    tabela = gerar_tabela_variaveis(contrato)
    assert tabela.splitlines()[0] == (
        "| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |"
    )
    assert [r[2] for r in linhas(tabela)] == [
        "texto",
        "inteiro",
        "inteiro",
        "decimal",
        "número",
        "data",
        "data e hora",
        "data e hora",
        "lógico",
    ]
    assert linhas(tabela)[0][:2] == ["`a_texto`", "—"]
    assert parse_variables_table("## Variáveis\n\n" + tabela) == [
        c.nome for c in contrato.colunas
    ]


def test_gerar_tabela_fonte_unidade_e_periodo(tmp_path: Path) -> None:
    contrato = contrato_de(CONTRATO, tmp_path, "vendas")
    schema = {
        "colunas": [
            {"nome": "id_venda", "periodo_inicio": "2020-01", "periodo_fim": "2026-08"},
            {"nome": "valor", "periodo_inicio": "2022-01", "periodo_fim": "2022-01"},
        ]
    }
    rows = linhas(gerar_tabela_variaveis(contrato, schema))
    assert rows[0] == [
        "`id_venda`",
        "`ID` / `id_venda_antigo`",
        "inteiro",
        "Identificador da venda.",
        "—",
        "2020-01 a 2026-08",
    ]
    assert rows[1][1] == "`VLR`"
    assert rows[1][4] == "R$"
    assert rows[1][5] == "2022-01"  # início = fim
    assert rows[2][5] == "—"  # coluna sem período no esquema
    assert linhas(gerar_tabela_variaveis(contrato))[0][5] == "—"  # sem esquema


def test_gerar_tabela_escapa_pipe_na_descricao(tmp_path: Path) -> None:
    texto = CONTRATO.replace("Estado da venda.", "A | B")
    contrato = contrato_de(texto, tmp_path, "vendas")
    tabela = gerar_tabela_variaveis(contrato)
    assert "A \\| B" in tabela
    assert len(parse_variables_table("## Variáveis\n\n" + tabela)) == 3


PAGINA = """\
# Vendas

## Resumo

Texto.

## Variáveis

Introdução livre sobre as colunas.

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `velha` | X | int | velha | | |

Nota depois da tabela.

## No lake

| Coluna no lake | Outra |
|---|---|
| `fica` | intacta |
"""

TABELA = "| Coluna no lake | Tipo |\n|---|---|\n| `nova` | texto |"


def test_atualizar_variaveis_troca_so_a_tabela() -> None:
    novo = atualizar_variaveis(PAGINA, TABELA)
    assert novo == PAGINA.replace(
        "| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos "
        "| Período |\n|---|---|---|---|---|---|\n| `velha` | X | int | velha | | |",
        TABELA,
    )
    assert "Introdução livre sobre as colunas." in novo
    assert "Nota depois da tabela." in novo
    assert "| `fica` | intacta |" in novo
    assert atualizar_variaveis(novo, TABELA) == novo  # idempotente


def test_atualizar_variaveis_sem_secao() -> None:
    with pytest.raises(DocFormatError, match="Variáveis"):
        atualizar_variaveis("# T\n\n## Resumo\n\ntexto\n", TABELA)


def test_atualizar_variaveis_ignora_titulo_em_bloco_de_codigo() -> None:
    texto = "## Resumo\n\n```\n## Variáveis\n```\n"
    with pytest.raises(DocFormatError):
        atualizar_variaveis(texto, TABELA)


def test_atualizar_variaveis_secao_sem_tabela_acrescenta() -> None:
    texto = "## Variáveis\n\nSó texto.\n\n## No lake\n\nx\n"
    assert atualizar_variaveis(texto, TABELA) == (
        "## Variáveis\n\nSó texto.\n\n" + TABELA + "\n\n## No lake\n\nx\n"
    )
    ultima = "## Variáveis\n"
    assert atualizar_variaveis(ultima, TABELA) == "## Variáveis\n\n" + TABELA + "\n"


def test_atualizar_variaveis_pagina_real(tmp_path: Path) -> None:
    contrato = contrato_de(CONTRATO, tmp_path, "vendas")
    novo = atualizar_variaveis(page(), gerar_tabela_variaveis(contrato, SCHEMA))
    assert parse_variables_table(novo) == ["id_venda", "valor", "uf"]
    assert "R$" in novo
    assert novo.count("## Variáveis") == 1
    header, sections = parse_dataset_page_text(tmp_path, novo)
    assert sections == SECTIONS


def parse_dataset_page_text(root: Path, text: str):
    path = root / "p.md"
    path.write_text(text, encoding="utf-8")
    return parse_dataset_page(path)


def test_ler_contratos_de_pasta_e_de_pacote(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_contrato(tmp_path)
    pasta = tmp_path / "src" / "alfa_fetcher" / "contratos"
    contratos = ler_contratos(pasta)
    assert list(contratos) == ["vendas"]
    assert contratos["vendas"].versao == 2
    assert contratos["vendas"].colunas[1].nome_na_fonte == ("VLR",)
    assert contratos_do_repositorio(tmp_path) == contratos

    (tmp_path / "src" / "alfa_fetcher" / "__init__.py").write_text("", "utf-8")
    monkeypatch.syspath_prepend(str(tmp_path / "src"))
    assert ler_contratos("alfa_fetcher") == contratos
    (tmp_path / "src" / "sem_contratos").mkdir()
    (tmp_path / "src" / "sem_contratos" / "__init__.py").write_text("", "utf-8")
    assert ler_contratos("sem_contratos") == {}
    with pytest.raises(ValueError, match="não encontrado"):
        ler_contratos("pacote_que_nao_existe_xyz")
    assert contratos_do_repositorio(tmp_path / "vazio") == {}


@pytest.mark.parametrize(
    ("texto", "mensagem"),
    [
        ("[dataset\n", "ilegível"),
        ("[[coluna]]\nnome='a'\ntipo='string'\n", "falta \\[dataset\\]"),
        (CONTRATO.replace('id = "vendas"', 'id = "outro"'), "diferente do nome"),
        (CONTRATO.replace('tipo = "int64"', 'tipo = "inteiro"'), "tipo 'inteiro'"),
        ('[dataset]\nid = "vendas"\n', "nenhuma"),
        (CONTRATO.replace('"VLR"', "3"), "nome_na_fonte"),
    ],
)
def test_ler_contratos_invalido(tmp_path: Path, texto: str, mensagem: str) -> None:
    pasta = write_contrato(tmp_path, texto).parent
    with pytest.raises(DocFormatError, match=mensagem):
        ler_contratos(pasta)


def docs_com_contrato(
    root: Path, *, tipos=("inteiro", "número", "texto"), **kw
) -> Path:
    schema = kw.pop("schema", SCHEMA)
    tabela = gerar_tabela_variaveis(contrato_de(CONTRATO, root, "vendas"), schema)
    linhas_ = tabela.splitlines()
    for i, tipo in enumerate(tipos):
        cells = linhas_[2 + i].split(" | ")
        cells[2] = tipo
        linhas_[2 + i] = " | ".join(cells)
    texto = page(variables="\n".join(linhas_) + "\n")
    return make_docs(root, text=texto, schema=schema, **kw)


def test_com_contrato_tudo_certo(tmp_path: Path) -> None:
    docs = docs_com_contrato(tmp_path)
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []


def test_contrato_ignora_reservadas_e_particoes(tmp_path: Path) -> None:
    schema = {
        **SCHEMA,
        "colunas": [
            *SCHEMA["colunas"],
            {"nome": "_origem", "tipos": ["string"]},
            {"nome": "geom_wkb", "tipos": ["binary"]},
            {"nome": "bbox_minx", "tipos": ["double"]},
            {"nome": "ano", "tipos": ["int32"]},  # partição também física
        ],
    }
    docs = docs_com_contrato(tmp_path, schema=schema)
    # A página não documenta as reservadas nem a partição: nenhum erro.
    (docs / "datasets" / "vendas.schema.json").write_text(json.dumps(schema), "utf-8")
    assert messages(check_fetcher_docs(docs, ["vendas"], "alfa")) == ""


def test_contrato_a_colunas_diferentes_do_esquema(tmp_path: Path) -> None:
    schema = {
        **SCHEMA,
        "colunas": [*SCHEMA["colunas"][:2], {"nome": "extra", "tipos": ["string"]}],
    }
    docs = docs_com_contrato(tmp_path)
    (docs / "datasets" / "vendas.schema.json").write_text(json.dumps(schema), "utf-8")
    msg = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "colunas do contrato que não estão no esquema" in msg
    assert "uf" in msg
    assert "colunas do esquema docs/datasets/vendas.schema.json que não estão" in msg
    assert "extra" in msg


@pytest.mark.parametrize(
    ("tipo_arrow", "tipos_validos"),
    [
        ("string", {"texto"}),
        ("int32", {"inteiro"}),
        ("int64", {"inteiro"}),
        ("double", {"número", "decimal"}),
        ("float", {"número", "decimal"}),
        ("decimal128(18, 2)", {"decimal"}),
        ("date32[day]", {"data"}),
        ("timestamp[us]", {"data e hora"}),
        ("timestamp[us, tz=UTC]", {"data e hora"}),
        ("bool", {"lógico"}),
        ("time64[us]", {"hora"}),
        ("time32[s]", {"hora"}),
    ],
)
def test_contrato_b_tipo_compativel_com_arrow(
    tmp_path: Path, tipo_arrow: str, tipos_validos: set[str]
) -> None:
    todos = {
        "texto",
        "inteiro",
        "número",
        "decimal",
        "data",
        "data e hora",
        "lógico",
        "hora",
    }
    schema = {
        **SCHEMA,
        "colunas": [
            {"nome": "id_venda", "tipos": ["int64"]},
            {"nome": "valor", "tipos": ["double"]},
            {"nome": "uf", "tipos": [tipo_arrow]},
        ],
    }
    for tipo in sorted(todos):
        raiz = tmp_path / tipo.replace(" ", "_")
        docs = docs_com_contrato(raiz, tipos=("inteiro", "número", tipo), schema=schema)
        erros = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
        if tipo in tipos_validos:
            assert erros == "", (tipo_arrow, tipo)
        else:
            assert "Tipo" in erros and "uf" in erros, (tipo_arrow, tipo)


def test_contrato_b_tipo_arrow_sem_equivalente(tmp_path: Path) -> None:
    schema = {
        **SCHEMA,
        "colunas": [*SCHEMA["colunas"][:2], {"nome": "uf", "tipos": ["binary"]}],
    }
    docs = docs_com_contrato(tmp_path, schema=schema)
    assert "não tem equivalente" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


def test_contrato_b_exige_coluna_tipo(tmp_path: Path) -> None:
    variaveis = (
        "| Coluna no lake | Descrição |\n|---|---|\n"
        "| `id_venda` | a |\n| `valor` | b |\n| `uf` | c |\n"
    )
    docs = make_docs(tmp_path, text=page(variables=variaveis))
    write_contrato(tmp_path)
    assert "não tem a coluna 'Tipo'" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


def test_contrato_c_descricao_vazia(tmp_path: Path) -> None:
    texto = CONTRATO.replace('descricao = "Valor vendido."', 'descricao = "  "')
    texto = texto.replace('descricao = "Estado da venda."\n', "")
    docs = docs_com_contrato(tmp_path)
    write_contrato(tmp_path, texto)
    msg = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "colunas do contrato sem descrição: valor, uf" in msg


def test_contrato_com_estado_parcial_tambem_e_erro(tmp_path: Path) -> None:
    docs = docs_com_contrato(tmp_path, tipos=("inteiro", "número", "data"))
    pagina = docs / "datasets" / "vendas.md"
    pagina.write_text(
        pagina.read_text("utf-8").replace(
            "estado: convertido", 'estado: parcial, falta: "2019"'
        ),
        "utf-8",
    )
    assert "Tipo" in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_contrato_sem_pagina(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    write_contrato(tmp_path, CONTRATO.replace("vendas", "outro"), "outro")
    assert "contrato de colunas sem página" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


def test_contrato_invalido_vira_erro(tmp_path: Path) -> None:
    docs = make_docs(tmp_path)
    write_contrato(tmp_path, "[dataset\n")
    assert "contrato de colunas inválido" in messages(
        check_fetcher_docs(docs, ["vendas"], "alfa")
    )


def test_sem_contrato_o_comportamento_nao_muda(tmp_path: Path) -> None:
    """Tipo escrito à mão ('int', 'double') e sem contrato: nada é conferido."""
    docs = make_docs(tmp_path)
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []
    # Pasta de contratos vazia ou sem o dataset: também não conta.
    (tmp_path / "src" / "alfa_fetcher" / "contratos").mkdir(parents=True)
    assert check_fetcher_docs(docs, ["vendas"], "alfa") == []
    # E o mesmo dicionário com um contrato passaria a ser erro (tipo 'int').
    write_contrato(tmp_path)
    assert "Tipo" in messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    # Contratos desligados explicitamente voltam ao comportamento antigo.
    assert check_fetcher_docs(docs, ["vendas"], "alfa", contratos={}) == []


def test_contratos_por_argumento_e_assert(tmp_path: Path) -> None:
    docs = docs_com_contrato(tmp_path)
    pasta = tmp_path / "src" / "alfa_fetcher" / "contratos"
    assert_fetcher_docs(docs, ["vendas"], "alfa", contratos=pasta)
    ruim = make_docs(tmp_path / "b")
    with pytest.raises(AssertionError, match="Tipo"):
        assert_fetcher_docs(ruim, ["vendas"], "alfa", contratos=pasta)


def test_legenda_descreve_o_contrato_tipado(tmp_path: Path) -> None:
    contrato = contrato_de(CONTRATO, tmp_path, "vendas")
    legenda = gerar_legenda_variaveis(contrato)
    for trecho in (
        "Coluna no lake",
        "Na fonte",
        "Tipo",
        "Nulos",
        "Período",
        "sentinelas",
    ):
        assert trecho in legenda
    assert "Unidade / códigos" in legenda  # o contrato declara unidade (R$)
    assert "mudou o nome ao longo do tempo" in legenda  # id_venda tem duas fontes
    assert gerar_legenda_variaveis(contrato) == legenda  # determinística
    assert "|" not in legenda  # nunca parece uma segunda tabela

    simples = contrato_de(
        '[dataset]\nid = "s"\n\n[[coluna]]\nnome = "a"\ntipo = "string"\n'
        'nome_na_fonte = ["A"]\ndescricao = "Texto."\n',
        tmp_path,
        "s",
    )
    curta = gerar_legenda_variaveis(simples)
    assert "Unidade / códigos" not in curta
    assert "mudou o nome" not in curta
    assert "datas e horas" not in curta


def test_atualizar_variaveis_com_legenda_insere_troca_e_preserva() -> None:
    novo = atualizar_variaveis(PAGINA, TABELA, "Legenda 1.")
    secao = novo.split("## Variáveis")[1].split("## No lake")[0]
    assert secao.startswith(f"\n\n{LEGENDA_INICIO}\n\nLegenda 1.\n\n{LEGENDA_FIM}\n\n")
    assert "Introdução livre sobre as colunas." in secao  # a intro manual fica
    assert "Nota depois da tabela." in secao
    assert "| `fica` | intacta |" in novo
    assert atualizar_variaveis(novo, TABELA, "Legenda 1.") == novo  # idempotente
    trocado = atualizar_variaveis(novo, TABELA, "Legenda 2.")
    assert "Legenda 2." in trocado and "Legenda 1." not in trocado
    assert trocado.count(LEGENDA_INICIO) == 1
    # sem legenda o bloco existente fica como está
    assert atualizar_variaveis(novo, TABELA) == novo


def test_atualizar_variaveis_legenda_sem_marcador_final() -> None:
    pagina = PAGINA.replace("## Variáveis\n", f"## Variáveis\n\n{LEGENDA_INICIO}\n", 1)
    with pytest.raises(DocFormatError, match="marcador"):
        atualizar_variaveis(pagina, TABELA, "x")


def test_legenda_nao_quebra_o_dicionario_da_pagina() -> None:
    novo = atualizar_variaveis(PAGINA, TABELA, gerar_legenda_variaveis_exemplo())
    assert parse_variables_table(novo) == ["nova"]


def gerar_legenda_variaveis_exemplo() -> str:
    return "Cada linha é uma coluna.\n\n- **Tipo**: o tipo.\n- **Nulos**: vazio."


# --- contrato de colunas: série anual ------------------------------------------

CONTRATO_SERIE = """\
[dataset]
id = "vendas"
contract_version = 2

[[coluna]]
nome = "id_venda"
tipo = "int64"
descricao = "Identificador da venda."

[[coluna]]
nome = "valor_ano_{ano}"
nome_na_fonte = ["ANO {ano}"]
anos = [2000, 2099]
tipo = "float64"
unidade = "R$"
descricao = "Valor vendido em {ano}."

[[coluna]]
nome = "uf"
tipo = "string"
descricao = "Estado da venda."
"""


def esquema_serie(*anos: int, extra: tuple[str, ...] = ()) -> dict:
    colunas = [{"nome": "id_venda", "tipos": ["int64"]}]
    colunas += [{"nome": f"valor_ano_{a}", "tipos": ["double"]} for a in anos]
    colunas += [{"nome": n, "tipos": ["double"]} for n in extra]
    colunas.append({"nome": "uf", "tipos": ["string"]})
    return {**SCHEMA, "colunas": colunas}


def docs_com_serie(
    root: Path,
    schema: dict,
    contrato: str = CONTRATO_SERIE,
    tabela_de: dict | None = None,
    unidades: str = "{valor: R$}",
) -> Path:
    """Páginas com a tabela gerada de ``tabela_de`` (por padrão, do próprio esquema)."""
    tabela = gerar_tabela_variaveis(
        contrato_de(contrato, root, "vendas"), tabela_de or schema
    )
    texto = page(variables=tabela + "\n", unidades=unidades)
    return make_docs(root, text=texto, schema=schema)


def erros_da_serie(docs: Path) -> str:
    return messages(check_fetcher_docs(docs, ["vendas"], "alfa"))


def test_ler_contrato_com_serie_marca_a_coluna(tmp_path: Path) -> None:
    contrato = contrato_de(CONTRATO_SERIE, tmp_path, "vendas")
    assert [c.anos for c in contrato.colunas] == [None, (2000, 2099), None]
    assert contrato.colunas[1].nome == "valor_ano_{ano}"
    assert contrato.colunas[1].nome_na_fonte == ("ANO {ano}",)


def test_tabela_da_serie_tem_uma_linha_por_ano_do_esquema(tmp_path: Path) -> None:
    contrato = contrato_de(CONTRATO_SERIE, tmp_path, "vendas")
    schema = esquema_serie(2025, 2024)
    schema["colunas"][1]["periodo_inicio"] = "2024"
    schema["colunas"][1]["periodo_fim"] = "2026"
    rows = linhas(gerar_tabela_variaveis(contrato, schema))
    assert [r[0] for r in rows] == [
        "`id_venda`",
        "`valor_ano_2024`",
        "`valor_ano_2025`",
        "`uf`",
    ]
    assert rows[1] == [
        "`valor_ano_2024`",
        "`ANO 2024`",
        "número",
        "Valor vendido em 2024.",
        "R$",
        "—",
    ]
    assert rows[2][1:4] == ["`ANO 2025`", "número", "Valor vendido em 2025."]
    assert rows[2][5] == "2024 a 2026"  # o período é o da coluna daquele ano


def test_tabela_da_serie_sem_esquema_fica_com_o_modelo(tmp_path: Path) -> None:
    contrato = contrato_de(CONTRATO_SERIE, tmp_path, "vendas")
    rows = linhas(gerar_tabela_variaveis(contrato))
    assert rows[1][:2] == ["`valor_ano_{ano}`", "`ANO {ano}`"]
    assert [r[0] for r in linhas(gerar_tabela_variaveis(contrato, {}))] == [
        "`id_venda`",
        "`uf`",
    ]


def test_serie_coberta_pelo_esquema_passa(tmp_path: Path) -> None:
    docs = docs_com_serie(tmp_path, esquema_serie(2023, 2024, 2025))
    assert erros_da_serie(docs) == ""


def test_serie_aceita_o_ano_novo_do_esquema(tmp_path: Path) -> None:
    antigo = esquema_serie(2025, 2026)
    novo = esquema_serie(2025, 2026, 2027)
    assert erros_da_serie(docs_com_serie(tmp_path, novo)) == ""
    # Esquema com o ano novo e a tabela de antes: só o dicionário reclama.
    velho = docs_com_serie(tmp_path / "b", novo, tabela_de=antigo)
    msg = erros_da_serie(velho)
    assert "colunas do esquema fora do dicionário: valor_ano_2027" in msg
    assert "não estão no contrato" not in msg


@pytest.mark.parametrize("fora", ["valor_ano_1999", "valor_ano_2100"])
def test_serie_nao_cobre_ano_fora_da_faixa(tmp_path: Path, fora: str) -> None:
    schema = esquema_serie(2025, extra=(fora,))
    docs = docs_com_serie(tmp_path, schema)
    msg = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert (
        "colunas do esquema docs/datasets/vendas.schema.json que não estão no "
        f"contrato: {fora}"
    ) in msg
    assert "contrato que não estão no esquema" not in msg


def test_serie_nao_cobre_ano_de_cinco_digitos_nem_outro_nome(tmp_path: Path) -> None:
    schema = esquema_serie(2025, extra=("valor_ano_20266", "valor_ano_abcd"))
    msg = erros_da_serie(docs_com_serie(tmp_path, schema))
    assert "não estão no contrato: valor_ano_20266, valor_ano_abcd" in msg


def test_serie_que_nao_cobre_nenhuma_coluna_aparece_com_o_modelo(
    tmp_path: Path,
) -> None:
    docs = docs_com_serie(tmp_path, esquema_serie())
    msg = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert (
        "colunas do contrato que não estão no esquema "
        "docs/datasets/vendas.schema.json: valor_ano_{ano}"
    ) in msg


def test_serie_com_sufixo_no_modelo(tmp_path: Path) -> None:
    contrato = CONTRATO_SERIE.replace("valor_ano_{ano}", "{ano}_valor")
    schema = esquema_serie()
    schema["colunas"][1:1] = [{"nome": "2025_valor", "tipos": ["double"]}]
    assert erros_da_serie(docs_com_serie(tmp_path, schema, contrato)) == ""


def test_serie_sem_descricao_e_recusada(tmp_path: Path) -> None:
    contrato = CONTRATO_SERIE.replace('descricao = "Valor vendido em {ano}."\n', "")
    docs = docs_com_serie(tmp_path, esquema_serie(2025), contrato)
    msg = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "colunas do contrato sem descrição: valor_ano_{ano}" in msg


def test_serie_confere_o_tipo_de_cada_ano(tmp_path: Path) -> None:
    schema = esquema_serie(2024, 2025)
    schema["colunas"][2]["tipos"] = ["string"]
    msg = erros_da_serie(docs_com_serie(tmp_path, schema))
    assert "variável 'valor_ano_2025'" in msg
    assert "valor_ano_2024" not in msg


def test_unidades_de_medida_segue_listando_cada_coluna_de_ano(tmp_path: Path) -> None:
    """O aviso das unidades continua por coluna: o ano novo pede a linha dele."""
    schema = esquema_serie(2024, 2025)
    completo = docs_com_serie(
        tmp_path, schema, unidades="{valor_ano_2024: R$, valor_ano_2025: R$}"
    )
    avisos = messages(check_fetcher_docs(completo, ["vendas"], "alfa"), "warning")
    assert "unidades_de_medida" not in avisos
    schema = esquema_serie(2024, 2025, 2027)
    faltando = docs_com_serie(
        tmp_path / "b", schema, unidades="{valor_ano_2024: R$, valor_ano_2025: R$}"
    )
    avisos = messages(check_fetcher_docs(faltando, ["vendas"], "alfa"), "warning")
    assert avisos.endswith("não cobre colunas numéricas: valor_ano_2027")
    assert erros_da_serie(faltando) == ""


@pytest.mark.parametrize(
    ("troca", "mensagem"),
    [
        ("anos = [2000, 2099]", "anos = 2000"),
        ("anos = [2000, 2099]", "anos = [2000]"),
        ("anos = [2000, 2099]", "anos = [2000, 2099, 2100]"),
        ("anos = [2000, 2099]", 'anos = ["2000", "2099"]'),
        ("anos = [2000, 2099]", "anos = [2000.0, 2099]"),
        ("anos = [2000, 2099]", "anos = [true, 2099]"),
        ("anos = [2000, 2099]", "anos = [2099, 2000]"),
        ("anos = [2000, 2099]", "anos = [999, 2099]"),
        ("anos = [2000, 2099]", "anos = [2000, 10000]"),
    ],
)
def test_serie_com_anos_malformado_e_erro_do_contrato(
    tmp_path: Path, troca: str, mensagem: str
) -> None:
    texto = CONTRATO_SERIE.replace(troca, mensagem)
    with pytest.raises(DocFormatError, match="anos deve ser"):
        ler_contratos(write_contrato(tmp_path, texto).parent)


@pytest.mark.parametrize(
    ("antes", "depois", "mensagem"),
    [
        ('nome = "valor_ano_{ano}"', 'nome = "valor_ano"', "nome 'valor_ano' deve ter"),
        (
            'nome = "valor_ano_{ano}"',
            'nome = "{ano}_valor_{ano}"',
            "deve ter {ano} exatamente uma vez",
        ),
        ('["ANO {ano}"]', '["ANO"]', "nome_na_fonte 'ANO' deve ter"),
        ('["ANO {ano}"]', '["ANO {ano}", "Y"]', "nome_na_fonte 'Y' deve ter"),
        ("anos = [2000, 2099]\n", "", "{ano} só vale em coluna com 'anos'"),
        ('nome = "uf"', 'nome = "uf_{ano}"', "{ano} só vale em coluna com 'anos'"),
    ],
)
def test_serie_com_marcador_errado_e_erro_do_contrato(
    tmp_path: Path, antes: str, depois: str, mensagem: str
) -> None:
    texto = CONTRATO_SERIE.replace(antes, depois)
    with pytest.raises(DocFormatError, match=mensagem.replace("{", r"\{")):
        ler_contratos(write_contrato(tmp_path, texto).parent)


def test_serie_invalida_vira_problema_do_contrato_e_nao_excecao(
    tmp_path: Path,
) -> None:
    docs = make_docs(tmp_path)
    write_contrato(tmp_path, CONTRATO_SERIE.replace("[2000, 2099]", "[2099, 2000]"))
    msg = messages(check_fetcher_docs(docs, ["vendas"], "alfa"))
    assert "contrato de colunas inválido" in msg
    assert "coluna 'valor_ano_{ano}'" in msg and "anos deve ser" in msg


@pytest.mark.parametrize(
    ("extra", "mensagem"),
    [
        (
            '[[coluna]]\nnome = "valor_ano_2005"\ntipo = "float64"\ndescricao = "x"\n',
            "'valor_ano_2005' também é produzida pela série 'valor_ano_{ano}'",
        ),
        (
            '[[coluna]]\nnome = "valor_ano_{ano}"\nnome_na_fonte = ["Y {ano}"]\n'
            'anos = [2090, 2099]\ntipo = "float64"\ndescricao = "x"\n',
            "série 'valor_ano_{ano}' declarada mais de uma vez",
        ),
        (  # faixas que não se tocam: o mesmo modelo continua sendo erro
            '[[coluna]]\nnome = "valor_ano_{ano}"\nnome_na_fonte = ["Y {ano}"]\n'
            'anos = [2100, 2199]\ntipo = "float64"\ndescricao = "x"\n',
            "série 'valor_ano_{ano}' declarada mais de uma vez",
        ),
    ],
)
def test_serie_que_colide_com_outra_coluna_e_erro(
    tmp_path: Path, extra: str, mensagem: str
) -> None:
    with pytest.raises(DocFormatError, match=re.escape(mensagem)):
        ler_contratos(write_contrato(tmp_path, CONTRATO_SERIE + "\n" + extra).parent)


def test_coluna_comum_de_mesmo_nome_segue_aceita(tmp_path: Path) -> None:
    """Sem série, o contrato lê como antes (quem recusa nome repetido é o analytics)."""
    repetida = CONTRATO.replace(
        '[[coluna]]\nnome = "uf"',
        '[[coluna]]\nnome = "valor"\ntipo = "string"\n'
        'descricao = "de novo"\n\n[[coluna]]\nnome = "uf"',
    )
    contrato = contrato_de(repetida, tmp_path, "vendas")
    assert [c.nome for c in contrato.colunas] == ["id_venda", "valor", "valor", "uf"]


def test_colisao_com_faixa_larga_nao_enumera_os_anos(tmp_path: Path) -> None:
    larga = CONTRATO_SERIE.replace("[2000, 2099]", "[1000, 9999]")
    contrato = contrato_de(larga, tmp_path, "vendas")
    assert contrato.colunas[1].anos == (1000, 9999)
    outra = '[[coluna]]\nnome = "valor_ano_20266"\ntipo = "float64"\ndescricao = "x"\n'
    fora = larga.replace("[1000, 9999]", "[1000, 2099]")
    # cinco dígitos e ano fora da faixa não colidem com a série
    contrato_de(fora + "\n" + outra.replace("20266", "2100"), tmp_path / "b", "vendas")
    contrato_de(larga + "\n" + outra, tmp_path / "c", "vendas")
    with pytest.raises(DocFormatError, match="também é produzida"):
        ler_contratos(
            write_contrato(
                tmp_path / "d", larga + "\n" + outra.replace("20266", "9999")
            ).parent
        )


def test_series_com_nomes_diferentes_nao_colidem(tmp_path: Path) -> None:
    outra = '[[coluna]]\nnome = "custo_{ano}"\nnome_na_fonte = ["C {ano}"]\n'
    outra += 'anos = [2000, 2099]\ntipo = "float64"\ndescricao = "c"\n'
    contrato = contrato_de(CONTRATO_SERIE + "\n" + outra, tmp_path, "vendas")
    assert [c.anos for c in contrato.colunas] == [
        None,
        (2000, 2099),
        None,
        (2000, 2099),
    ]
