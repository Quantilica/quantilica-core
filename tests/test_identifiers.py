"""Testes de quantilica.core.identifiers (gramática do identificador)."""

from __future__ import annotations

from datetime import date

import pytest

from quantilica.core.identifiers import (
    DATASET_ID_PATTERN,
    MAX_COLLECTION_TABLE_LENGTH,
    MAX_ID_LENGTH,
    IdProblem,
    check_dataset_id,
    check_declared_outputs,
    check_lake_linkage,
    derive_alias,
    entry_id,
)
from quantilica.core.lake import file_key
from quantilica.core.storage import build_stamped_filename

LONG = "movimentacao-derivados-solvente-vendas-distribuidor-historico"


def rules(problems: list[IdProblem]) -> set[str]:
    return {p.rule for p in problems}


def test_constants() -> None:
    assert DATASET_ID_PATTERN == r"^[a-z0-9]+(-[a-z0-9]+)*$"
    assert MAX_ID_LENGTH == 40
    assert MAX_COLLECTION_TABLE_LENGTH == 64


# --- gramática -------------------------------------------------------------------


@pytest.mark.parametrize(
    "dataset_id", ["estoque", "novo-caged-mov", "top5", "v2", "serie-historica-1-1"]
)
def test_valid_ids(dataset_id: str) -> None:
    assert check_dataset_id(dataset_id, source_id="alfa") == []


def test_snake_case_fails_grammar() -> None:
    problems = check_dataset_id("estban_agencia", source_id="bcb-microdados")
    assert rules(problems) == {"gramatica"}


@pytest.mark.parametrize("bad", ["Estoque", "-estoque", "estoque-", "a--b", "a b", ""])
def test_grammar_rejects(bad: str) -> None:
    assert "gramatica" in rules(check_dataset_id(bad, source_id="alfa"))


# --- período ---------------------------------------------------------------------


def test_year_is_period() -> None:
    problems = check_dataset_id("caged-2020-mov", source_id="pdet")
    assert rules(problems) == {"periodo"}


@pytest.mark.parametrize(
    "dataset_id", ["expectativas-top5-inflacao-12-meses", "alfa-1-1", "v2", "top5"]
)
def test_not_period(dataset_id: str) -> None:
    assert "periodo" not in rules(check_dataset_id(dataset_id, source_id="x"))


def test_five_digit_number_is_not_year() -> None:
    assert "periodo" not in rules(check_dataset_id("cod-20201", source_id="x"))
    assert "periodo" in rules(check_dataset_id("cod-1999", source_id="x"))


# --- repetição -------------------------------------------------------------------


def test_repeats_source_multi_segment() -> None:
    problems = check_dataset_id("estoque-do-tesouro-direto", source_id="tesouro-direto")
    assert rules(problems) == {"repeticao"}


def test_repeats_source_single_segment() -> None:
    problems = check_dataset_id("rtn-anexos", source_id="rtn")
    assert rules(problems) == {"repeticao"}


def test_no_repetition() -> None:
    assert check_dataset_id("estoque", source_id="tesouro-direto") == []
    # segmentos da fonte fora de sequência contígua não contam
    assert check_dataset_id("direto-tesouro", source_id="tesouro-direto") == []
    assert check_dataset_id("tesouro-e-direto", source_id="tesouro-direto") == []


# --- tamanho e coleção -----------------------------------------------------------


def test_length_limit_simple() -> None:
    ok = "a" * MAX_ID_LENGTH
    assert check_dataset_id(ok, source_id="x") == []
    problems = check_dataset_id(ok + "b", source_id="x")
    assert rules(problems) == {"tamanho"}


def test_long_id_without_collection_fails() -> None:
    assert len(LONG) > 40
    assert rules(check_dataset_id(LONG, source_id="anp")) == {"tamanho"}


def test_long_id_with_collection_passes() -> None:
    assert len(LONG) <= 64
    problems = check_dataset_id(
        LONG, source_id="anp", collection="movimentacao-derivados"
    )
    assert problems == []


def test_collection_limit_is_64() -> None:
    coll = "colecao"
    over = f"{coll}-" + "b" * (MAX_COLLECTION_TABLE_LENGTH - len(coll))
    assert len(over) == MAX_COLLECTION_TABLE_LENGTH + 1
    assert rules(check_dataset_id(over, source_id="x", collection=coll)) == {"tamanho"}


def test_collection_prefix_required() -> None:
    problems = check_dataset_id(
        "outra-tabela", source_id="sigtap", collection="tabela-unificada"
    )
    assert rules(problems) == {"colecao"}


def test_collection_main_table_is_the_collection() -> None:
    assert (
        check_dataset_id(
            "tabela-unificada", source_id="sigtap", collection="tabela-unificada"
        )
        == []
    )
    # a tabela principal segue o teto simples
    big = "a" * 41
    assert rules(check_dataset_id(big, source_id="x", collection=big)) == {"tamanho"}


def test_collection_table() -> None:
    assert (
        check_dataset_id(
            "tabela-unificada-tb-procedimento",
            source_id="sigtap",
            collection="tabela-unificada",
        )
        == []
    )


def test_collection_itself_is_checked_with_simple_limit() -> None:
    coll = "a" * 41
    problems = check_dataset_id(f"{coll}-t", source_id="x", collection=coll)
    assert [(p.subject, p.rule) for p in problems] == [(coll, "tamanho")]


def test_collection_itself_checked_for_grammar() -> None:
    problems = check_dataset_id("rtn_a-b", source_id="x", collection="rtn_a")
    assert ("rtn_a", "gramatica") in {(p.subject, p.rule) for p in problems}


# --- severidade ------------------------------------------------------------------


def test_severity_warning_default_error_strict() -> None:
    warn = check_dataset_id("estban_agencia", source_id="x")
    assert {p.severity for p in warn} == {"warning"}
    err = check_dataset_id("estban_agencia", source_id="x", strict=True)
    assert {p.severity for p in err} == {"error"}
    assert IdProblem("a", "gramatica", "m").severity == "warning"
    assert "gramatica" in str(err[0])


# --- alias e id de entrada -------------------------------------------------------


def test_derive_alias() -> None:
    assert derive_alias("novo-caged-mov") == "novo_caged_mov"
    assert derive_alias("estoque") == "estoque"


@pytest.mark.parametrize(
    ("folder", "token", "slug", "expected"),
    [
        ("estoque", None, None, "estoque"),
        ("estoque", "2024", None, "estoque_2024"),
        ("estoque", None, "anexo-a", "estoque_anexo-a"),
        ("estoque", "2024-S1", "anexo-a", "estoque_2024-S1_anexo-a"),
        ("estoque", "", "", "estoque"),
    ],
)
def test_entry_id(
    folder: str, token: str | None, slug: str | None, expected: str
) -> None:
    assert entry_id(folder, token, slug) == expected


@pytest.mark.parametrize("ext", ["csv", "zip", "csv.gz", "parquet"])
@pytest.mark.parametrize("token", [None, "2024", "2024-S1", "T3"])
@pytest.mark.parametrize("slug", [None, "anexo-a"])
def test_entry_id_matches_file_key(
    ext: str, token: str | None, slug: str | None
) -> None:
    name = build_stamped_filename(
        "estoque", token, slug, ext=ext, timestamp=date(2026, 12, 9)
    )
    assert file_key(name) == entry_id("estoque", token, slug)


# --- ligação bruto-lake ----------------------------------------------------------


def test_linkage_one_to_one_ok() -> None:
    assert check_lake_linkage(["a", "b", "_documentacao"], ["a", "b"]) == []


def test_linkage_both_directions() -> None:
    problems = check_lake_linkage(["a", "extra", "_auxiliar"], ["a", "orfao"])
    assert {(p.subject, p.rule) for p in problems} == {
        ("extra", "ligacao"),
        ("orfao", "ligacao"),
    }


def test_linkage_collection() -> None:
    problems = check_lake_linkage(
        ["tabela-unificada"],
        ["tabela-unificada", "tabela-unificada-tb-procedimento"],
        collections={
            "tabela-unificada": [
                "tabela-unificada",
                "tabela-unificada-tb-procedimento",
            ]
        },
    )
    assert problems == []


def test_linkage_collection_without_declaration_fails() -> None:
    problems = check_lake_linkage(
        ["tabela-unificada"], ["tabela-unificada", "tabela-unificada-tb-x"]
    )
    assert [p.subject for p in problems] == ["tabela-unificada-tb-x"]


def test_linkage_collection_prefix_violation() -> None:
    problems = check_lake_linkage(
        ["coll"], ["coll-a", "outro"], collections={"coll": ["coll-a", "outro"]}
    )
    assert any("outro" in p.subject for p in problems)
    assert not any(p.subject == "coll" for p in problems)


def test_linkage_collection_dir_missing() -> None:
    problems = check_lake_linkage([], ["coll-a"], collections={"coll": ["coll-a"]})
    assert "coll" in {p.subject for p in problems}


def test_linkage_parts_ok() -> None:
    problems = check_lake_linkage(
        ["remuneracao-corrente", "remuneracao-rar"],
        ["remuneracao"],
        parts={"remuneracao": ["remuneracao-corrente", "remuneracao-rar"]},
    )
    assert problems == []


def test_linkage_parts_prefix_and_existence() -> None:
    problems = check_lake_linkage(
        ["focos-mensal", "diario"],
        ["focos"],
        parts={"focos": ["focos-mensal", "diario", "focos-ausente"]},
    )
    subjects = {p.subject for p in problems}
    assert "focos/diario" in subjects
    assert "focos/focos-ausente" in subjects
    assert "focos/focos-mensal" not in subjects


def test_linkage_part_dir_not_declared_is_orphan() -> None:
    problems = check_lake_linkage(["focos-mensal"], ["focos"])
    assert {p.subject for p in problems} == {"focos", "focos-mensal"}


def test_linkage_underscore_dirs_ignored() -> None:
    assert check_lake_linkage(["_documentacao", "_auxiliar"], []) == []


def test_linkage_strict() -> None:
    problems = check_lake_linkage([], ["a"], strict=True)
    assert {p.severity for p in problems} == {"error"}


# --- saídas declaradas -----------------------------------------------------------


def test_declared_outputs_ok() -> None:
    assert check_declared_outputs(["a", "b"], ["b", "a"]) == []


def test_declared_outputs_both_directions() -> None:
    problems = check_declared_outputs(["a", "nunca"], ["a", "solto"])
    assert [(p.subject, p.rule, p.message) for p in problems] == [
        ("solto", "declaracao", "dataset gravado e não declarado"),
        ("nunca", "declaracao", "dataset declarado e nunca gravado"),
    ]
    assert {p.severity for p in problems} == {"warning"}
    strict = check_declared_outputs(["a"], [], strict=True)
    assert [p.severity for p in strict] == ["error"]
