"""Testes de `quantilica.core.ledger`: vigente, exclusões e assinatura do plano.

Caracterizam as regras que hoje vivem em `workers.ingest.lake_sync`
(`_relative_path`, `_latest_versions`, `_signature`, `lake_plan`). O arquivo
`fixtures/ledger_golden.json` traz um ledger sintético e os valores que o
código dos workers calculou sobre ele (assinatura, contagens, vigentes): são o
resultado esperado, congelado. Para gerá-lo de novo, monte o mesmo ledger num
banco de ensaio dos workers e chame `lake_plan(sources=[fonte])`,
`_latest_versions` e `_applied_path_exclusions`.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from quantilica.core.ledger import (
    SELF_SELECTING_SOURCES,
    Exclusions,
    LedgerVersion,
    PathExclusion,
    ShaExclusion,
    applied_path_exclusions,
    normalize_path,
    normalize_sha256,
    pairs_signature,
    plan_across_sources,
    plan_by_source,
    plan_signature,
    select_current,
    source_plan,
)

GOLDEN = json.loads(
    (Path(__file__).parent / "fixtures" / "ledger_golden.json").read_text("utf-8")
)
EXPECTED = GOLDEN["expected"]


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def version(path, key, day=1, *, source="a", id=0, **kwargs) -> LedgerVersion:
    return LedgerVersion(
        original_path=path,
        sha256=sha(key),
        source_id=source,
        created_at=datetime(2026, 1, day, tzinfo=UTC),
        id=id,
        **kwargs,
    )


def golden_versions() -> list[LedgerVersion]:
    return [
        LedgerVersion(
            original_path=row["original_path"],
            sha256=row["sha256"],
            source_id=row["source_id"],
            url=row["url"],
            size_bytes=row["size_bytes"],
            created_at=datetime.fromisoformat(row["created_at"]),
            id=row["id"],
        )
        for row in GOLDEN["versions"]
    ]


def golden_exclusions() -> Exclusions:
    return Exclusions.build(
        [ShaExclusion(**row) for row in GOLDEN["sha_exclusions"]],
        [PathExclusion(**row) for row in GOLDEN["path_exclusions"]],
    )


# --- normalização -----------------------------------------------------------------


@pytest.mark.parametrize("raw", sorted(EXPECTED["relative_path"]))
def test_normalize_path_igual_ao_relative_path_dos_workers(raw):
    expected = EXPECTED["relative_path"][raw]
    if expected is None:
        with pytest.raises(ValueError, match="Caminho relativo inválido"):
            normalize_path(raw)
    else:
        assert normalize_path(raw) == expected


def test_normalize_sha256():
    assert normalize_sha256(f"  {sha('x').upper()}\n") == sha("x")
    for bad in ("", "abc", "g" * 64, sha("x") + "0"):
        with pytest.raises(ValueError, match="SHA-256 inválido"):
            normalize_sha256(bad)


# --- assinatura -------------------------------------------------------------------


def test_assinatura_congelada_do_codigo_dos_workers():
    # Valores calculados por `lake_sync._signature` e fixos aqui: o corte compara
    # assinaturas entre o ledger antigo e o novo, então elas não podem mudar.
    um, dois = sha("um"), sha("dois")
    assert um == "289c90decf40c8ec15f72f6080f2a4e7cd11d4128530dd5d290fc06ebadba620"
    assert (
        pairs_signature([("a/2.csv", dois), ("a/1.csv", um)])
        == "86082b780cd92a3f5a3f114d7ef5e6e03bf14702f05b59c95c616e5c46a82077"
    )
    empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    assert pairs_signature([]) == empty == hashlib.sha256(b"").hexdigest()
    assert (
        pairs_signature([("é/ç.csv", sha("x"))])
        == "02c63655721dff987b1cc48e2bd3d800d3bc2617014baf2a6dfa86a5b2f7562e"
    )


def test_assinatura_independe_da_ordem_e_muda_com_o_conteudo():
    a, b = version("a/1.csv", "um"), version("a/2.csv", "dois")
    assert plan_signature([a, b]) == plan_signature([b, a])
    assert plan_signature([a, b]) == pairs_signature(
        [("a/1.csv", sha("um")), ("a/2.csv", sha("dois"))]
    )
    assert plan_signature([a]) != plan_signature([a, b])
    assert plan_signature([a, b]) != plan_signature([a, version("a/2.csv", "outro")])


# --- golden: o que o código dos workers calculou ---------------------------------


@pytest.mark.parametrize("source", sorted(EXPECTED["per_source"]))
def test_golden_plano_por_fonte(source):
    plan = source_plan(
        source,
        golden_versions(),
        golden_exclusions(),
        self_selecting=GOLDEN["self_selecting"],
        order="created_at",
    )
    assert plan.to_dict() == EXPECTED["per_source"][source]
    assert list(plan.to_dict()) == list(EXPECTED["per_source"][source])


@pytest.mark.parametrize("source", sorted(EXPECTED["latest"]))
def test_golden_vigentes_antes_da_exclusao_comum(source):
    own = [v for v in golden_versions() if v.source_id == source]
    chosen = select_current(
        own,
        golden_exclusions(),
        self_selecting=GOLDEN["self_selecting"],
        order="created_at",
    )
    assert [[v.original_path, v.sha256] for v in chosen.selected] == EXPECTED["latest"][
        source
    ]


@pytest.mark.parametrize("source", sorted(EXPECTED["applied"]))
def test_golden_exclusoes_por_caminho_aplicadas(source):
    own = [v for v in golden_versions() if v.source_id == source]
    applied = applied_path_exclusions(own, golden_exclusions())
    assert [item.to_dict() for item in applied] == EXPECTED["applied"][source]


def test_golden_fonte_a_fonte_nao_mistura_caminhos_de_fontes():
    plans = plan_by_source(
        golden_versions(),
        golden_exclusions(),
        self_selecting=GOLDEN["self_selecting"],
        order="created_at",
    )
    assert {k: p.to_dict() for k, p in plans.items() if p.count or p.excluded} == {
        k: v for k, v in EXPECTED["per_source"].items() if v["count"] or v["excluded"]
    }
    # d1 e d2 têm o mesmo caminho: sozinhas, d1 fica com os dois arquivos
    assert plans["d1"].count == 2


def test_golden_escolha_conjunta_das_fontes_igual_ao_lake_plan_sem_filtro():
    plans = plan_across_sources(
        golden_versions(),
        golden_exclusions(),
        self_selecting=GOLDEN["self_selecting"],
        order="created_at",
    )
    assert {k: p.to_dict() for k, p in plans.items()} == EXPECTED["all_sources"]
    # o caminho compartilhado fica com a fonte da versão mais nova (d2)
    assert plans["d1"].count == 1
    assert plans["d2"].count == 1


def test_golden_escolha_conjunta_com_fontes_pedidas():
    plans = plan_across_sources(
        golden_versions(),
        golden_exclusions(),
        sources=["d1", "zzz"],
        self_selecting=GOLDEN["self_selecting"],
        order="created_at",
    )
    # só o histórico de d1 entra: d2 não disputa o caminho
    assert plans["d1"].to_dict() == EXPECTED["per_source"]["d1"]
    assert plans["zzz"].to_dict() == EXPECTED["unknown"]


def test_golden_fonte_desconhecida_tem_plano_zero():
    plans = plan_by_source(golden_versions(), golden_exclusions(), sources=["zzz"])
    assert plans["zzz"].to_dict() == EXPECTED["unknown"]


def test_golden_fontes_pedidas_na_ordem_dada():
    plans = plan_by_source(
        golden_versions(),
        golden_exclusions(),
        sources=["b", "a", "b"],
        self_selecting=GOLDEN["self_selecting"],
        order="created_at",
    )
    assert list(plans) == ["b", "a"]
    assert plans["a"].to_dict() == EXPECTED["per_source"]["a"]


# --- escolha da vigente -----------------------------------------------------------


def test_vigente_e_a_mais_nova_por_caminho_com_desempate_pelo_id():
    versions = [
        version("a/f.csv", "v1", 1, id=1),
        version("a/f.csv", "v3", 3, id=3),
        version("a/f.csv", "v2", 3, id=2),  # mesmo horário, id menor
    ]
    chosen = select_current(versions).current
    assert [v.sha256 for v in chosen] == [sha("v3")]


def test_empate_total_mantem_a_ordem_de_chegada():
    versions = [version("a/f.csv", "v1"), version("a/f.csv", "v2")]
    assert select_current(versions).current[0].sha256 == sha("v1")


def test_observed_at_manda_na_ordem_e_created_at_e_o_reserva():
    # A reentrega atrasada (gravada depois) não vira a vigente: o que vale é a
    # hora do evento no cliente.
    base = datetime(2026, 3, 1, tzinfo=UTC)
    new = version("a/f.csv", "novo", 1, id=1, observed_at=base + timedelta(hours=2))
    late = version("a/f.csv", "velho", 9, id=2, observed_at=base)
    assert select_current([late, new]).current[0].sha256 == sha("novo")
    # `created_at` ignora a hora do evento
    assert select_current([late, new], order="created_at").current[0].sha256 == sha(
        "velho"
    )
    # sem `observed_at`, cai para `created_at`
    plain = LedgerVersion(
        "a/f.csv", sha("sem"), "a", created_at=base + timedelta(days=30), id=3
    )
    assert select_current([late, plain]).current[0].sha256 == sha("sem")


def test_horas_sem_fuso_contam_como_utc():
    naive = LedgerVersion("a/f.csv", sha("n"), "a", created_at=datetime(2026, 1, 2))
    aware = version("a/f.csv", "a", 1)
    assert select_current([aware, naive]).current[0].sha256 == sha("n")


def test_sem_nenhuma_hora_as_versoes_ficam_por_ultimo():
    bare = LedgerVersion("a/f.csv", sha("b"), "a", id=9)
    assert select_current([bare, version("a/f.csv", "d", 1)]).current[0].sha256 == sha(
        "d"
    )


def test_entre_caminhos_com_a_mesma_chave_fica_o_carimbo_mais_novo():
    versions = [
        version("a/d/t@20260101.csv", "a", 1),
        version("a/d/t@20260201.csv", "b", 2),
        version("a/e/t@20250101.csv", "c", 1),  # outra pasta: outro arquivo
    ]
    paths = [v.original_path for v in select_current(versions).current]
    assert paths == ["a/d/t@20260201.csv", "a/e/t@20250101.csv"]


def test_resultado_normaliza_caminho_e_sha_e_leva_o_payload():
    raw = LedgerVersion(
        "  a\\d\\f.csv ",
        sha("x").upper(),
        "a",
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
        payload={"linha": 7},
    )
    (item,) = select_current([raw]).current
    assert (item.original_path, item.sha256) == ("a/d/f.csv", sha("x"))
    assert item.payload == {"linha": 7}
    assert item == LedgerVersion(
        "a/d/f.csv", sha("x"), "a", created_at=datetime(2026, 1, 1, tzinfo=UTC)
    )


def test_caminho_ou_sha_invalido_levanta():
    with pytest.raises(ValueError):
        select_current([version("/abs/f.csv", "x")])
    with pytest.raises(ValueError):
        select_current([LedgerVersion("a/f.csv", "curto", "a")])


# --- exclusões --------------------------------------------------------------------


def test_exclusao_comum_vale_depois_da_escolha_e_nao_devolve_a_anterior():
    old = version("a/d/m@20261026.zip", "old", 1)
    new = version("a/d/m@20261123.zip", "new", 2)
    rules = Exclusions.build([ShaExclusion(sha("new"), reason="ruim")])
    chosen = select_current([old, new], rules)
    assert chosen.current == []
    assert [v.original_path for v in chosen.excluded] == ["a/d/m@20261123.zip"]
    assert [v.original_path for v in chosen.selected] == ["a/d/m@20261123.zip"]


def test_use_previous_vale_antes_e_devolve_a_anterior():
    old = version("a/d/m@20261026.zip", "old", 1)
    new = version("a/d/m@20261123.zip", "new", 2)
    rules = Exclusions.build([ShaExclusion(sha("new"), use_previous=True)])
    chosen = select_current([old, new], rules)
    assert [v.original_path for v in chosen.current] == ["a/d/m@20261026.zip"]
    assert chosen.excluded == []
    # sem anterior o mês some
    assert select_current([new], rules).selected == []


def test_use_previous_tambem_vale_para_o_mesmo_caminho():
    v1, v2 = version("a/f.csv", "v1", 1), version("a/f.csv", "v2", 2)
    rules = Exclusions.build([ShaExclusion(sha("v2").upper(), use_previous=True)])
    assert select_current([v1, v2], rules).current[0].sha256 == sha("v1")


def test_exclusao_por_caminho_so_vale_naquele_caminho():
    same = sha("socios")
    aug = LedgerVersion("r/08/s@20250520.zip", same, "r", id=2)
    sep = LedgerVersion("r/09/s@20250520.zip", same, "r", id=1)
    rules = Exclusions.build(by_path=[PathExclusion("r/09/s@20250520.zip", same)])
    chosen = select_current([aug, sep], rules)
    assert [v.original_path for v in chosen.current] == ["r/08/s@20250520.zip"]
    assert chosen.excluded == []
    applied = applied_path_exclusions([aug, sep], rules)
    assert [(a.path, a.source_id) for a in applied] == [("r/09/s@20250520.zip", "r")]


def test_exclusao_por_caminho_devolve_a_versao_anterior_do_arquivo():
    x, y = version("a/pc.csv", "x", 1), version("a/pc.csv", "y", 2)
    rules = Exclusions.build(by_path=[PathExclusion(" a\\pc.csv", sha("y"), "r")])
    assert select_current([x, y], rules).current[0].sha256 == sha("x")
    (item,) = applied_path_exclusions([x, y], rules)
    assert item.to_dict() == {
        "path": "a/pc.csv",
        "sha256": sha("y"),
        "reason": "r",
        "source_id": "a",
    }


def test_exclusoes_por_caminho_aplicadas_ignoram_caminho_invalido_e_repetidos():
    rules = Exclusions.build(by_path=[PathExclusion("a/f.csv", sha("x"), "r")])
    versions = [
        LedgerVersion("../ruim", sha("x"), "a"),
        version("a/f.csv", "x", 1, id=1),
        version("a/f.csv", "x", 2, id=2),  # mesma trinca: conta uma vez
        version("a/f.csv", "x", 2, id=3, source="b"),
    ]
    assert [a.source_id for a in applied_path_exclusions(versions, rules)] == ["a", "b"]
    assert applied_path_exclusions(versions, Exclusions()) == []


def test_exclusions_build_normaliza():
    rules = Exclusions.build(
        [
            ShaExclusion(sha("a").upper()),
            ShaExclusion(sha("b"), use_previous=True),
        ],
        [PathExclusion(" a\\x.csv ", sha("c").upper(), "m")],
    )
    assert rules.plain == {sha("a")}
    assert rules.use_previous == {sha("b")}
    assert rules.all_shas == {sha("a"), sha("b")}
    assert rules.paths == {("a/x.csv", sha("c"))}
    assert rules.path_reasons[("a/x.csv", sha("c"))] == "m"


# --- fontes de seleção própria ----------------------------------------------------

UA = "https://dados.example.invalid/dataset/x/resource/{}/download/t.csv"
U1, U2 = "aaaaaaaa-1111-2222-3333-444444444444", "bbbbbbbb-1111-2222-3333-444444444444"


def own(path, key, day, url="", *, source="propria"):
    return version(path, key, day, source=source, url=url)


def test_constante_das_fontes_de_selecao_propria():
    assert SELF_SELECTING_SOURCES == frozenset({"antt"})


def test_selecao_propria_mantem_todos_os_caminhos():
    versions = [
        own("p/d/t@20250101.csv", "a", 1),
        own("p/d/t@20260101.csv", "b", 2),
        version("n/d/t@20250101.csv", "c", 1, source="n"),
        version("n/d/t@20260101.csv", "d", 2, source="n"),
    ]
    chosen = select_current(versions, self_selecting={"propria"}).current
    assert [v.original_path for v in chosen] == [
        "n/d/t@20260101.csv",
        "p/d/t@20250101.csv",
        "p/d/t@20260101.csv",
    ]
    # a lista padrão não conhece "propria": o carimbo mais novo manda
    assert len(select_current(versions).current) == 2


def test_selecao_propria_exclusao_comum_da_mais_nova_tira_o_recurso():
    url = UA.format(U1)
    versions = [
        own("p/d/a@20250101.csv", "a-velho", 1, url),
        own("p/d/a-novo@20260101.csv", "a-novo", 2, url),
        own("p/d/b@20250101.csv", "b-velho", 1, UA.format(U2)),
    ]
    rules = Exclusions.build([ShaExclusion(sha("a-novo"))])
    chosen = select_current(versions, rules, self_selecting={"propria"})
    # a excluída é relatada; a anterior do mesmo recurso sai; o outro recurso fica
    assert [v.original_path for v in chosen.excluded] == ["p/d/a-novo@20260101.csv"]
    assert [v.original_path for v in chosen.current] == ["p/d/b@20250101.csv"]
    # sem exclusão, as três seguem
    assert len(select_current(versions, self_selecting={"propria"}).current) == 3


def test_selecao_propria_use_previous_nao_tira_o_recurso():
    url = UA.format(U1)
    versions = [
        own("p/d/a@20250101.csv", "a-velho", 1, url),
        own("p/d/a-novo@20260101.csv", "a-novo", 2, url),
    ]
    rules = Exclusions.build([ShaExclusion(sha("a-novo"), use_previous=True)])
    chosen = select_current(versions, rules, self_selecting={"propria"}).current
    assert [v.original_path for v in chosen] == ["p/d/a@20250101.csv"]


# --- plano ------------------------------------------------------------------------


def test_plano_conta_versoes_bytes_e_exclusoes():
    versions = [
        version("a/1.csv", "um", size_bytes=2),
        version("a/2.csv", "dois", size_bytes=4),
        version("a/3.csv", "tres", size_bytes=4),
        version("b/1.csv", "b", source="b", size_bytes=1),
    ]
    plans = plan_by_source(versions)
    assert list(plans) == ["a", "b"]
    a = plans["a"]
    assert (a.count, a.size_bytes, a.excluded, a.without_size) == (3, 10, 0, 0)
    assert a.signature == pairs_signature(
        [("a/1.csv", sha("um")), ("a/2.csv", sha("dois")), ("a/3.csv", sha("tres"))]
    )
    rules = Exclusions.build([ShaExclusion(sha("tres"), reason="ruim")])
    after = source_plan("a", versions, rules)
    assert (after.count, after.size_bytes, after.excluded) == (2, 6, 1)
    assert after.signature != a.signature
    assert list(plan_by_source(versions, rules, sources=["a"])) == ["a"]


def test_plano_muda_so_com_o_conteudo_vigente():
    first = source_plan("a", [version("a/1.csv", "v1", 1, id=1)])
    again = source_plan("a", [version("a/1.csv", "v1", 1, id=1)])
    assert first.signature == again.signature
    changed = source_plan(
        "a", [version("a/1.csv", "v1", 1, id=1), version("a/1.csv", "v2", 2, id=2)]
    )
    assert changed.signature != first.signature
    assert changed.count == 1  # só a vigente conta


def test_plano_de_fonte_desconhecida_e_sem_tamanho():
    versions = [version("a/1.csv", "x", size_bytes=None)]
    plans = plan_by_source(versions, sources=["a", "z"])
    assert plans["a"].without_size == 1
    assert plans["a"].size_bytes == 0
    assert plans["z"].to_dict() == {
        "signature": pairs_signature([]),
        "count": 0,
        "size_bytes": 0,
        "without_size": 0,
        "excluded": 0,
        "path_excluded": 0,
    }


def test_plano_ignora_versoes_de_outras_fontes():
    versions = [version("a/1.csv", "x"), version("b/2.csv", "y", source="b")]
    assert source_plan("a", versions).count == 1


def test_plano_sem_fontes_omite_a_que_nao_tem_vigente():
    versions = [version("v/z.csv", "z", source="v")]
    rules = Exclusions.build([ShaExclusion(sha("z"), use_previous=True)])
    assert plan_by_source(versions, rules) == {}
    assert plan_by_source(versions, rules, sources=["v"])["v"].count == 0


def test_plano_conta_exclusao_por_caminho_aplicada():
    versions = [version("a/f.csv", "x", 1), version("a/f.csv", "y", 2)]
    rules = Exclusions.build(by_path=[PathExclusion("a/f.csv", sha("y"))])
    plan = source_plan("a", versions, rules)
    assert (plan.count, plan.path_excluded) == (1, 1)
    assert plan.signature == pairs_signature([("a/f.csv", sha("x"))])
