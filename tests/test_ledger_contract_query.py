"""Modelos de query e de caminho do contrato do ledger: limites do portal."""

from __future__ import annotations

import pytest

pytest.importorskip("pydantic")

from pydantic import ValidationError  # noqa: E402

from quantilica.core.ledger_contract import query as q  # noqa: E402
from quantilica.core.ledger_contract.limits import BATCH_HARD_CAP, Limits  # noqa: E402

SHA = "A" * 64


def test_limit_de_vigentes_vai_de_1_a_50000() -> None:
    assert q.CurrentQuery(limit=1).limit == 1
    assert q.CurrentQuery(limit=50_000).limit == 50_000
    assert q.CurrentQuery().limit is None
    for ruim in (0, 50_001, 60_000, -1):
        with pytest.raises(ValidationError):
            q.CurrentQuery(limit=ruim)


def test_limit_aceita_texto_numerico_da_query_string() -> None:
    assert q.CurrentQuery.model_validate({"limit": "25"}).limit == 25
    with pytest.raises(ValidationError):
        q.CurrentQuery.model_validate({"limit": "abc"})


def test_view_so_current_ou_excluded() -> None:
    assert q.CurrentQuery().view == "current"
    assert q.CurrentQuery(view="excluded").view == "excluded"
    with pytest.raises(ValidationError):
        q.CurrentQuery(view="all")


def test_with_so_gdrive_e_usa_o_nome_do_fio() -> None:
    assert q.CurrentQuery.model_validate({"with": "gdrive"}).with_ == "gdrive"
    assert q.CurrentQuery().with_ is None
    with pytest.raises(ValidationError):
        q.CurrentQuery.model_validate({"with": "s3"})


def test_signature_ate_128() -> None:
    assert q.CurrentQuery(signature="x" * 128).signature
    with pytest.raises(ValidationError):
        q.CurrentQuery(signature="x" * 129)


def test_after_ate_4096() -> None:
    assert q.CurrentQuery(after="x" * 4096).after
    with pytest.raises(ValidationError):
        q.CurrentQuery(after="x" * 4097)
    with pytest.raises(ValidationError):
        q.OrphansQuery(after="x" * 4097)


def test_sources_ate_2000_caracteres_e_nao_vazio() -> None:
    assert q.CurrentManyQuery(sources="x" * 2000)
    with pytest.raises(ValidationError):
        q.CurrentManyQuery(sources="x" * 2001)
    with pytest.raises(ValidationError):
        q.CurrentManyQuery(sources="")
    with pytest.raises(ValidationError, match="sources vazio"):
        q.CurrentManyQuery(sources=" , ,")
    with pytest.raises(ValidationError):
        q.CurrentManyQuery()


def test_sources_vira_lista_sem_vazios() -> None:
    assert q.CurrentManyQuery(sources="a, b,,c").source_names == ["a", "b", "c"]
    assert q.split_sources("a") == ["a"]


def test_plano_entre_fontes_sources_opcional_mas_nao_vazio() -> None:
    assert q.PlanAcrossQuery().source_names is None
    assert q.PlanAcrossQuery(sources="a,b").source_names == ["a", "b"]
    for ruim in ("", ",", "  "):
        with pytest.raises(ValidationError, match="sources vazio"):
            q.PlanAcrossQuery(sources=ruim)
    with pytest.raises(ValidationError):
        q.PlanAcrossQuery(sources="x" * 2001)


def test_nul_recusado_em_texto_de_query_e_de_caminho() -> None:
    with pytest.raises(ValidationError, match="NUL"):
        q.CurrentQuery(after="a\x00b")
    with pytest.raises(ValidationError, match="NUL"):
        q.CurrentQuery(signature="a\x00")
    with pytest.raises(ValidationError, match="NUL"):
        q.OrphansQuery(source_id="a\x00")
    with pytest.raises(ValidationError, match="NUL"):
        q.LeaseReleaseQuery(holder="h\x00")
    with pytest.raises(ValidationError, match="NUL"):
        q.LeaseNamePath(name="n\x00")
    with pytest.raises(ValidationError, match="NUL"):
        q.SourcePath(source_id="s\x00")
    with pytest.raises(ValidationError):  # normalize_path recusa o NUL
        q.ExceptionDeleteQuery(path="a\x00b")
    with pytest.raises(ValidationError, match="NUL"):
        q.ExceptionsQuery(source_id="s\x00")
    with pytest.raises(ValidationError, match="NUL"):
        q.LatestVersionQuery(source_id="s", dataset_id="d\x00")


def test_parametro_desconhecido_e_ignorado_como_no_portal() -> None:
    assert q.CurrentQuery.model_validate({"foo": "1", "limit": "3"}).limit == 3


def test_booleanos_da_query_string() -> None:
    assert q.LeaseListQuery.model_validate({"all": "true"}).all_ is True
    assert q.LeaseListQuery.model_validate({"all": "false"}).all_ is False
    assert q.LeaseListQuery().all_ is False
    assert q.CurrentQuery.model_validate({"manifest": "1"}).manifest is True
    with pytest.raises(ValidationError):
        q.CurrentQuery.model_validate({"manifest": "talvez"})


def test_holder_de_1_a_256() -> None:
    assert q.LeaseReleaseQuery(holder="h")
    assert q.LeaseReleaseQuery(holder="h" * 256)
    for ruim in ("", "h" * 257):
        with pytest.raises(ValidationError):
            q.LeaseReleaseQuery(holder=ruim)


def test_ultima_versao() -> None:
    m = q.LatestVersionQuery(source_id="s")
    assert (m.dataset_id, m.verified_only) == ("", False)
    assert q.LatestVersionQuery(source_id="s" * 128, dataset_id="d" * 256)
    for kw in (
        {"source_id": ""},
        {"source_id": "s" * 129},
        {"source_id": "s", "dataset_id": "d" * 257},
    ):
        with pytest.raises(ValidationError):
            q.LatestVersionQuery(**kw)
    with pytest.raises(ValidationError):
        q.LatestVersionQuery()


def test_orfaos() -> None:
    assert q.OrphansQuery(limit=50_000).limit == 50_000
    with pytest.raises(ValidationError):
        q.OrphansQuery(limit=50_001)
    with pytest.raises(ValidationError):
        q.OrphansQuery(source_id="s" * 129)


def test_exclusoes_listagem() -> None:
    m = q.ExclusionsQuery()
    assert (m.kind, m.limit, m.offset) == (None, 200, 0)
    assert q.ExclusionsQuery(limit=1000, offset=10**9, kind="path")
    for kw in ({"limit": 0}, {"limit": 1001}, {"offset": -1}, {"offset": 10**9 + 1}):
        with pytest.raises(ValidationError):
            q.ExclusionsQuery(**kw)
    with pytest.raises(ValidationError):
        q.ExclusionsQuery(kind="x")


def test_sha_do_caminho_e_normalizado() -> None:
    assert q.ShaPath(sha256=f" {SHA} ").sha256 == "a" * 64
    with pytest.raises(ValidationError):
        q.ShaPath(sha256="xyz")


def test_remocao_de_exclusao_por_caminho_normaliza() -> None:
    m = q.ExclusionPathDeleteQuery(original_path="a\\b.csv", sha256=SHA)
    assert (m.original_path, m.sha256) == ("a/b.csv", "a" * 64)
    for kw in (
        {"original_path": "", "sha256": SHA},
        {"original_path": "../x", "sha256": SHA},
        {"original_path": "a" * 4097, "sha256": SHA},
        {"original_path": "a", "sha256": "z"},
        {"original_path": "a", "sha256": "a" * 129},
    ):
        with pytest.raises(ValidationError):
            q.ExclusionPathDeleteQuery(**kw)


def test_excecoes() -> None:
    assert q.ExceptionsQuery().include_expired is False
    with pytest.raises(ValidationError):
        q.ExceptionsQuery(source_id="s" * 129)
    assert q.ExceptionDeleteQuery(path="a/*.tmp").path == "a/*.tmp"
    for ruim in ("", "a" * 4097, "../x"):
        with pytest.raises(ValidationError):
            q.ExceptionDeleteQuery(path=ruim)


def test_run_uid_do_caminho() -> None:
    assert q.RunPath(run_uid="6f1c1d1e-3a0b-4b46-9b52-0e6a5d9a1c11")
    with pytest.raises(ValidationError):
        q.RunPath(run_uid="nao-e-uuid")


def test_limits_recusa_lote_acima_de_500() -> None:
    assert Limits(batch_max_items=500).batch_max_items == BATCH_HARD_CAP
    with pytest.raises(ValueError, match="500"):
        Limits(batch_max_items=501)
    with pytest.raises(ValueError):
        Limits(batch_max_items=0)


def test_erro_de_tamanho_tem_o_type_e_a_msg_do_fastapi() -> None:
    """O FastAPI aplica ``Query(min_length, max_length)`` sobre ``str`` puro."""
    from typing import Annotated

    from pydantic import BaseModel, Field

    class Referencia(BaseModel):
        holder: Annotated[str, Field(min_length=1, max_length=256)]

    def achado(model: type[BaseModel], valor: str) -> list[tuple[str, str]]:
        with pytest.raises(ValidationError) as info:
            model.model_validate({"holder": valor})
        return [(e["type"], e["msg"]) for e in info.value.errors()]

    for valor in ("", "x" * 257):
        esperado = achado(Referencia, valor)
        assert esperado[0][0] in {"string_too_short", "string_too_long"}
        assert achado(q.LeaseReleaseQuery, valor) == esperado


def test_nul_continua_recusado_depois_do_tamanho() -> None:
    with pytest.raises(ValidationError, match="NUL"):
        q.LeaseReleaseQuery.model_validate({"holder": "a\x00b"})


def test_view_with_e_kind_recusam_com_o_tipo_de_erro_do_portal() -> None:
    """O portal declara ``Query(pattern=...)``: o erro é ``string_pattern_mismatch``."""
    for model, campo, valor in (
        (q.CurrentQuery, "view", "x"),
        (q.CurrentQuery, "with", "x"),
        (q.ExclusionsQuery, "kind", "x"),
    ):
        with pytest.raises(ValidationError) as exc:
            model.model_validate({campo: valor})
        assert [e["type"] for e in exc.value.errors()] == ["string_pattern_mismatch"]


def test_sources_recusa_nul() -> None:
    with pytest.raises(ValidationError, match="NUL"):
        q.CurrentManyQuery(sources="a\x00b")
    with pytest.raises(ValidationError, match="NUL"):
        q.PlanAcrossQuery(sources="a\x00b")
