"""Modelos de resposta do ledger: um exemplo por rota, campo a mais e a menos."""

from __future__ import annotations

import copy
from typing import Any

import pytest

pytest.importorskip("pydantic")

from pydantic import ValidationError  # noqa: E402

from quantilica.core.ledger_contract import responses as r  # noqa: E402
from quantilica.core.ledger_contract.problems import (  # noqa: E402
    PROBLEM_TYPE_BASE,
    PROBLEM_TYPES,
    ProblemDetails,
)

SHA = "a" * 64
SHA_B = "b" * 64
T = "2026-01-02T03:04:05Z"

RUN: dict[str, Any] = {
    "id": 7,
    "run_uid": "6f1c1d1e-3a0b-4b46-9b52-0e6a5d9a1c11",
    "fetcher": "exemplo",
    "command": "fetch",
    "slug": None,
    "started_at": T,
    "finished_at": None,
    "status": "running",
    "exit_code": None,
    "hostname": "maquina-a",
    "git_sha": None,
    "log_path": None,
    "duration_s": None,
    "details": {"auto": True},
    "received_at": T,
}
LEASE = {
    "name": "fetch/exemplo",
    "holder": "h1",
    "acquired_at": T,
    "renewed_at": T,
    "expires_at": "2026-01-02T03:19:05Z",
    "details": None,
}
PLAN = {
    "signature": "f" * 64,
    "count": 2,
    "size_bytes": 10,
    "without_size": 0,
    "excluded": 1,
    "path_excluded": 0,
}
CURRENT_ITEM = {
    "path": "exemplo/a.csv",
    "sha256": SHA,
    "source_id": "exemplo",
    "size_bytes": 5,
    "url": "https://exemplo.test/a.csv",
    "dataset_id": "a",
    "version_id": 1,
    "observed_at": T,
    "gdrive_path": "exemplo/a.csv",
    "gdrive_issue": None,
}
CURRENT_META = {
    "view": "current",
    "count": 1,
    "total": 1,
    "limit": 200,
    "after": None,
    "next_after": None,
}
EXCLUSION = {
    "kind": "sha",
    "sha256": SHA,
    "original_path": None,
    "reason": "lixo",
    "note": None,
    "use_previous": False,
    "created_at": T,
}
EXCEPTION = {
    "path": "exemplo/*.tmp",
    "source_id": None,
    "motivo": "temporário",
    "criado_por": "chave",
    "criado_em": T,
    "expira_em": None,
    "vigente": True,
}
LATEST = {
    "version_id": 3,
    "source_id": "exemplo",
    "dataset_id": "a",
    "original_path": "exemplo/a.csv",
    "sha256": SHA,
    "size_bytes": 5,
    "url": None,
    "etag": None,
    "last_modified": None,
    "observed_at": T,
    "created_at": T,
    "verified": True,
    "gdrive_path": "exemplo/a.csv",
    "manifest": {"k": 1},
}
ORPHAN_VERSION = {
    "version_id": 1,
    "sha256": SHA,
    "size_bytes": 5,
    "source_id": "exemplo",
    "dataset_id": "a",
    "url": None,
    "etag": None,
    "last_modified": None,
    "observed_at": T,
    "gdrive_path": None,
}
BATCH_ITEM = {
    "index": 0,
    "event_id": "6f1c1d1e-3a0b-4b46-9b52-0e6a5d9a1c12",
    "original_path": "exemplo/a.csv",
    "sha256": SHA,
    "outcome": "inserted",
    "replayed": False,
    "verified": True,
    "object_ok": True,
    "version_id": 9,
    "gdrive_path": "exemplo/a.csv",
    "diverted_to": None,
    "healed": False,
    "reobserved": False,
    "repaired": False,
    "warnings": [],
}

CASES: list[tuple[str, Any, dict[str, Any]]] = [
    ("run", r.RunResponse, {"data": RUN, "created": True}),
    ("run_get", r.RunGetResponse, {"data": RUN}),
    (
        "plan",
        r.PlanResponse,
        {
            "results": [
                {
                    "index": 0,
                    "original_path": "exemplo/a.csv",
                    "sha256": SHA,
                    "action": "upload",
                    "gdrive_path": f"_versoes/exemplo/{SHA}.csv",
                    "diverted": True,
                    "reason": None,
                }
            ]
        },
    ),
    (
        "batch",
        r.BatchResponse,
        {
            "results": [BATCH_ITEM],
            "counts": {
                "inserted": 1,
                "duplicate": 0,
                "alias": 0,
                "replayed": 0,
                "healed": 0,
                "reobserved": 0,
                "repaired": 0,
            },
        },
    ),
    ("lease", r.LeaseResponse, {"data": LEASE}),
    ("lease_list", r.LeaseListResponse, {"data": [LEASE]}),
    ("lease_released", r.LeaseReleased, {"released": True, "name": "x"}),
    (
        "lookup",
        r.LookupResponse,
        {
            "paths": {
                "exemplo/a.csv": [
                    {
                        "version_id": 1,
                        "sha256": SHA,
                        "etag": None,
                        "last_modified": None,
                        "size_bytes": 5,
                        "created_at": T,
                        "observed_at": T,
                        "last_seen_at": T,
                    }
                ]
            },
            "urls": {
                "https://exemplo.test/a.csv": [
                    {
                        "size_bytes": 5,
                        "created_at": T,
                        "observed_at": T,
                        "last_seen_at": None,
                    }
                ]
            },
        },
    ),
    (
        "plan_across",
        r.PlanAcrossResponse,
        {"generated_at": T, "sources": {"exemplo": PLAN}},
    ),
    (
        "source_plan",
        r.SourcePlanResponse,
        {"source_id": "exemplo", "generated_at": T, **PLAN},
    ),
    (
        "current_one",
        r.CurrentOneResponse,
        {
            "source_id": "exemplo",
            "generated_at": T,
            **PLAN,
            "data": [CURRENT_ITEM],
            "meta": CURRENT_META,
        },
    ),
    (
        "current_many",
        r.CurrentManyResponse,
        {
            "sources": ["exemplo"],
            "signature": "f" * 64,
            "plans": {"exemplo": PLAN},
            "generated_at": T,
            "data": [{**CURRENT_ITEM, "manifest": None}],
            "meta": {**CURRENT_META, "with": "gdrive", "drive_token": "abc"},
        },
    ),
    ("latest", r.LatestVersionResponse, {"data": LATEST}),
    (
        "orphans",
        r.OrphansResponse,
        {
            "data": [{"original_path": "exemplo/a.csv", "versions": [ORPHAN_VERSION]}],
            "meta": {"limit": 10, "after": None, "count": 1, "next_after": None},
        },
    ),
    (
        "exclusions",
        r.ExclusionsResponse,
        {
            "data": [EXCLUSION],
            "meta": {"count": 1, "total": 1, "limit": 200, "offset": 0},
        },
    ),
    ("put", r.PutResponse, {"data": EXCLUSION, "created": False}),
    ("deleted_sha", r.DeletedSha, {"deleted": True, "sha256": SHA}),
    (
        "deleted_path",
        r.DeletedPath,
        {"deleted": True, "original_path": "a/b.csv", "sha256": SHA},
    ),
    (
        "exceptions",
        r.ExceptionsResponse,
        {
            "data": [EXCEPTION],
            "meta": {
                "count": 1,
                "active_count": 1,
                "sha256": SHA_B,
                "generated_at": T,
            },
        },
    ),
    ("exception_put", r.ExceptionPutResponse, {"data": EXCEPTION, "created": True}),
    ("deleted_exception", r.DeletedException, {"deleted": True, "path": "a/*"}),
    ("imported", r.ImportedExceptions, {"added": 2, "existing": 1}),
    (
        "problem",
        ProblemDetails,
        {
            "type": PROBLEM_TYPE_BASE + "validation-error",
            "title": "Dados inválidos",
            "status": 422,
            "detail": "1 problema(s)",
            "instance": "/api/v2/admin/ingest/batch",
            "errors": [{"index": 0, "field": "sha256", "message": "inválido"}],
        },
    ),
]
IDS = [c[0] for c in CASES]


@pytest.mark.parametrize(("_", "model", "body"), CASES, ids=IDS)
def test_valida_o_exemplo_da_rota(_: str, model: Any, body: dict[str, Any]) -> None:
    model.model_validate(body)


@pytest.mark.parametrize(("_", "model", "body"), CASES, ids=IDS)
def test_campo_extra_reprova(_: str, model: Any, body: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        model.model_validate({**body, "inesperado": 1})


@pytest.mark.parametrize(("_", "model", "body"), CASES, ids=IDS)
def test_campo_faltando_reprova(_: str, model: Any, body: dict[str, Any]) -> None:
    required = [
        k
        for k in body
        if k not in ("instance", "errors") or model is not ProblemDetails
    ]
    for key in required:
        broken = copy.deepcopy(body)
        del broken[key]
        with pytest.raises(ValidationError):
            model.model_validate(broken)


def test_campo_extra_em_item_aninhado_reprova() -> None:
    body = {"data": {**RUN, "extra": 1}}
    with pytest.raises(ValidationError):
        r.RunGetResponse.model_validate(body)


def test_campo_faltando_em_item_aninhado_reprova() -> None:
    item = {k: v for k, v in BATCH_ITEM.items() if k != "warnings"}
    body = {"results": [item], "counts": CASES[3][2]["counts"]}
    with pytest.raises(ValidationError):
        r.BatchResponse.model_validate(body)


def test_manifesto_so_aparece_quando_pedido() -> None:
    item = r.CurrentItem.model_validate(CURRENT_ITEM)
    assert item.manifest is None
    assert r.CurrentItem.model_validate({**CURRENT_ITEM, "manifest": {"a": 1}}).manifest


def test_meta_traz_with_pelo_nome_do_fio() -> None:
    meta = r.CurrentMeta.model_validate({**CURRENT_META, "with": "gdrive"})
    assert meta.with_ == "gdrive"
    with pytest.raises(ValidationError):
        r.CurrentMeta.model_validate({**CURRENT_META, "with": "outro"})


def test_resultado_do_lote_recusa_outcome_desconhecido() -> None:
    with pytest.raises(ValidationError):
        r.BatchResultItem.model_validate({**BATCH_ITEM, "outcome": "talvez"})


def test_problem_com_erro_de_query() -> None:
    p = ProblemDetails.model_validate(
        {
            "type": PROBLEM_TYPE_BASE + "validation-error",
            "title": "Dados inválidos",
            "status": 422,
            "detail": "Um ou mais parâmetros da requisição são inválidos.",
            "instance": "/api/v2/admin/ingest/current",
            "errors": [
                {"loc": ["query", "limit"], "msg": "x", "type": "less_than_equal"}
            ],
        }
    )
    assert p.type_suffix == "validation-error"


def test_problem_com_extras_do_portal() -> None:
    base = {
        "type": PROBLEM_TYPE_BASE + "conflict",
        "title": "Conflito",
        "status": 409,
        "detail": "d",
    }
    ProblemDetails.model_validate({**base, "lease": LEASE})
    ProblemDetails.model_validate({**base, "status": 412, "signature": "s"})
    ProblemDetails.model_validate({**base, "status": 413, "limit": 200})


def test_problem_recusa_type_fora_da_base_e_status_de_sucesso() -> None:
    ok = {"title": "t", "detail": "d", "status": 404}
    with pytest.raises(ValidationError):
        ProblemDetails.model_validate({**ok, "type": "https://outro.test/not-found"})
    with pytest.raises(ValidationError):
        ProblemDetails.model_validate({**ok, "type": PROBLEM_TYPE_BASE})
    with pytest.raises(ValidationError):
        ProblemDetails.model_validate(
            {**ok, "type": PROBLEM_TYPE_BASE + "not-found", "status": 200}
        )


@pytest.mark.parametrize(
    "tipo",
    [
        "unauthorized",
        "forbidden",
        "bad-request",
        "validation-error",
        "not-found",
        "conflict",
        "payload-too-large",
        "batch-too-large",
        "service-unavailable",
        "internal-error",
        "admin-api-not-configured",
        "method-not-allowed",
    ],
)
def test_vocabulario_do_servidor(tipo: str) -> None:
    assert tipo in PROBLEM_TYPES
