"""Modelos de pedido do contrato do ledger: um caso válido e um inválido por regra."""

from __future__ import annotations

import datetime as dt
import uuid
from typing import Any

import pytest

pytest.importorskip("pydantic")

from pydantic import ValidationError  # noqa: E402

from quantilica.core.ledger_contract import (  # noqa: E402
    DEFAULT_LIMITS,
    BatchItem,
    ExceptionImportIn,
    ExceptionIn,
    LeaseAcquire,
    LeaseRenew,
    Limits,
    LookupIn,
    PathExclusionIn,
    PlanItem,
    RunClose,
    RunIn,
    ShaExclusionIn,
    check_json_text,
    is_versioned,
    versioned_path,
)

SHA = "ab" * 32
UID = "11111111-1111-4111-8111-111111111111"


def _item(**over: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "event_id": UID,
        "observed_at": "2024-05-01T10:00:00Z",
        "source_id": "fonte",
        "original_path": "fonte/dados/a.csv",
        "sha256": SHA,
        "size_bytes": 10,
    }
    base.update(over)
    return base


def _erro(model: Any, dados: dict[str, Any], trecho: str) -> None:
    with pytest.raises(ValidationError) as exc:
        model(**dados)
    assert trecho in str(exc.value)


def test_run_in_valido_e_fuso_obrigatorio() -> None:
    run = RunIn(
        run_uid=UID, fetcher="f", command="c", started_at="2024-01-01T00:00:00Z"
    )
    assert run.run_uid == uuid.UUID(UID)
    assert run.started_at == dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
    _erro(
        RunIn,
        {
            "run_uid": UID,
            "fetcher": "f",
            "command": "c",
            "started_at": "2024-01-01T00:00:00",
        },
        "fuso",
    )


def test_run_in_extra_proibido() -> None:
    _erro(RunIn, {"run_uid": UID, "fetcher": "f", "command": "c", "x": 1}, "x")


def test_run_close() -> None:
    assert RunClose(status="success").status == "success"
    _erro(RunClose, {"status": "other"}, "status")
    _erro(RunClose, {"status": "failed", "exit_code": 2**31}, "exit_code")


def test_batch_item_valido_normaliza() -> None:
    item = BatchItem(**_item(original_path="fonte\\dados\\a.csv", sha256=SHA.upper()))
    assert item.original_path == "fonte/dados/a.csv"
    assert item.sha256 == SHA


def test_batch_item_data_de_evento_fora_da_janela() -> None:
    _erro(BatchItem, _item(observed_at="1999-12-31T00:00:00Z"), "anterior a 2000")
    futuro = (dt.datetime.now(dt.UTC) + dt.timedelta(hours=3)).isoformat()
    _erro(BatchItem, _item(observed_at=futuro), "no futuro")
    _erro(BatchItem, _item(observed_at="2024-05-01T10:00:00"), "fuso")


def test_batch_item_verified_e_gdrive_path() -> None:
    _erro(BatchItem, _item(verified=True), "exige gdrive_path")
    _erro(BatchItem, _item(gdrive_path="fonte/dados/a.csv"), "só vale com verified")
    _erro(
        BatchItem,
        _item(verified=True, gdrive_path="fonte/outro.csv"),
        "deve ser o original_path ou o caminho imutável",
    )
    ok = BatchItem(**_item(verified=True, gdrive_path="fonte/dados/a.csv"))
    assert ok.gdrive_path == "fonte/dados/a.csv"
    imutavel = versioned_path("fonte/dados/a.csv", SHA)
    assert (
        BatchItem(**_item(verified=True, gdrive_path=imutavel)).gdrive_path == imutavel
    )


def test_batch_item_procedencia() -> None:
    _erro(BatchItem, _item(modified_source="header"), "exige source_modified_at")
    _erro(
        BatchItem,
        _item(modified_source="a\nb", source_modified_at="2024-01-01T00:00:00Z"),
        "controle",
    )
    ok = BatchItem(
        **_item(modified_source="header", source_modified_at="2024-01-01T00:00:00Z")
    )
    assert ok.modified_source == "header"


def test_batch_item_caminho_e_sha_invalidos() -> None:
    _erro(BatchItem, _item(original_path="../x"), "")
    _erro(BatchItem, _item(sha256="zz"), "SHA-256")
    _erro(BatchItem, _item(extra_campo=1), "extra_campo")


def test_texto_nul_substituto_e_nan() -> None:
    _erro(BatchItem, _item(url="a\x00b"), "NUL")
    _erro(BatchItem, _item(manifest={"k": "a\ud800b"}), "substituto")
    _erro(BatchItem, _item(manifest={"a\ud800": 1}), "substituto")
    _erro(BatchItem, _item(manifest={"k": float("nan")}), "NaN")
    _erro(BatchItem, _item(manifest={"k\x00": 1}), "NUL")
    _erro(BatchItem, _item(source_meta={"a": {"b": ["\x00"]}}), "NUL")


def test_plan_item() -> None:
    assert PlanItem(original_path="a/b", sha256=SHA).sha256 == SHA
    _erro(PlanItem, {"original_path": "/abs", "sha256": SHA}, "")
    _erro(PlanItem, {"original_path": "a/b", "sha256": "1"}, "SHA-256")


def test_lookup_urls_sem_source_id() -> None:
    assert LookupIn(paths=["a\\b"], urls=["http://x"], source_id="s").paths == ["a/b"]
    _erro(LookupIn, {"urls": ["http://x"]}, "urls exige source_id")


def test_leases() -> None:
    assert LeaseAcquire(name="n", holder="h", ttl_seconds=5).ttl_seconds == 5
    _erro(LeaseAcquire, {"name": "n", "holder": "h", "ttl_seconds": 0}, "ttl_seconds")
    _erro(LeaseRenew, {"holder": ""}, "holder")


def test_exclusoes_com_motivo_em_branco() -> None:
    assert ShaExclusionIn(reason="  ruim  ").reason == "ruim"
    _erro(ShaExclusionIn, {"reason": "   "}, "motivo é obrigatório")
    _erro(
        PathExclusionIn,
        {"original_path": "a/b", "sha256": SHA, "reason": " "},
        "motivo é obrigatório",
    )
    assert (
        PathExclusionIn(original_path="a\\b", sha256=SHA, reason="r").original_path
        == "a/b"
    )


def test_excecoes() -> None:
    assert ExceptionIn(path="a/*.csv", motivo=" m ").motivo == "m"
    _erro(ExceptionIn, {"path": "a", "motivo": " "}, "motivo é obrigatório")
    _erro(ExceptionIn, {"path": "/a", "motivo": "m"}, "")
    assert ExceptionImportIn(text="a\n#b", motivo="m").text == "a\n#b"
    _erro(ExceptionImportIn, {"text": "", "motivo": "m"}, "text")


def test_check_json_text_profundidade() -> None:
    aninhado: Any = "x"
    for _ in range(40):
        aninhado = [aninhado]
    with pytest.raises(ValueError, match="aninhado"):
        check_json_text(aninhado)
    check_json_text({"a": [1, 2.5, "ok"]})


def test_caminho_versionado() -> None:
    assert versioned_path("/fonte/x/a.csv", SHA) == f"_versoes/fonte/{SHA}.csv"
    assert is_versioned("_versoes/fonte/x") and not is_versioned("fonte/x")


def test_limits() -> None:
    assert DEFAULT_LIMITS.batch_max_items == 200
    assert DEFAULT_LIMITS.batch_max_payload_bytes == 4 * 1024 * 1024
    assert DEFAULT_LIMITS.lookup_max_items == 5000
    assert (DEFAULT_LIMITS.lease_default_s, DEFAULT_LIMITS.lease_max_s) == (900, 7200)
    assert Limits(batch_max_items=500).batch_max_items == 500
    with pytest.raises(ValueError, match="500"):
        Limits(batch_max_items=501)
    with pytest.raises(ValueError):
        Limits(lease_default_s=8000)


@pytest.mark.parametrize(
    "value", ["0001-01-01T00:00:00+05:00", "9999-12-31T23:00:00-05:00"]
)
def test_date_with_offset_past_the_limits_is_a_validation_error(value: str) -> None:
    """Não é OverflowError (viraria 500): é erro de validação (422)."""
    with pytest.raises(ValidationError, match="fora do intervalo"):
        BatchItem.model_validate(_item(last_modified=value))
