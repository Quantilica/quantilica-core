"""Testes de quantilica.core.renames (regra do fetcher e reescrita do manifesto)."""

from __future__ import annotations

import copy
import datetime as dt
import json
import os
from importlib import metadata
from pathlib import Path

import pytest

from quantilica.core import renames
from quantilica.core.manifests import manifest_sidecar_path, trusted_sha256
from quantilica.core.renames import (
    ENTRY_POINT_GROUP,
    Renomeacao,
    has_rename,
    in_versions_dir,
    load_rule,
    resolve,
    rewrite_manifest,
    rewrite_sidecar,
)

WHEN = dt.datetime(2026, 12, 9, 12, 0, 0, tzinfo=dt.UTC)
OLD = "b3/derivativos_agro/2026/derivativos_agro-x-20261118.csv"
NEW = "b3/derivativos-agro/2026/derivativos-agro_2026-11-18_x.csv"


def manifest() -> dict:
    return {
        "dataset_id": "derivativos_agro",
        "path": f"/mnt/z/data/{OLD}",
        "sha256": "a" * 64,
        "size_bytes": 5,
        "source_id": "b3",
        "metadata": {},
    }


def test_constants() -> None:
    assert ENTRY_POINT_GROUP == "quantilica.renomeacoes"


def test_resolve_string_sets_dataset_from_second_segment() -> None:
    got = resolve(lambda p: NEW, OLD)
    assert got == Renomeacao(NEW, "derivativos-agro")


def test_resolve_keeps_explicit_dataset_id() -> None:
    got = resolve(lambda p: Renomeacao(NEW, "outro"), OLD)
    assert got == Renomeacao(NEW, "outro")


def test_resolve_none_and_equal_path() -> None:
    assert resolve(lambda p: None, OLD) is None
    assert resolve(lambda p: p, OLD) is None
    assert (
        resolve(lambda p: "b3//derivativos_agro/2026/" + OLD.rsplit("/", 1)[1], OLD)
        is None
    )


def test_resolve_normalizes_input_and_output() -> None:
    seen: list[str] = []

    def rule(p: str) -> str:
        seen.append(p)
        return "b3\\x\\2026\\a.csv"

    got = resolve(rule, " b3\\y\\2026\\a-b.csv ")
    assert seen == ["b3/y/2026/a-b.csv"]
    assert got == Renomeacao("b3/x/2026/a.csv", "x")


def test_resolve_refuses_versions_dir() -> None:
    with pytest.raises(ValueError, match="_versoes"):
        resolve(lambda p: NEW, "b3/_versoes/x/a.csv")
    with pytest.raises(ValueError, match="_versoes"):
        resolve(lambda p: "b3/_versoes/a.csv", OLD)


def test_resolve_refuses_other_source_and_bad_results() -> None:
    with pytest.raises(ValueError, match="fonte"):
        resolve(lambda p: "ibge/x/a.csv", OLD)
    with pytest.raises(ValueError, match="dataset_id"):
        resolve(lambda p: "b3/a.csv", OLD)
    with pytest.raises(ValueError):
        resolve(lambda p: 3, OLD)  # type: ignore[arg-type,return-value]
    with pytest.raises(ValueError):
        resolve(lambda p: "../x/a/b.csv", OLD)
    with pytest.raises(ValueError, match="vazio"):
        resolve(lambda p: Renomeacao(NEW, "  "), OLD)


def test_resolve_single_segment_ok_with_dataset_id() -> None:
    assert resolve(lambda p: Renomeacao("b3/a.csv", "x"), OLD) == Renomeacao(
        "b3/a.csv", "x"
    )


def test_in_versions_dir() -> None:
    assert in_versions_dir("b3/_versoes/a")
    assert in_versions_dir("b3\\_versoes\\a")
    assert not in_versions_dir("b3/x_versoes/a")


def test_rewrite_manifest_semantics_and_purity() -> None:
    original = manifest()
    before = copy.deepcopy(original)
    out = rewrite_manifest(
        original,
        old_path=OLD,
        new_path=NEW,
        new_dataset_id="derivativos-agro",
        operation_id="op-1",
        when=WHEN,
    )
    assert original == before
    assert out["path"] == f"/mnt/z/data/{NEW}"
    assert out["dataset_id"] == "derivativos-agro"
    assert out["sha256"] == "a" * 64 and out["size_bytes"] == 5
    assert out["metadata"]["renomeacoes"] == [
        {"de": OLD, "para": NEW, "em": "2026-12-09T12:00:00Z", "operacao": "op-1"}
    ]


def test_rewrite_manifest_appends_history_and_leaves_foreign_path() -> None:
    first = rewrite_manifest(
        manifest(),
        old_path=OLD,
        new_path=NEW,
        new_dataset_id="d",
        operation_id="1",
        when=WHEN,
    )
    second = rewrite_manifest(
        first,
        old_path=NEW,
        new_path=OLD,
        new_dataset_id="derivativos_agro",
        operation_id="2",
        when=WHEN,
    )
    assert second["path"] == f"/mnt/z/data/{OLD}"
    assert [h["operacao"] for h in second["metadata"]["renomeacoes"]] == ["1", "2"]
    other = manifest() | {"path": "/mnt/z/data/b3/outro/arq.csv"}
    out = rewrite_manifest(
        other,
        old_path=OLD,
        new_path=NEW,
        new_dataset_id="d",
        operation_id="3",
        when=WHEN,
    )
    assert out["path"] == "/mnt/z/data/b3/outro/arq.csv"


def test_rewrite_manifest_so_troca_o_sufixo_numa_fronteira_de_segmento() -> None:
    """``xb3/a/f.csv`` termina em ``b3/a/f.csv`` por texto, mas não por segmento."""
    old, new = "b3/a/2026/f.csv", "b3/b/2026/f.csv"
    kw = dict(
        old_path=old, new_path=new, new_dataset_id="b", operation_id="1", when=WHEN
    )
    colado = rewrite_manifest({"path": "/x/xb3/a/2026/f.csv"}, **kw)
    assert colado["path"] == "/x/xb3/a/2026/f.csv"
    certo = rewrite_manifest({"path": "/x/b3/a/2026/f.csv"}, **kw)
    assert certo["path"] == "/x/b3/b/2026/f.csv"
    # caminho relativo igual ao antigo: o prefixo vazio também é fronteira
    assert rewrite_manifest({"path": old}, **kw)["path"] == new


def test_rewrite_manifest_metadata_que_nao_e_objeto_nao_e_sobrescrito() -> None:
    avisos: list[str] = []
    m = {"path": "/x/b3/a/2026/f.csv", "dataset_id": "a", "metadata": "nota antiga"}
    out = rewrite_manifest(
        m,
        old_path="b3/a/2026/f.csv",
        new_path="b3/b/2026/f.csv",
        new_dataset_id="b",
        operation_id="op",
        when=WHEN,
        warnings=avisos,
    )
    assert out["metadata"] == "nota antiga"
    assert out["dataset_id"] == "b" and out["path"] == "/x/b3/b/2026/f.csv"
    assert len(avisos) == 1 and "metadata" in avisos[0]
    assert m["metadata"] == "nota antiga"


def test_rewrite_manifest_renomeacoes_que_nao_e_lista_nao_e_sobrescrito() -> None:
    avisos: list[str] = []
    m = {"path": "/x/b3/a/2026/f.csv", "metadata": {"renomeacoes": {"de": "x"}}}
    out = rewrite_manifest(
        m,
        old_path="b3/a/2026/f.csv",
        new_path="b3/b/2026/f.csv",
        new_dataset_id="b",
        operation_id="op",
        when=WHEN,
        warnings=avisos,
    )
    assert out["metadata"]["renomeacoes"] == {"de": "x"}
    assert len(avisos) == 1 and "renomeacoes" in avisos[0]
    # sem a lista de avisos, o comportamento é o mesmo (sem erro)
    again = rewrite_manifest(
        m,
        old_path="b3/a/2026/f.csv",
        new_path="b3/b/2026/f.csv",
        new_dataset_id="b",
        operation_id="op",
        when=WHEN,
    )
    assert again == out


def test_rewrite_sidecar_devolve_os_avisos(tmp_path: Path) -> None:
    sidecar = tmp_path / "f.csv.manifest.json"
    sidecar.write_text(json.dumps({"metadata": "nota"}), "utf-8")
    avisos: list[str] = []
    rewrite_sidecar(
        sidecar,
        old_path=OLD,
        new_path=NEW,
        new_dataset_id="d",
        operation_id="1",
        when=WHEN,
        warnings=avisos,
    )
    assert avisos and json.loads(sidecar.read_text("utf-8"))["metadata"] == "nota"


def test_rewrite_manifest_without_metadata_or_path_and_naive_when() -> None:
    out = rewrite_manifest(
        {"sha256": "b" * 64, "metadata": None},
        old_path=OLD,
        new_path=NEW,
        new_dataset_id="d",
        operation_id="1",
        when=dt.datetime(2026, 1, 2, 3, 4, 5),
    )
    assert "path" not in out
    assert out["dataset_id"] == "d"
    assert out["metadata"]["renomeacoes"][0]["em"] == "2026-01-02T03:04:05Z"


def test_rewrite_sidecar_atomic_and_newer_than_data(tmp_path: Path) -> None:
    data = tmp_path / "a.csv"
    data.write_bytes(b"12345")
    old_time = 1_700_000_000
    sidecar = manifest_sidecar_path(data)
    sidecar.write_text(
        json.dumps(manifest() | {"sha256": "c" * 64, "size_bytes": 5}), encoding="utf-8"
    )
    # dado "do futuro" em relação ao sidecar: o sidecar tem de ficar mais novo
    os.utime(data, (old_time + 10_000_000, old_time + 10_000_000))
    out = rewrite_sidecar(
        sidecar,
        old_path=OLD,
        new_path=NEW,
        new_dataset_id="derivativos-agro",
        operation_id="op",
        when=WHEN,
        data=data,
    )
    on_disk = json.loads(sidecar.read_text(encoding="utf-8"))
    assert on_disk == out
    assert sidecar.stat().st_mtime > data.stat().st_mtime
    assert trusted_sha256(data) == "c" * 64
    assert not list(tmp_path.glob("*.tmp*"))
    assert sidecar.read_text(encoding="utf-8") == json.dumps(
        out, ensure_ascii=False, indent=2, sort_keys=True
    )


def test_rewrite_sidecar_errors(tmp_path: Path) -> None:
    kw = dict(
        old_path=OLD, new_path=NEW, new_dataset_id="d", operation_id="1", when=WHEN
    )
    with pytest.raises(FileNotFoundError):
        rewrite_sidecar(tmp_path / "nao.manifest.json", **kw)
    bad = tmp_path / "x.manifest.json"
    bad.write_text("[1]", encoding="utf-8")
    with pytest.raises(ValueError):
        rewrite_sidecar(bad, **kw)


class _EP:
    def __init__(self, name: str, value: str, target: object) -> None:
        self.name, self.value, self._target = name, value, target

    def load(self) -> object:
        return self._target


def _patch(monkeypatch: pytest.MonkeyPatch, eps: list[_EP]) -> list[str]:
    groups: list[str] = []

    def fake(*, group: str) -> list[_EP]:
        groups.append(group)
        return eps

    monkeypatch.setattr(renames.metadata, "entry_points", fake)
    return groups


def test_load_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    def rule(p: str) -> None:
        return None

    groups = _patch(
        monkeypatch, [_EP("b3", "b3_fetcher.r:renomear", rule), _EP("x", "x:y", len)]
    )
    assert load_rule("b3") is rule
    assert load_rule("nada") is None
    assert set(groups) == {ENTRY_POINT_GROUP}


def test_load_rule_ambiguous_or_not_callable(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch(monkeypatch, [_EP("b3", "a:r", len), _EP("b3", "b:r", len)])
    with pytest.raises(RuntimeError, match="ambígua"):
        load_rule("b3")
    _patch(monkeypatch, [_EP("b3", "a:r", 5)])
    with pytest.raises(RuntimeError, match="chamável"):
        load_rule("b3")


def test_load_rule_real_entry_points_is_safe() -> None:
    assert load_rule("fetcher-que-nao-existe-xyz") is None
    assert metadata.entry_points(group=ENTRY_POINT_GROUP) is not None


def test_has_rename_detecta_a_operacao_ja_aplicada() -> None:
    kw = dict(old_path=OLD, new_path=NEW, operation_id="op-9")
    assert not has_rename(manifest(), **kw)
    assert not has_rename({"metadata": {"renomeacoes": "x"}}, **kw)
    out = rewrite_manifest(
        manifest(),
        old_path=OLD,
        new_path=NEW,
        new_dataset_id="d",
        operation_id="op-9",
        when=WHEN,
    )
    assert has_rename(out, **kw)
    assert not has_rename(out, **{**kw, "operation_id": "outra"})
    assert not has_rename(out, **{**kw, "old_path": NEW})
