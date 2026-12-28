"""Tests for converter_contract_version."""

from __future__ import annotations

import types
from pathlib import Path
from typing import Any

import pytest

import quantilica.core as core
from quantilica.core.lake import (
    LakeConverter,
    converter_contract_version,
    converter_inventory,
)


class _Base:
    source_id = "fonte_x"

    def datasets(self) -> list[str]:
        return ["a"]

    def convert(
        self,
        input_dir: Path,
        lake_dir: Path,
        *,
        datasets: Any = None,
        force: bool = False,
    ) -> Any:
        return None


class _ClassLevel(_Base):
    contract_version = 3


def test_absent_returns_none_and_protocol_holds() -> None:
    conv = _Base()
    assert converter_contract_version(conv) is None
    assert isinstance(conv, LakeConverter)


def test_class_attribute() -> None:
    assert converter_contract_version(_ClassLevel()) == 3
    assert isinstance(_ClassLevel(), LakeConverter)


def test_instance_attribute() -> None:
    conv: Any = _Base()
    conv.contract_version = 7
    assert converter_contract_version(conv) == 7


def test_module_attribute() -> None:
    mod: Any = types.ModuleType("fake_lake")
    mod.source_id = "fonte_m"
    mod.contract_version = 2
    assert converter_contract_version(mod) == 2


@pytest.mark.parametrize("bad", [0, -1, "1", 1.0, True, False])
def test_invalid_values_raise_with_source_id(bad: object) -> None:
    conv: Any = _Base()
    conv.contract_version = bad
    with pytest.raises(ValueError, match="fonte_x"):
        converter_contract_version(conv)


def test_invalid_without_source_id_uses_placeholder() -> None:
    obj = types.SimpleNamespace(contract_version=0)
    with pytest.raises(ValueError, match=r"'\?'"):
        converter_contract_version(obj)


def test_inventory_unchanged(tmp_path: Path) -> None:
    assert converter_inventory(_ClassLevel(), tmp_path) is None


def test_reexported() -> None:
    assert core.converter_contract_version is converter_contract_version
    assert "converter_contract_version" in core.__all__
