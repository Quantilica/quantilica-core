"""``quantilica.core.catalog``: o catálogo que os fetchers copiavam.

Cada teste reproduz o uso típico de um fetcher: a cópia local de referência está
no próprio teste (como era antes) e o catálogo montado pelo módulo comum tem de
ser idêntico a ela, chave por chave e na mesma ordem.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
from dataclasses import asdict, dataclass
from functools import partial
from typing import Any

import pytest

from quantilica.core import catalog, registry

# --- A cópia local que a classe dominante de fetchers mantinha ----------------


@dataclass(frozen=True)
class RefEntry:
    id: str
    base_id: str
    name: str
    url: str
    ext: str
    group: str
    source: str = "pgfn"
    year: int | None = None
    quarter: int | None = None
    month: int | None = None
    slug: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RefGroup:
    name: str
    entries: list[RefEntry]

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "entries": [e.to_dict() for e in self.entries]}


def ref_static(group, *, id, name, url, ext="csv"):
    return RefEntry(id=id, base_id=id, name=name, url=url, ext=ext, group=group)


def ref_annual(
    group,
    *,
    base_id,
    name_template,
    url_template,
    start_year,
    end_year=None,
    ext="csv",
):
    end = end_year or dt.date.today().year
    return [
        RefEntry(
            id=f"{base_id}_{y}",
            base_id=base_id,
            name=name_template.format(year=y),
            url=url_template.format(year=y),
            ext=ext,
            group=group,
            year=y,
        )
        for y in range(start_year, end + 1)
    ]


def ref_monthly(
    group,
    *,
    base_id,
    name_template,
    url_template,
    start_year,
    end_year=None,
    ext="parquet",
):
    end = end_year or dt.date.today().year
    entries = []
    for y in range(start_year, end + 1):
        for m in range(1, 13):
            entries.append(
                RefEntry(
                    id=f"{base_id}_{y}_{m:02d}",
                    base_id=base_id,
                    name=name_template.format(year=y, month=m),
                    url=url_template.format(year=y, month=f"{m:02d}"),
                    ext=ext,
                    group=group,
                    year=y,
                    month=m,
                )
            )
    return entries


# --- O fetcher da classe dominante, trocando a cópia pelo módulo comum --------


@dataclass(frozen=True)
class DatasetEntry(catalog.DatasetEntry):
    source: str = "pgfn"


GroupInfo = catalog.GroupInfo
static_dataset = partial(catalog.static_dataset, entry_cls=DatasetEntry)
annual_datasets = partial(catalog.annual_datasets, entry_cls=DatasetEntry)
monthly_datasets = partial(
    catalog.monthly_datasets, entry_cls=DatasetEntry, ext="parquet"
)

ANUAL = dict(
    base_id="pgfn_fgts",
    name_template="FGTS {year}",
    url_template="https://example.org/{year}/fgts.csv",
    start_year=2022,
    end_year=2025,
)
MENSAL = dict(
    base_id="carga",
    name_template="Carga {year}/{month}",
    url_template="https://example.org/{year}/{month}/carga.parquet",
    start_year=2024,
    end_year=2025,
)


def _dicts(entries):
    return [e.to_dict() for e in entries]


def test_entrada_dominante_tem_os_mesmos_campos_na_mesma_ordem() -> None:
    novo = [f.name for f in dataclasses.fields(DatasetEntry)]
    antigo = [f.name for f in dataclasses.fields(RefEntry)]
    assert novo == antigo
    assert list(asdict(DatasetEntry("a", "b", "c", "d", "e", "f"))) == antigo


def test_entrada_dominante_tem_o_mesmo_valor_padrao_e_o_mesmo_dict() -> None:
    novo = DatasetEntry(id="a", base_id="b", name="c", url="d", ext="e", group="f")
    antigo = RefEntry(id="a", base_id="b", name="c", url="d", ext="e", group="f")
    assert novo.source == "pgfn"
    assert novo.to_dict() == antigo.to_dict()
    assert list(novo.to_dict()) == list(antigo.to_dict())
    assert dataclasses.is_dataclass(novo)
    with pytest.raises(dataclasses.FrozenInstanceError):
        novo.id = "x"  # type: ignore[misc]


def test_static_dataset_igual_a_cópia_local() -> None:
    kw = dict(id="pgfn_x", name="X", url="https://example.org/x.csv")
    assert static_dataset("g", **kw).to_dict() == ref_static("g", **kw).to_dict()
    assert (
        static_dataset("g", **kw, ext="zip").to_dict()
        == ref_static("g", **kw, ext="zip").to_dict()
    )


def test_annual_datasets_igual_a_cópia_local() -> None:
    assert _dicts(annual_datasets("g", **ANUAL)) == _dicts(ref_annual("g", **ANUAL))
    assert _dicts(annual_datasets("g", **ANUAL, ext="zip")) == _dicts(
        ref_annual("g", **ANUAL, ext="zip")
    )


def test_annual_datasets_sem_end_year_vai_ate_o_ano_corrente() -> None:
    sem_fim = {k: v for k, v in ANUAL.items() if k != "end_year"}
    novo = annual_datasets("g", **sem_fim)
    assert [e.year for e in novo] == list(range(2022, dt.date.today().year + 1))
    assert _dicts(novo) == _dicts(ref_annual("g", **sem_fim))


def test_monthly_datasets_igual_a_cópia_local() -> None:
    novo = monthly_datasets("g", **MENSAL)
    assert len(novo) == 24
    assert _dicts(novo) == _dicts(ref_monthly("g", **MENSAL))
    assert novo[0].id == "carga_2024_01"
    assert novo[0].url == "https://example.org/2024/01/carga.parquet"
    assert novo[0].name == "Carga 2024/1"


def test_grupo_dominante_igual_a_cópia_local() -> None:
    novo = GroupInfo(name="Grupo", entries=annual_datasets("g", **ANUAL))
    antigo = RefGroup(name="Grupo", entries=ref_annual("g", **ANUAL))
    assert novo.to_dict() == antigo.to_dict()
    assert dataclasses.is_dataclass(novo)
    with pytest.raises(dataclasses.FrozenInstanceError):
        novo.name = "x"  # type: ignore[misc]


def test_entry_cls_é_obrigatório_nos_construtores() -> None:
    # Sem a classe do fetcher a base não sabe o ``source``: o verificador de tipos
    # recusa a chamada (ver ``test_catalog_tipos.py``) e a execução também.
    kw = dict(name="n", url="u")
    with pytest.raises(TypeError, match="entry_cls"):
        catalog.static_dataset("g", id="x", **kw)  # type: ignore[call-arg]
    with pytest.raises(TypeError, match="entry_cls"):
        catalog.annual_datasets(  # type: ignore[call-arg]
            "g", base_id="x", name_template="n", url_template="u", start_year=2020
        )
    with pytest.raises(TypeError, match="entry_cls"):
        catalog.monthly_datasets(  # type: ignore[call-arg]
            "g", base_id="x", name_template="n", url_template="u", start_year=2020
        )


def test_a_base_direta_precisa_do_source_por_palavra_chave() -> None:
    with pytest.raises(TypeError, match="source"):
        catalog.static_dataset(
            "g", id="x", name="n", url="u", entry_cls=catalog.DatasetEntry
        )
    base = catalog.static_dataset(
        "g", id="x", name="n", url="u", entry_cls=catalog.DatasetEntry, source="s"
    )
    assert type(base) is catalog.DatasetEntry
    assert base.source == "s"


# --- Variante com campo a mais, na mesma posição (ons: ``day``) ---------------


@dataclass(frozen=True)
class OnsEntry(catalog.DatasetEntry):
    source: str = "ons"
    day: int | None = None


def test_campo_a_mais_da_subclasse_vem_no_fim_como_na_cópia_local() -> None:
    @dataclass(frozen=True)
    class RefOns:
        id: str
        base_id: str
        name: str
        url: str
        ext: str
        group: str
        source: str = "ons"
        year: int | None = None
        quarter: int | None = None
        month: int | None = None
        slug: str | None = None
        day: int | None = None

    novo = OnsEntry("i", "b", "n", "u", "e", "g", day=3)
    antigo = RefOns("i", "b", "n", "u", "e", "g", day=3)
    assert list(novo.to_dict()) == list(asdict(antigo))
    assert novo.to_dict() == asdict(antigo)


# --- Variante divergente: campos próprios viram subclasse (aneel) -------------


@dataclass(frozen=True)
class AneelEntry(catalog.DatasetEntry):
    source: str = "aneel"
    package: str | None = None
    resource_id: str | None = None
    remote_size: int | None = None
    remote_modified: str | None = None
    tier: str = "padrao"


def test_subclasse_divergente_mantém_to_dict_e_aceita_os_campos_nos_construtores() -> (
    None
):
    entrada = AneelEntry(
        id="a_1",
        base_id="a",
        name="A",
        url="https://example.org/a.csv",
        ext="csv",
        group="tarifas",
        package="pkg",
        resource_id="r1",
        remote_size=10,
        remote_modified="2026-01-02T00:00:00+00:00",
    )
    assert entrada.to_dict() == {
        "id": "a_1",
        "base_id": "a",
        "name": "A",
        "url": "https://example.org/a.csv",
        "ext": "csv",
        "group": "tarifas",
        "source": "aneel",
        "year": None,
        "quarter": None,
        "month": None,
        "slug": None,
        "package": "pkg",
        "resource_id": "r1",
        "remote_size": 10,
        "remote_modified": "2026-01-02T00:00:00+00:00",
        "tier": "padrao",
    }
    via_construtor = catalog.static_dataset(
        "tarifas",
        id="a_1",
        name="A",
        url="https://example.org/a.csv",
        entry_cls=AneelEntry,
        package="pkg",
        tier="r1",
    )
    assert isinstance(via_construtor, AneelEntry)
    assert via_construtor.package == "pkg"
    assert via_construtor.tier == "r1"
    grupo = catalog.GroupInfo(name="Tarifas", entries=[entrada, via_construtor])
    assert [e["tier"] for e in grupo.to_dict()["entries"]] == ["padrao", "r1"]


def test_campos_extras_chegam_a_todas_as_entradas_dos_construtores_em_lote() -> None:
    entradas = catalog.annual_datasets(
        "g", **ANUAL, entry_cls=AneelEntry, package="pkg"
    )
    assert {e.package for e in entradas} == {"pkg"}
    assert len(entradas) == 4
    assert all(isinstance(e, AneelEntry) for e in entradas)
    mensais = catalog.monthly_datasets("g", **MENSAL, entry_cls=AneelEntry, tier="r1")
    assert {e.tier for e in mensais} == {"r1"}


def test_campo_extra_desconhecido_é_erro() -> None:
    with pytest.raises(TypeError, match="nope"):
        catalog.annual_datasets("g", **ANUAL, entry_cls=OnsEntry, nope=1)


# --- expand_group --------------------------------------------------------------

GROUPS = {"a": {}, "b": {}, "c": {}}
ALIASES = {"todos": ["a", "b", "c"], "ab": ["a", "b", "x"]}


def _expand_do_fetcher(key: str) -> list[str]:
    """Como o fetcher a declara: uma casca fina sobre o módulo comum."""
    return catalog.expand_group(key, GROUPS, ALIASES)


def _expand_cópia_local(key: str) -> list[str]:
    if key in GROUPS:
        return [key]
    targets = ALIASES.get(key)
    if targets is None:
        raise ValueError(f"Grupo desconhecido: {key!r}")
    return [t for t in targets if t in GROUPS]


@pytest.mark.parametrize("key", ["a", "c", "todos", "ab"])
def test_expand_group_igual_a_cópia_local(key: str) -> None:
    assert _expand_do_fetcher(key) == _expand_cópia_local(key)


def test_expand_group_ignora_destino_que_não_é_grupo() -> None:
    assert _expand_do_fetcher("ab") == ["a", "b"]


def test_expand_group_desconhecido_levanta_value_error_com_a_mesma_mensagem() -> None:
    with pytest.raises(ValueError) as novo:
        _expand_do_fetcher("zzz")
    with pytest.raises(ValueError) as antigo:
        _expand_cópia_local("zzz")
    assert str(novo.value) == str(antigo.value) == "Grupo desconhecido: 'zzz'"


# O ``GROUP_ALIASES`` do pgfn: cada apelido aponta para um grupo só, como ``str``.
_GROUPS_PGFN = {"sida": {}, "previdenciario": {}, "fgts": {}}
_GROUP_ALIASES_PGFN = {
    "padrao": "sida",
    "nao_previdenciario": "sida",
    "dau": "sida",
    "prev": "previdenciario",
    "tributaria": "sida",
}


@pytest.mark.parametrize(
    ("apelido", "esperado"),
    [("padrao", ["sida"]), ("prev", ["previdenciario"]), ("dau", ["sida"])],
)
def test_expand_group_aceita_apelido_que_aponta_para_um_grupo_str(
    apelido: str, esperado: list[str]
) -> None:
    assert catalog.expand_group(apelido, _GROUPS_PGFN, _GROUP_ALIASES_PGFN) == esperado


def test_expand_group_apelido_str_para_destino_que_nao_e_grupo_devolve_vazio() -> None:
    assert catalog.expand_group("x", _GROUPS_PGFN, {"x": "inexistente"}) == []
    assert catalog.expand_group("sida", _GROUPS_PGFN, _GROUP_ALIASES_PGFN) == ["sida"]


# --- O DatasetEntry do registro segue como era --------------------------------


def test_o_dataset_entry_do_registro_continua_o_mesmo_e_é_outra_classe() -> None:
    assert registry.DatasetEntry is not catalog.DatasetEntry
    campos = [f.name for f in dataclasses.fields(registry.DatasetEntry)]
    assert campos == [
        "id",
        "base_id",
        "name",
        "url",
        "ext",
        "group",
        "source",
        "year",
        "quarter",
        "semester",
        "month",
        "slug",
        "fallback_urls",
        "remote_size",
        "remote_modified",
        "resource_key",
    ]
    entrada = registry.DatasetEntry("i", "b", "n", "u", "e", "g")
    assert entrada.source == ""
    assert registry.DatasetEntry.from_dict(entrada.to_dict()) == entrada
