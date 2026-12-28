"""Tipos e construtores de catálogo que os fetchers repetiam.

Cada fetcher de arquivos remotos descreve o que baixa com uma entrada por arquivo
(:class:`DatasetEntry`), agrupa as entradas (:class:`GroupInfo`) e as monta com
construtores de padrão repetido (:func:`static_dataset`, :func:`annual_datasets`,
:func:`monthly_datasets`). Este módulo é a versão única desses blocos.

``DatasetEntry`` é a base: o fetcher a estende por subclasse, para fixar o
``source`` e acrescentar os campos que só a fonte tem::

    @dataclass(frozen=True)
    class DatasetEntry(catalog.DatasetEntry):
        source: str = "pgfn"
        day: int | None = None

Os construtores montam a entrada que ``entry_cls`` pede (a base, por padrão).
Os campos que a subclasse acrescenta chegam por palavra-chave. O fetcher fixa a
própria classe uma vez, com ``functools.partial``::

    annual_datasets = partial(catalog.annual_datasets, entry_cls=DatasetEntry)

A ordem dos campos da base e o ``to_dict`` são os da cópia que os fetchers
mantinham, porque a ordem das chaves aparece no plano JSON do ``check``.

Não confundir com :class:`quantilica.core.registry.DatasetEntry`, que é a união
dos campos do registro e segue como estava.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Container, Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import Any, overload

__all__ = [
    "DatasetEntry",
    "GroupInfo",
    "annual_datasets",
    "expand_group",
    "monthly_datasets",
    "static_dataset",
]


@dataclass(frozen=True)
class DatasetEntry:
    """Um arquivo remoto a baixar (uma linha do plano de ``sync``).

    ``source`` é obrigatório: a subclasse do fetcher declara o valor padrão dela.
    """

    id: str
    base_id: str
    name: str
    url: str
    ext: str
    group: str
    source: str
    year: int | None = None
    quarter: int | None = None
    month: int | None = None
    slug: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Converte a entrada em dict."""
        return asdict(self)


@dataclass(frozen=True)
class GroupInfo[E: DatasetEntry]:
    """Um grupo lógico de entradas."""

    name: str
    entries: list[E]

    def to_dict(self) -> dict[str, Any]:
        """Converte o grupo em dict."""
        return {
            "name": self.name,
            "entries": [e.to_dict() for e in self.entries],
        }


@overload
def static_dataset(
    group: str,
    *,
    id: str,
    name: str,
    url: str,
    ext: str = ...,
) -> DatasetEntry: ...


@overload
def static_dataset[E: DatasetEntry](
    group: str,
    *,
    id: str,
    name: str,
    url: str,
    ext: str = ...,
    entry_cls: type[E],
    **fields: Any,
) -> E: ...


def static_dataset(
    group: str,
    *,
    id: str,
    name: str,
    url: str,
    ext: str = "csv",
    entry_cls: type[Any] = DatasetEntry,
    **fields: Any,
) -> Any:
    """Monta a entrada de um arquivo único (``base_id`` é o próprio ``id``)."""
    return entry_cls(
        id=id,
        base_id=id,
        name=name,
        url=url,
        ext=ext,
        group=group,
        **fields,
    )


@overload
def annual_datasets(
    group: str,
    *,
    base_id: str,
    name_template: str,
    url_template: str,
    start_year: int,
    end_year: int | None = ...,
    ext: str = ...,
) -> list[DatasetEntry]: ...


@overload
def annual_datasets[E: DatasetEntry](
    group: str,
    *,
    base_id: str,
    name_template: str,
    url_template: str,
    start_year: int,
    end_year: int | None = ...,
    ext: str = ...,
    entry_cls: type[E],
    **fields: Any,
) -> list[E]: ...


def annual_datasets(
    group: str,
    *,
    base_id: str,
    name_template: str,
    url_template: str,
    start_year: int,
    end_year: int | None = None,
    ext: str = "csv",
    entry_cls: type[Any] = DatasetEntry,
    **fields: Any,
) -> list[Any]:
    """Monta uma entrada por ano, de ``start_year`` a ``end_year`` (inclusive).

    O ``id`` é ``{base_id}_{ano}``. ``name_template`` e ``url_template`` recebem
    ``{year}``. Sem ``end_year``, vai até o ano corrente.
    """
    end = end_year or dt.date.today().year
    return [
        entry_cls(
            id=f"{base_id}_{y}",
            base_id=base_id,
            name=name_template.format(year=y),
            url=url_template.format(year=y),
            ext=ext,
            group=group,
            year=y,
            **fields,
        )
        for y in range(start_year, end + 1)
    ]


@overload
def monthly_datasets(
    group: str,
    *,
    base_id: str,
    name_template: str,
    url_template: str,
    start_year: int,
    end_year: int | None = ...,
    ext: str = ...,
) -> list[DatasetEntry]: ...


@overload
def monthly_datasets[E: DatasetEntry](
    group: str,
    *,
    base_id: str,
    name_template: str,
    url_template: str,
    start_year: int,
    end_year: int | None = ...,
    ext: str = ...,
    entry_cls: type[E],
    **fields: Any,
) -> list[E]: ...


def monthly_datasets(
    group: str,
    *,
    base_id: str,
    name_template: str,
    url_template: str,
    start_year: int,
    end_year: int | None = None,
    ext: str = "csv",
    entry_cls: type[Any] = DatasetEntry,
    **fields: Any,
) -> list[Any]:
    """Monta uma entrada por mês, de ``start_year`` a ``end_year`` (inclusive).

    O ``id`` é ``{base_id}_{ano}_{mes:02d}``. ``name_template`` recebe ``{year}`` e
    ``{month}`` (inteiro); ``url_template`` recebe ``{year}`` e ``{month}`` já com
    dois dígitos. Sem ``end_year``, vai até o ano corrente.
    """
    end = end_year or dt.date.today().year
    return [
        entry_cls(
            id=f"{base_id}_{y}_{m:02d}",
            base_id=base_id,
            name=name_template.format(year=y, month=m),
            url=url_template.format(year=y, month=f"{m:02d}"),
            ext=ext,
            group=group,
            year=y,
            month=m,
            **fields,
        )
        for y in range(start_year, end + 1)
        for m in range(1, 13)
    ]


def expand_group(
    key: str, groups: Container[str], aliases: Mapping[str, Sequence[str]]
) -> list[str]:
    """Expande um grupo ou apelido nos ids canônicos de grupo.

    Args:
        key: Id de grupo, apelido ou apelido de vários grupos.
        groups: Os ids canônicos de grupo do fetcher.
        aliases: Apelido -> lista de ids canônicos.

    Returns:
        ``[key]`` se for grupo; senão os destinos do apelido que são grupos, na
        ordem em que o apelido os declara.

    Raises:
        ValueError: Se ``key`` não for grupo nem apelido.
    """
    if key in groups:
        return [key]
    targets = aliases.get(key)
    if targets is None:
        raise ValueError(f"Grupo desconhecido: {key!r}")
    return [t for t in targets if t in groups]
