"""Etapas da verificação da pasta ``docs/`` de um fetcher.

Implementa :func:`quantilica.core.docs.check_fetcher_docs` (as regras estão no
docstring de :mod:`quantilica.core.docs`). Cada função confere um grupo de regras
de uma página e acrescenta os achados ao :class:`_Relatorio`, na ordem em que a
verificação os escreve. Depende de :mod:`quantilica.core.docs`, que só importa este
módulo dentro de ``check_fetcher_docs``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from quantilica.core.docs import (
    _NUMERIC_TYPE,
    FICHA_MARKER,
    REQUIRED_SECTIONS,
    VARIABLES_FIRST_COLUMN,
    ContratoColunas,
    DatasetDocHeader,
    DocFormatError,
    DocProblem,
    _conferir_contrato,
    _load_schema,
    _match_trimmed_names,
    _reservada,
    contratos_do_repositorio,
    ler_contratos,
    parse_dataset_page,
    parse_variables_table,
)
from quantilica.core.identifiers import check_dataset_id

__all__ = ["verificar_docs"]

_Registra = Callable[[str, str], None]


@dataclass
class _Relatorio:
    """Achados da verificação, na ordem em que aparecem."""

    source_id: str
    strict: bool
    problems: list[DocProblem] = field(default_factory=list)

    def err(self, path: str, msg: str) -> None:
        self.problems.append(DocProblem(path, msg))

    def warn(self, path: str, msg: str) -> None:
        self.problems.append(DocProblem(path, msg, "warning"))

    def new(self, path: str, msg: str) -> None:
        """Regra nova: aviso por padrão, erro com ``strict``."""
        (self.err if self.strict else self.warn)(path, msg)

    def id_check(self, path: str, dataset_id: str, collection: str | None) -> None:
        for p in check_dataset_id(
            dataset_id,
            source_id=self.source_id,
            collection=collection,
            strict=self.strict,
        ):
            self.new(path, f"identificador ({p.rule}): {p.subject}: {p.message}")


@dataclass
class _Contexto:
    """O que as etapas por dataset compartilham."""

    relatorio: _Relatorio
    datasets_dir: Path
    declared: list[str]
    pages: dict[str, Path]
    parsed: dict[str, tuple[DatasetDocHeader, list[str]]]
    contratos: Mapping[str, ContratoColunas]


@dataclass
class _Pagina:
    """Uma página de dataset lida, com os caminhos relativos para as mensagens."""

    dataset: str
    page: Path
    rel: str
    header: DatasetDocHeader
    titles: list[str]
    text: str
    schema_path: Path
    rel_schema: str
    declarado: bool


def verificar_docs(
    docs_dir: Path | str,
    datasets: Iterable[str],
    source_id: str,
    *,
    strict: bool,
    contratos: Mapping[str, ContratoColunas] | str | Path | None,
) -> list[DocProblem]:
    """Corpo de :func:`quantilica.core.docs.check_fetcher_docs`."""
    docs_dir = Path(docs_dir)
    relatorio = _Relatorio(source_id, strict)
    mapa_contratos = _carregar_contratos(relatorio, docs_dir, contratos)

    if not (docs_dir / "README.md").is_file():
        relatorio.err("docs/README.md", "página da fonte ausente")

    datasets_dir = docs_dir / "datasets"
    declared = sorted(set(datasets))
    pages = (
        {p.stem: p for p in datasets_dir.glob("*.md")} if datasets_dir.is_dir() else {}
    )
    _checar_declarados(relatorio, declared, pages, mapa_contratos)
    parsed, to_check = _separar_paginas(relatorio, declared, pages)
    ctx = _Contexto(relatorio, datasets_dir, declared, pages, parsed, mapa_contratos)
    for dataset in to_check:
        _checar_dataset(ctx, dataset)
    _checar_esquemas_orfaos(relatorio, datasets_dir, pages)
    return relatorio.problems


def _carregar_contratos(
    relatorio: _Relatorio,
    docs_dir: Path,
    contratos: Mapping[str, ContratoColunas] | str | Path | None,
) -> Mapping[str, ContratoColunas]:
    mapa_contratos: Mapping[str, ContratoColunas] = {}
    try:
        if contratos is None:
            mapa_contratos = contratos_do_repositorio(docs_dir.parent)
        elif isinstance(contratos, Mapping):
            mapa_contratos = contratos
        else:
            mapa_contratos = ler_contratos(contratos)
    except (DocFormatError, ValueError) as exc:
        relatorio.err("contratos", f"contrato de colunas inválido: {exc}")
    return mapa_contratos


def _checar_declarados(
    relatorio: _Relatorio,
    declared: list[str],
    pages: dict[str, Path],
    mapa_contratos: Mapping[str, ContratoColunas],
) -> None:
    """Dataset declarado sem página e contrato sem página."""
    for dataset in declared:
        if dataset not in pages:
            relatorio.err(f"docs/datasets/{dataset}.md", "dataset declarado sem página")
            relatorio.id_check(f"docs/datasets/{dataset}.md", dataset, None)
    for dataset in sorted(mapa_contratos):
        if dataset not in pages and dataset not in declared:
            relatorio.err(
                f"docs/datasets/{dataset}.md",
                "contrato de colunas sem página do dataset",
            )


def _separar_paginas(
    relatorio: _Relatorio, declared: list[str], pages: dict[str, Path]
) -> tuple[dict[str, tuple[DatasetDocHeader, list[str]]], list[str]]:
    """Páginas lidas uma vez e a lista das que serão verificadas.

    Página fora da declaração só é aceita se for ``catalogado`` (conhecido e não
    coletado) ou ``so-bruto`` (coletado, fora do lake por definição: o conversor só
    declara o que grava).
    """
    parsed: dict[str, tuple[DatasetDocHeader, list[str]]] = {}
    to_check: list[str] = []
    for stem in sorted(pages):
        if stem in declared:
            to_check.append(stem)
            continue
        try:
            header_, titles_ = parse_dataset_page(pages[stem])
        except DocFormatError:
            relatorio.err(
                f"docs/datasets/{stem}.md", "página sem dataset correspondente"
            )
            continue
        if header_.catalogado or header_.so_bruto:
            parsed[stem] = (header_, titles_)
            to_check.append(stem)
        else:
            relatorio.err(
                f"docs/datasets/{stem}.md", "página sem dataset correspondente"
            )
    return parsed, to_check


def _checar_dataset(ctx: _Contexto, dataset: str) -> None:
    pagina = _abrir_pagina(ctx, dataset)
    if pagina is None:
        return
    relatorio = ctx.relatorio
    header = pagina.header
    _checar_estrutura(relatorio, pagina)
    if header.catalogado:
        _checar_catalogado(relatorio, pagina)
        return
    if header.so_bruto:
        _checar_so_bruto(relatorio, pagina)
        return
    # Só sobram ``convertido`` e ``parcial``: ``parse_dataset_page`` recusa
    # qualquer outro ``lake.estado``.
    if header.parcial and not header.lake_falta:
        relatorio.new(
            pagina.rel, "estado parcial sem lake.falta (o que falta converter)"
        )
    _checar_lake(ctx, pagina)


def _abrir_pagina(ctx: _Contexto, dataset: str) -> _Pagina | None:
    """Lê a página; ``None`` se o cabeçalho é recusado (motivos já registrados)."""
    page = ctx.pages[dataset]
    rel = f"docs/datasets/{page.name}"
    if dataset in ctx.parsed:
        header, titles = ctx.parsed[dataset]
    else:
        try:
            header, titles = parse_dataset_page(page)
        except DocFormatError as exc:
            for message in exc.problems:
                ctx.relatorio.err(rel, message)
            ctx.relatorio.id_check(rel, dataset, None)
            return None
    schema_path = ctx.datasets_dir / f"{dataset}.schema.json"
    return _Pagina(
        dataset=dataset,
        page=page,
        rel=rel,
        header=header,
        titles=titles,
        text=page.read_text(encoding="utf-8"),
        schema_path=schema_path,
        rel_schema=f"docs/datasets/{schema_path.name}",
        declarado=dataset in ctx.declared,
    )


def _checar_estrutura(relatorio: _Relatorio, pagina: _Pagina) -> None:
    """``id``, ``fonte``, identificador, seções e marcador da ficha."""
    rel, header, titles = pagina.rel, pagina.header, pagina.titles
    if header.id != pagina.dataset:
        relatorio.err(
            rel, f"id {header.id!r} diferente do nome do arquivo {pagina.dataset!r}"
        )
    if header.fonte != relatorio.source_id:
        relatorio.err(
            rel, f"fonte {header.fonte!r} diferente da fonte {relatorio.source_id!r}"
        )
    relatorio.id_check(rel, pagina.dataset, header.colecao)

    missing = [s for s in REQUIRED_SECTIONS if s not in titles]
    if missing:
        relatorio.err(rel, "seções ausentes: " + ", ".join(missing))
    else:
        order = [t for t in titles if t in REQUIRED_SECTIONS]
        if order != list(REQUIRED_SECTIONS):
            relatorio.err(
                rel,
                "seções fora de ordem: esperado "
                + " > ".join(REQUIRED_SECTIONS)
                + "; encontrado "
                + " > ".join(order),
            )
    if FICHA_MARKER not in pagina.text:
        relatorio.err(rel, f"marcador {FICHA_MARKER} ausente")


def _checar_catalogado(relatorio: _Relatorio, pagina: _Pagina) -> None:
    if pagina.declarado:
        relatorio.new(
            pagina.rel,
            "dataset catalogado declarado pelo conversor; "
            "catalogado é conhecido e não coletado",
        )
    if pagina.schema_path.is_file():
        relatorio.new(
            pagina.rel_schema, "dataset catalogado não pode ter esquema de referência"
        )


def _checar_so_bruto(relatorio: _Relatorio, pagina: _Pagina) -> None:
    if pagina.declarado:
        relatorio.new(
            pagina.rel,
            "dataset so-bruto declarado pelo conversor; o conversor declara "
            "só o que grava no lake",
        )
    if pagina.schema_path.is_file():
        relatorio.new(
            pagina.rel_schema, "dataset so-bruto não tem esquema de referência"
        )


def _checar_lake(ctx: _Contexto, pagina: _Pagina) -> None:
    """Esquema, partições, dicionário, contrato e unidades de um dataset no lake."""
    relatorio, header = ctx.relatorio, pagina.header
    # ``parcial`` tem as mesmas verificações de ``convertido``, mas como
    # regra nova: aviso por padrão, erro com ``strict``.
    chk = relatorio.err if header.convertido else relatorio.new

    if not pagina.schema_path.is_file():
        chk(
            pagina.rel_schema, f"dataset {header.lake_estado} sem esquema de referência"
        )
        return
    schema, bad = _load_schema(pagina.schema_path)
    if schema is None:
        chk(pagina.rel_schema, bad or "esquema inválido")
        return

    if list(header.lake_particoes) != list(schema["particoes"]):
        chk(
            pagina.rel,
            f"partições do cabeçalho {header.lake_particoes} diferentes das do "
            f"esquema {schema['particoes']}",
        )
    schema_cols = [str(c["nome"]) for c in schema["colunas"]]
    if header.lake_colunas is not None and header.lake_colunas != len(schema_cols):
        relatorio.warn(
            pagina.rel,
            f"lake.colunas={header.lake_colunas}, mas o esquema tem "
            f"{len(schema_cols)} colunas",
        )

    contrato = ctx.contratos.get(pagina.dataset)
    _checar_dicionario(relatorio, pagina, schema, chk, contrato is not None)
    if contrato is not None:
        parts_contrato = set(schema["particoes"]) | set(header.lake_particoes)
        for message in _conferir_contrato(
            pagina.rel_schema, contrato, schema, parts_contrato, pagina.text
        ):
            relatorio.err(pagina.rel, message)
    _checar_unidades(relatorio, pagina, schema)


def _checar_dicionario(
    relatorio: _Relatorio,
    pagina: _Pagina,
    schema: dict[str, Any],
    chk: _Registra,
    com_contrato: bool,
) -> None:
    """A tabela ``Variáveis`` cobre exatamente as colunas do esquema."""
    rel, header = pagina.rel, pagina.header
    schema_cols = [str(c["nome"]) for c in schema["colunas"]]
    reservadas = {c for c in schema_cols if _reservada(c)} if com_contrato else set()

    documented = parse_variables_table(pagina.text)
    if documented is None:
        if "Variáveis" in pagina.titles:
            chk(
                rel,
                f"seção Variáveis sem tabela cuja primeira coluna é "
                f"'{VARIABLES_FIRST_COLUMN}'",
            )
        return
    parts = set(schema["particoes"]) | set(header.lake_particoes)
    expected = [c for c in schema_cols if c not in parts and c not in reservadas]
    documented, trimmed = _match_trimmed_names(documented, schema_cols)
    for written, exact in trimmed:
        relatorio.warn(
            rel,
            f"variável {written!r} difere do nome exato da coluna no lake, "
            f"{exact!r}, só pelos espaços das pontas; escreva `{exact}` "
            "(entre crases, sem espaço a mais ou a menos) na tabela de "
            "variáveis",
        )
    absent = [c for c in expected if c not in documented]
    extra = [c for c in documented if c not in schema_cols and c not in parts]
    if absent:
        chk(rel, "colunas do esquema fora do dicionário: " + ", ".join(absent))
    if extra:
        chk(
            rel,
            "variáveis do dicionário que não estão no esquema: " + ", ".join(extra),
        )


def _checar_unidades(
    relatorio: _Relatorio, pagina: _Pagina, schema: dict[str, Any]
) -> None:
    """``unidades_de_medida`` menciona as colunas numéricas que não são chave."""
    header = pagina.header
    keys = set(header.lake_chave) | set(schema["particoes"])
    numeric = [
        str(c["nome"])
        for c in schema["colunas"]
        if str(c["nome"]) not in keys
        and any(_NUMERIC_TYPE.match(str(t)) for t in c.get("tipos", []))
    ]
    measured = header.unidades_de_medida or {}
    unmeasured = [c for c in numeric if c not in measured]
    if unmeasured:
        relatorio.warn(
            pagina.rel,
            "unidades_de_medida não cobre colunas numéricas: " + ", ".join(unmeasured),
        )


def _checar_esquemas_orfaos(
    relatorio: _Relatorio, datasets_dir: Path, pages: dict[str, Path]
) -> None:
    if not datasets_dir.is_dir():
        return
    for schema_file in sorted(datasets_dir.glob("*.schema.json")):
        stem = schema_file.name.removesuffix(".schema.json")
        if stem not in pages:
            relatorio.new(
                f"docs/datasets/{schema_file.name}",
                "esquema de referência sem página correspondente",
            )
