"""Perfil de colunas de um dataset do lake, calculado dos rodapés Parquet.

O lake guarda um dataset em ``<lake_dir>/<fonte>/<dataset>/`` com partições Hive
``ano=AAAA/mes=MM/``. :func:`profile_from_lake` lê **apenas os rodapés** dos
arquivos (``pyarrow.parquet.ParquetFile(...).metadata``; sem varrer dados) e
devolve, por período, o total de linhas e a contagem de nulos de cada coluna.
:func:`derivar_eras` resume esse perfil em eras de esquema.

Dependência: ``pyarrow`` (extra ``docs``: ``pip install "quantilica-core[docs]"``),
importado só quando usado.

Regras de cálculo
-----------------

- **Período** vem do caminho Hive, nunca do rodapé: ``ano=2005/mes=08`` vira
  ``"2005-08"`` (granularidade ``"mensal"``); só ``ano=2005`` vira ``"2005"``
  (``"anual"``); ``competencia=200508`` (sem ``ano=``) também vira
  ``"2005-08"``. ``periodo=2014`` (ano puro, sem ``ano=`` nem ``competencia=``) vale
  como ``ano=2014``; qualquer outro valor de ``periodo=`` (por exemplo o balde
  acumulado ``periodo=ate-2017``) não é um ano: o dataset fica sem perfil, com
  ``ValueError`` (não ``DatasetSemPeriodoError``), em vez de mentir sobre a
  cobertura. Cinco granularidades
  (:data:`GRANULARIDADES`): ``anual``
  (``AAAA``), ``semestral`` (``ano=`` + ``semestre=1-2``, ``AAAA-S1``),
  ``trimestral`` (``ano=`` + ``trimestre=1-4``, ``AAAA-T1``), ``mensal``
  (``AAAA-MM``) e ``diaria`` (``ano=`` + ``mes=`` + ``dia=``, ``AAAA-MM-DD``);
  ver :func:`period_from_path`. ``mes=8`` e ``mes=08`` são o mesmo mês.
  ``mes=0`` é o marcador de arquivo anual (``ano=2019/mes=0`` vale ``ano=2019``):
  num dataset que tem ``mes=0`` em algum ano, os anos com ``mes=1..12`` entram
  como anuais também, com as linhas e os nulos dos meses somados no ano, e o
  perfil inteiro é ``"anual"``. O mesmo ano com ``mes=0`` e também ``mes=1..12``
  (ou ``ano=AAAA/`` sem ``mes``) é sobreposição e levanta ``ValueError``: somar
  os dois contaria as linhas duas vezes. Sem nenhum ``mes=0``, o dataset tem uma
  granularidade só: misturar arquivos de granularidades diferentes (por exemplo
  com e sem ``mes``) levanta ``ValueError``. Dataset cujos arquivos
  não têm ``ano=`` (nem ``competencia=``) levanta uma vez só
  :class:`DatasetSemPeriodoError` (um ``ValueError``), em vez de acusar arquivo
  por arquivo.
  Subpartições além de ``ano``/``mes`` (por exemplo ``uf=SP``) não definem
  período: os arquivos do mesmo período são somados.
- **Mês vindo do membro**: um Parquet agrupado em ``ano=AAAA/`` (sem ``mes=`` no
  caminho) cujos membros do rodapé ``quantilica.members`` trazem todos a coluna
  de membro ``mes`` (``{"mes": "05"}``) é uma fonte mensal: o perfil passa a
  ``"mensal"`` com um período ``AAAA-MM`` por mês. Tudo é exato e vem só do
  rodapé: ``linhas`` do mês é a soma de ``rows`` dos membros dele, e os nulos de
  cada coluna são a soma de ``null_counts[coluna]`` dos membros que a trazem (a
  estatística que ``LakeWriter.write_group(member_stats=True)`` grava), mais as
  ``rows`` dos membros do mês que não a trazem (no arquivo, as linhas deles são
  nulas nela, como num mês com vários arquivos). Uma coluna que
  nenhum membro do mês traz em ``null_counts`` fica ``None`` naquele mês (a
  coluna não existia ali), como num lake ``ano=/mes=``. Meses cuja soma de
  ``rows`` é 0 são descartados (membros vazios não esticam a cobertura). Membro
  sem ``null_counts`` nesse caminho levanta ``ValueError``: o arquivo precisa ser
  regravado com a estatística; não há aproximação. Membros sem ``mes`` (ou
  arquivo sem membros) seguem ``"anual"``; ``mes`` só em parte dos membros, fora
  de 1-12 ou linhas que não somam o ``num_rows`` do arquivo levantam
  ``ValueError``. Misturar esse tipo de arquivo com arquivos ``ano=/mes=`` (ou com
  anuais) no mesmo dataset é granularidade mista (``ValueError``). Só o ``mes`` é
  lido do membro; nenhuma outra coluna de membro define período.
- **Período do membro** (campo ``period``): o mês também pode vir de um campo da
  entrada do membro, sem coluna no Parquet. A entrada de ``quantilica.members``
  traz ``"period": "AAAA-MM"`` (``GroupMember(period=...)`` do
  ``quantilica-analytics``) e o rodapé traz ``quantilica.member_period`` com a
  versão do formato (``1``). Vale como o ``mes`` de membro, com as mesmas regras e
  a mesma exatidão (linhas e ``null_counts`` por membro), e serve a datasets cujo
  Parquet tem a competência como coluna de dados (``competencia``, ``date``) e
  não tem a coluna ``mes``. O ano do ``period`` tem de ser o do ``ano=`` do
  caminho; ``period`` e ``mes`` na mesma entrada têm de concordar; formato
  diferente de ``AAAA-MM`` ou mês fora de 1-12 levanta ``ValueError``. Arquivos
  antigos, só com ``mes`` (ou sem nenhum dos dois), seguem lidos como antes. Um
  rodapé com versão de ``quantilica.member_period`` maior que a conhecida levanta
  ``ValueError`` (atualize o ``quantilica-core``), em vez de devolver um perfil
  anual enganoso. A recusa existe só em leitor que já conhece a chave
  (``quantilica.member_period``): um ``quantilica-core`` anterior a esta versão
  ignora a chave e o campo ``period`` e lê o grupo como perfil anual, sem erro nem
  aviso. Quem grava ``period`` (``quantilica-analytics``) precisa subir o piso do
  ``quantilica-core`` para a versão que traz a leitura do ``period``.
- ``linhas[i]`` é a soma de ``num_rows`` de todos os arquivos do período ``i``;
  ``nulos[i]`` de cada coluna é a soma dos ``null_count`` de todos os grupos de
  linhas de todos os arquivos do período.
- **Nulo do Parquet**: só ``null`` conta. Texto vazio (``""``) não é nulo. No
  lake o conversor grava nulo, não texto vazio (conferido nas amostras do
  ``sih-rd`` e do ``cnes-st``); para outras fontes, confira antes de interpretar
  o preenchimento.
- ``nulos[i] is None`` significa que a coluna **não existe** no período ``i``
  (evolução do esquema), diferente de ``0`` (existe e está toda preenchida).
  Se um período tem vários arquivos e a coluna falta em alguns, ela existe no
  período e os arquivos sem ela contam todas as suas linhas como nulas.
- **Colunas excluídas** do documento (:data:`EXCLUDED_COLUMNS`): as de partição
  ``ano``, ``mes``, as colunas físicas ``uf`` e ``_origem``, qualquer chave
  ``chave=valor`` que apareça nos caminhos e as colunas que os rodapés declaram
  em ``quantilica.member_columns``.
- **Fallback**: se o rodapé não traz ``null_count`` (arquivo escrito sem
  estatísticas) ou a coluna é aninhada (struct, lista, mapa), a contagem lê essa
  coluna do arquivo. Nos arquivos do lake isso não ocorre.
- Ignora arquivos e diretórios que começam com ``_`` e temporários (``.tmp`` no
  nome), como :func:`quantilica.core.docs.schema_from_lake`.

Formato do documento ``perfil`` (``LakeProfile.perfil``, versão 1)::

    {
      "versao": 1,
      "granularidade": "mensal",
      "periodos": ["1992-01", "1992-02"],
      "linhas": [3008, 3011],
      "colunas": {
        "n_aih": {"nulos": [0, 0]},
        "dt_inter": {"nulos": [null, 17]}
      }
    }

``periodos`` está em ordem crescente (texto ordenável). O preenchimento de uma
coluna no período ``i`` é ``1 - nulos[i] / linhas[i]``. Mudou o formato: sobe
``versao`` e os perfis são regerados do lake.

Hash: ``perfil_sha256`` é o SHA-256 (hex) do JSON canônico do documento
(:func:`canonical_json`: chaves ordenadas, sem espaços, UTF-8, ``ensure_ascii``
desligado). O servidor pode recalculá-lo com :func:`perfil_sha256`.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, TypedDict

from .files_extract import _STAGING_PREFIX

__all__ = [
    "EXCLUDED_COLUMNS",
    "GRANULARIDADES",
    "MEMBER_PERIOD_FIELD",
    "MEMBER_PERIOD_VERSION",
    "META_MEMBER_PERIOD",
    "DatasetSemPeriodoError",
    "PROFILE_VERSION",
    "LakeProfile",
    "ProfileColumn",
    "canonical_json",
    "derivar_eras",
    "perfil_sha256",
    "period_from_path",
    "profile_from_lake",
]

PROFILE_VERSION = 1
EXCLUDED_COLUMNS = ("ano", "mes", "uf", "_origem")

_HIVE_PART = re.compile(r"([^=/]+)=(.*)\Z", re.DOTALL)  # o \n final fica no valor
_COMPETENCIA = re.compile(r"([0-9]{4})([0-9]{2})")
_INTEIRO = re.compile(r"[0-9]+")
_ANO_PURO = re.compile(r"[0-9]{4}")
_SUBPERIOD_KEYS = ("semestre", "trimestre", "mes", "dia")
GRANULARIDADES = ("anual", "semestral", "trimestral", "mensal", "diaria")
META_MEMBER_COLUMNS = "quantilica.member_columns"
META_MEMBERS = "quantilica.members"
META_MEMBER_PERIOD = "quantilica.member_period"
MEMBER_PERIOD_VERSION = 1
MEMBER_PERIOD_FIELD = "period"
_PERIODO_MEMBRO = re.compile(r"([0-9]{4})-([0-9]{2})")
_MENSAL_POR_MEMBRO = "mensal por membro"


class DatasetSemPeriodoError(ValueError):
    """Nenhum arquivo do dataset tem a partição ``ano=``: não há período.

    Vale também sem ``periodo=AAAA`` nem ``competencia=``. Um ``periodo=`` que
    não é ano (``periodo=ate-2017``) levanta ``ValueError`` simples, não esta
    subclasse.

    Subclasse de ``ValueError``: quem já capturava o erro antigo ("arquivo sem
    partição ano=") segue funcionando. O erro agora é do dataset, não de um
    arquivo.
    """


class ProfileColumn(TypedDict):
    """Uma coluna da união do dataset (``LakeProfile.colunas``).

    ``dtype_arrow``: tipo Arrow (``str(pyarrow.DataType)``) no último período em
    que a coluna existe. ``periodo_inicio``/``periodo_fim``: primeiro e último
    período em que ela existe (mesmo formato de ``periodos``).
    """

    nome: str
    dtype_arrow: str
    periodo_inicio: str
    periodo_fim: str


@dataclass(frozen=True)
class LakeProfile:
    """Resultado de :func:`profile_from_lake`.

    - ``perfil``: o documento descrito no docstring do módulo.
    - ``colunas``: a união das colunas de todos os períodos, na ordem da primeira
      aparição (períodos crescentes; dentro do arquivo, ordem do esquema).
    - ``perfil_sha256``: hash do JSON canônico de ``perfil``.
    """

    perfil: dict[str, Any]
    colunas: list[ProfileColumn]
    perfil_sha256: str


def canonical_json(perfil: Mapping[str, Any]) -> str:
    """JSON canônico: chaves ordenadas, sem espaços, sem escape de não-ASCII."""
    return json.dumps(perfil, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def perfil_sha256(perfil: Mapping[str, Any]) -> str:
    """SHA-256 (hex) do JSON canônico do documento de perfil."""
    return hashlib.sha256(canonical_json(perfil).encode("utf-8")).hexdigest()


def _is_mes_zero(keys: Mapping[str, str]) -> bool:
    """``mes=0`` (ou ``mes=00``): o marcador de arquivo anual."""
    valor = keys.get("mes")
    return (
        valor is not None and _INTEIRO.fullmatch(valor) is not None and int(valor) == 0
    )


def _int_key(keys: Mapping[str, str], name: str, rel: Path | str) -> int:
    """Valor inteiro de uma chave Hive: só dígitos ASCII (nada de ``+3``, ``1_1``)."""
    valor = keys[name]
    if not _INTEIRO.fullmatch(valor):
        raise ValueError(f"partição {name}= inválida em {rel}")
    return int(valor)


def _hive_keys(rel: Path | str) -> dict[str, str]:
    """Chaves ``chave=valor`` dos diretórios de um caminho (vale a primeira)."""
    keys: dict[str, str] = {}
    for part in Path(rel).parts[:-1]:
        m = _HIVE_PART.match(part)
        if m and m.group(1) not in keys:
            keys[m.group(1)] = m.group(2)
    return keys


def period_from_path(rel: Path | str) -> tuple[str, str] | None:
    """Período de um caminho relativo ao dataset, ou ``None`` se não há período.

    Devolve ``(periodo, granularidade)`` conforme as partições do caminho:

    - ``ano=`` (ou ``periodo=AAAA``, ano puro com quatro dígitos): ``AAAA``,
      ``anual``;
    - ``ano=`` + ``mes=0``: ``AAAA``, ``anual`` (``mes=0`` é o marcador de
      arquivo anual);
    - ``ano=`` + ``semestre=`` (1-2): ``AAAA-S1``, ``semestral``;
    - ``ano=`` + ``trimestre=`` (1-4): ``AAAA-T1``, ``trimestral``;
    - ``ano=`` + ``mes=`` (1-12) ou ``competencia=AAAAMM``: ``AAAA-MM``, ``mensal``;
    - ``ano=`` + ``mes=`` + ``dia=``: ``AAAA-MM-DD``, ``diaria``.

    ``periodo=`` só vale sem ``ano=`` e sem ``competencia=`` no caminho (com um
    dos dois vale ele, e ``periodo=`` é ignorado); fora disso, um valor que não
    é um ano de quatro dígitos (``periodo=ate-2017``) levanta ``ValueError``
    ("não é um ano AAAA"). ``competencia=`` só vale sem
    ``ano=`` e sem ``semestre=``/``trimestre=``/``dia=`` (``ValueError``); os
    inteiros são só dígitos ASCII. Com ``ano=`` e ``competencia=`` no mesmo
    caminho vale o ``ano=``. Valores inválidos (fora da
    faixa, ``dia`` inexistente no mês, não numéricos), ``dia=`` sem ``mes=`` e
    combinações ambíguas (por exemplo ``semestre=`` com ``trimestre=``)
    levantam ``ValueError``. Dentro de cada granularidade a ordem lexicográfica do
    período é a cronológica.
    """
    keys = _hive_keys(rel)
    if "ano" not in keys and "competencia" not in keys and "periodo" in keys:
        if not _ANO_PURO.fullmatch(keys["periodo"]):
            raise ValueError(
                f"partição periodo={keys['periodo']!r} não é um ano AAAA (em {rel})"
            )
        keys["ano"] = keys["periodo"]
    if "ano" not in keys:
        if "competencia" not in keys:
            return None
        extra = sorted(k for k in ("semestre", "trimestre", "dia") if k in keys)
        if extra:
            raise ValueError(
                f"partições de período incompatíveis em {rel}: competencia, "
                f"{', '.join(extra)}"
            )
        m = _COMPETENCIA.fullmatch(keys["competencia"])
        if m is None or not 1 <= int(m.group(2)) <= 12:
            raise ValueError(f"competencia inválida em {rel}")
        return f"{int(m.group(1)):04d}-{int(m.group(2)):02d}", "mensal"
    ano = _int_key(keys, "ano", rel)
    if not 0 <= ano <= 9999:
        raise ValueError(f"ano fora de 0-9999 em {rel}")
    sub = {k for k in _SUBPERIOD_KEYS if k in keys}
    if not sub:
        return f"{ano:04d}", "anual"
    if sub == {"mes"} and _is_mes_zero(keys):
        return f"{ano:04d}", "anual"
    if sub == {"semestre"}:
        semestre = _int_key(keys, "semestre", rel)
        if not 1 <= semestre <= 2:
            raise ValueError(f"semestre fora de 1-2 em {rel}")
        return f"{ano:04d}-S{semestre}", "semestral"
    if sub == {"trimestre"}:
        trimestre = _int_key(keys, "trimestre", rel)
        if not 1 <= trimestre <= 4:
            raise ValueError(f"trimestre fora de 1-4 em {rel}")
        return f"{ano:04d}-T{trimestre}", "trimestral"
    if "mes" in sub and sub <= {"mes", "dia"}:
        mes = _int_key(keys, "mes", rel)
        if not 1 <= mes <= 12:
            raise ValueError(f"mes fora de 1-12 em {rel}")
        if "dia" not in sub:
            return f"{ano:04d}-{mes:02d}", "mensal"
        dia = _int_key(keys, "dia", rel)
        try:
            date(ano, mes, dia)
        except ValueError as exc:
            raise ValueError(f"dia inexistente em {rel}") from exc
        return f"{ano:04d}-{mes:02d}-{dia:02d}", "diaria"
    raise ValueError(
        f"partições de período incompatíveis em {rel}: {', '.join(sorted(sub))}"
    )


def lake_parquet_files(base: Path) -> list[Path]:
    """Parquets de um dataset, ordenados por caminho, sem ``_*``, ``.tmp`` nem sobra
    de extração interrompida."""

    def ignored(rel: Path) -> bool:
        return any(
            p.startswith(("_", _STAGING_PREFIX)) or ".tmp" in p.lower()
            for p in rel.parts
        )

    return sorted(
        p
        for p in base.rglob("*.parquet")
        if p.is_file() and not ignored(p.relative_to(base))
    )


def import_pyarrow_parquet(who: str) -> Any:
    try:
        import pyarrow.parquet as pq
    except ImportError as exc:  # pragma: no cover - depende do ambiente
        raise ImportError(
            f'{who} requer o pyarrow. Instale com: uv add "quantilica-core[docs]"'
        ) from exc
    return pq


_ColStats = dict[str, tuple[str, int]]


def _leaf_index(meta: Any) -> dict[str, int]:
    if meta.num_row_groups == 0:
        return {}
    return {
        meta.row_group(0).column(j).path_in_schema: j for j in range(meta.num_columns)
    }


def _null_count(pf: Any, leaf: dict[str, int], field: Any, groups: range) -> int:
    """Nulos de uma coluna nos grupos ``groups``: pelo rodapé, ou lendo a coluna."""
    import pyarrow as pa

    name = field.name
    meta = pf.metadata
    if meta.num_row_groups == 0 or not groups:
        return 0
    if not pa.types.is_nested(field.type) and name in leaf:  # aninhada: várias folhas
        total = 0
        for g in groups:
            stats = meta.row_group(g).column(leaf[name]).statistics
            if stats is None or not stats.has_null_count:
                break
            total += stats.null_count
        else:
            return total
    return sum(
        pf.read_row_group(g, columns=[name]).column(0).null_count for g in groups
    )


@dataclass
class _FileStats:
    """O que o rodapé de um arquivo diz.

    ``cols``: ``{coluna: (tipo_arrow, nulos)}`` do arquivo inteiro. ``monthly``:
    só em arquivo agrupado cujos membros têm ``mes``: ``{AAAA-MM: (linhas,
    {coluna: (tipo_arrow, nulos)})}``; então ``cols`` fica vazio.
    """

    rows: int
    cols: _ColStats
    member_columns: list[str]
    monthly: dict[str, tuple[int, _ColStats]] | None = None


def _file_stats(pq: Any, file: Path, ano: str | None = None) -> _FileStats:
    """Estatísticas de um arquivo, pelo rodapé.

    Só lê dados quando a coluna é aninhada ou o arquivo foi escrito sem
    estatísticas (o caminho mensal por membro nunca lê dados). Com ``ano`` (o
    arquivo está em ``ano=AAAA/`` sem ``mes=``) e membros que trazem ``mes``,
    devolve as estatísticas por mês (``monthly``).
    """
    pf = pq.ParquetFile(file)
    try:
        meta = pf.metadata
        leaf = _leaf_index(meta)
        kv = meta.metadata or {}
        raw = kv.get(META_MEMBER_COLUMNS.encode(), b"[]")
        members = _member_columns(raw.decode(errors="replace"))
        if ano is not None:
            _check_member_period_version(kv.get(META_MEMBER_PERIOD.encode()), file)
            months = _member_months(
                _members_entries(kv.get(META_MEMBERS.encode())),
                meta.num_rows,
                file,
                ano,
            )
            if months is not None:
                monthly = _monthly_stats(pf, months, ano)
                return _FileStats(meta.num_rows, {}, members, monthly)
        everything = range(meta.num_row_groups)
        out: _ColStats = {
            f.name: (str(f.type), _null_count(pf, leaf, f, everything))
            for f in pf.schema_arrow
        }
        return _FileStats(meta.num_rows, out, members)
    finally:
        pf.close()


def _member_columns(raw: str) -> list[str]:
    """Colunas de membro de ``quantilica.member_columns`` (``[]`` se ilegível)."""
    try:
        names = json.loads(raw)
    except ValueError:
        return []
    return [n for n in names if isinstance(n, str)] if isinstance(names, list) else []


def _members_entries(raw: bytes | None) -> list[Mapping[str, Any]]:
    """Entradas de ``quantilica.members`` (``[]`` se ausente ou ilegível)."""
    if raw is None:
        return []
    try:
        members = json.loads(raw.decode(errors="replace"))
    except ValueError:
        return []
    if not isinstance(members, dict):
        return []
    return [e for e in members.values() if isinstance(e, dict)]


def _check_member_period_version(raw: bytes | None, file: Path) -> None:
    """Recusa o rodapé ``quantilica.member_period`` de versão que não se conhece."""
    if raw is None:
        return
    texto = raw.decode(errors="replace")
    if not _INTEIRO.fullmatch(texto) or int(texto) > MEMBER_PERIOD_VERSION:
        raise ValueError(
            f"{file} declara {META_MEMBER_PERIOD}={texto!r}, versão que este "
            f"quantilica-core ({MEMBER_PERIOD_VERSION}) não conhece: atualize o "
            "pacote"
        )


def _entry_month(entry: Mapping[str, Any], ano: str, file: Path) -> int | None:
    """Mês (1-12) de uma entrada de membro, ou ``None`` sem ``mes`` nem ``period``.

    ``mes`` é a coluna de membro; ``period`` (``AAAA-MM``) é o campo de período do
    membro. O ``period`` tem de ser do ano ``ano`` do caminho e, havendo os dois,
    concordar com o ``mes``.
    """
    mes_raw = entry.get("mes")
    period_raw = entry.get(MEMBER_PERIOD_FIELD)
    mes = None
    if mes_raw is not None:
        mes = _month_number(mes_raw)
        if mes is None:
            raise ValueError(f"mes de membro inválido em {file}: {mes_raw!r}")
    if period_raw is None:
        return mes
    achado = (
        _PERIODO_MEMBRO.fullmatch(period_raw) if isinstance(period_raw, str) else None
    )
    if achado is None or not 1 <= int(achado.group(2)) <= 12:
        raise ValueError(
            f"period de membro inválido em {file}: {period_raw!r} (esperado AAAA-MM)"
        )
    if int(achado.group(1)) != int(ano):
        raise ValueError(
            f"period de membro {period_raw!r} em {file} não é do ano {ano} da partição"
        )
    mes_period = int(achado.group(2))
    if mes is not None and mes != mes_period:
        raise ValueError(
            f"membro de {file} com mes {mes_raw!r} e period {period_raw!r} discordantes"
        )
    return mes_period


def _member_months(
    entries: list[Mapping[str, Any]], num_rows: int, file: Path, ano: str
) -> dict[int, list[Mapping[str, Any]]] | None:
    """Membros por mês (``{1..12: [entradas]}``), ou ``None`` sem mês nos membros.

    O mês vem de ``mes`` ou de ``period`` (ver :func:`_entry_month`). ``None``
    quando não há membros ou nenhum tem mês. Mês em só parte dos membros,
    inválido, ``rows`` inválido, soma diferente do ``num_rows`` do arquivo ou
    membro sem ``null_counts`` levantam ``ValueError``.
    """
    dated = [(e, _entry_month(e, ano, file)) for e in entries]
    with_mes = [(e, m) for e, m in dated if m is not None]
    if not with_mes:
        return None
    if len(with_mes) != len(entries):
        raise ValueError(
            f"membros sem mes nem period em {file} ({len(with_mes)} de {len(entries)})"
        )
    months: dict[int, list[Mapping[str, Any]]] = {}
    total = 0
    for entry, mes in with_mes:
        rows = entry.get("rows")
        if not isinstance(rows, int) or isinstance(rows, bool) or rows < 0:
            raise ValueError(f"rows de membro inválido em {file}: {rows!r}")
        if not isinstance(entry.get("null_counts"), dict):
            raise ValueError(
                f"membro sem null_counts em {file} (origem "
                f"{entry.get('origin_file')!r}): regrave o arquivo com a "
                "estatística de nulos por membro (member_stats=True)"
            )
        months.setdefault(mes, []).append(entry)
        total += rows
    if total != num_rows:
        raise ValueError(
            f"membros de {file} somam {total} linhas, mas o arquivo tem {num_rows}"
        )
    return months


def _month_number(value: Any) -> int | None:
    """Mês 1-12 de ``"05"``, ``"5"`` ou ``5``; ``None`` se não for um mês."""
    if isinstance(value, bool):
        return None
    if isinstance(value, str) and _INTEIRO.fullmatch(value):
        value = int(value)
    return value if isinstance(value, int) and 1 <= value <= 12 else None


def _monthly_stats(
    pf: Any, months: dict[int, list[Mapping[str, Any]]], ano: str
) -> dict[str, tuple[int, _ColStats]]:
    """Linhas e nulos exatos por mês de um arquivo agrupado, só pelos membros.

    Linhas do mês: soma de ``rows``; nulos de uma coluna: soma de
    ``null_counts[coluna]`` dos membros que a trazem, mais as ``rows`` dos membros do
    mesmo mês que não a trazem (suas linhas são nulas nela no arquivo). Coluna que
    nenhum membro do mês traz fica fora do mês (``None`` no perfil). Mês sem
    linhas é descartado.
    """
    types = {f.name: str(f.type) for f in pf.schema_arrow}
    out: dict[str, tuple[int, _ColStats]] = {}
    for mes in sorted(months):
        rows = sum(int(e["rows"]) for e in months[mes])
        nulls: dict[str, int] = {}
        for entry in months[mes]:
            origem = entry.get("origin_file")
            for name, n in entry["null_counts"].items():
                if name not in types:
                    raise ValueError(
                        f"null_counts de {origem!r} cita a coluna {name!r}, que "
                        "não existe no esquema do arquivo"
                    )
                if not isinstance(n, int) or isinstance(n, bool) or n < 0:
                    raise ValueError(
                        f"null_counts inválido em {origem!r}: {name}={n!r}"
                    )
                if n > int(entry["rows"]):
                    raise ValueError(
                        f"null_counts de {origem!r}: {name}={n} é maior que as "
                        f"{entry['rows']} linhas do membro"
                    )
                nulls[name] = nulls.get(name, 0) + n
        # Membro do mês que não traz a coluna (outro traz): no arquivo, as linhas
        # dele são nulas nela; conta como num mês de vários arquivos do lake.
        for entry in months[mes]:
            for name in nulls.keys() - entry["null_counts"].keys():
                nulls[name] += int(entry["rows"])
        if rows == 0:  # validado acima; o mês sem linhas não entra no perfil
            continue
        out[f"{int(ano):04d}-{mes:02d}"] = (
            rows,
            {name: (types[name], nulls[name]) for name in types if name in nulls},
        )
    return out


def profile_from_lake(
    lake_dir: Path | str,
    source_id: str,
    dataset_id: str,
    *,
    exclude: Iterable[str] = EXCLUDED_COLUMNS,
) -> LakeProfile:
    """Perfil de ``<lake_dir>/<source_id>/<dataset_id>`` a partir dos rodapés.

    Ver o docstring do módulo para regras e formato. ``exclude`` substitui a
    lista :data:`EXCLUDED_COLUMNS`; chaves de partição Hive dos caminhos e as
    colunas de membro declaradas nos rodapés são sempre excluídas. Levanta
    ``FileNotFoundError`` (dataset ou Parquet ausente) e ``ValueError``
    (``ano``/``mes`` inválidos, ``periodo=`` que não é ano, granularidade mista,
    ``mes=0`` sobreposto a ``mes=1..12`` no mesmo ano, ou
    :class:`DatasetSemPeriodoError` quando nenhum arquivo tem ``ano=``,
    ``periodo=AAAA`` ou ``competencia=``).
    """
    pq = import_pyarrow_parquet("profile_from_lake")
    base = Path(lake_dir) / source_id / dataset_id
    if not base.is_dir():
        raise FileNotFoundError(f"dataset não encontrado no lake: {base}")
    files = lake_parquet_files(base)
    if not files:
        raise FileNotFoundError(f"nenhum arquivo Parquet em {base}")

    excluded = set(exclude)
    found_by_file: dict[Path, tuple[str, str]] = {}
    no_period: list[Path] = []
    for file in files:
        rel = file.relative_to(base)
        found = period_from_path(rel)
        if found is None:
            no_period.append(rel)
            continue
        found_by_file[file] = found
        for part in rel.parts[:-1]:
            m = _HIVE_PART.match(part)
            if m:
                excluded.add(m.group(1))
    if no_period:
        if len(no_period) == len(files):
            raise DatasetSemPeriodoError(
                f"dataset sem partição ano= ({len(files)} arquivos; "
                f"ex.: {no_period[0]}): não há período para o perfil"
            )
        raise ValueError(
            f"{len(no_period)} de {len(files)} arquivos sem partição ano= "
            f"(ex.: {no_period[0]})"
        )

    # mes=0 (arquivo anual) num dataset: os meses 1..12 dele viram anuais. Um
    # arquivo agrupado em ano=AAAA/ (sem mes) com membros que trazem ``mes`` fica
    # "mensal por membro" e, ao lado de mes=0, cai na granularidade mista abaixo
    # (erro): nenhuma tentativa de converter o agrupado em anual.
    marcador_anual = {
        file
        for file, (_, gran) in found_by_file.items()
        if gran == "anual" and _is_mes_zero(_hive_keys(file.relative_to(base)))
    }
    stats = {
        file: _file_stats(
            pq,
            file,
            period if gran == "anual" and file not in marcador_anual else None,
        )
        for file, (period, gran) in found_by_file.items()
    }
    if marcador_anual:
        anos_marcados = {found_by_file[f][0][:4] for f in marcador_anual}
        for file, (period, gran) in found_by_file.items():
            if file in marcador_anual or period[:4] not in anos_marcados:
                continue
            if gran == "mensal":
                raise ValueError(
                    f"ano {period[:4]} tem arquivo anual (mes=0) e mensais: "
                    f"sobreposição em {base}"
                )
            if gran == "anual":
                raise ValueError(
                    f"ano {period[:4]} tem arquivo anual (mes=0) e outro arquivo "
                    f"anual sem mes: sobreposição em {base}"
                )
        found_by_file = {
            file: (period[:4], "anual") if gran == "mensal" else (period, gran)
            for file, (period, gran) in found_by_file.items()
        }
    for fs in stats.values():
        excluded.update(fs.member_columns)

    grans: set[str] = set()
    by_period: dict[str, list[tuple[int, _ColStats]]] = {}
    for file, (period, gran) in found_by_file.items():
        fs = stats[file]
        if fs.monthly is None:
            grans.add(gran)
            by_period.setdefault(period, []).append((fs.rows, fs.cols))
            continue
        grans.add(_MENSAL_POR_MEMBRO)
        for mes_period, (rows, cols) in fs.monthly.items():
            by_period.setdefault(mes_period, []).append((rows, cols))
    if len(grans) > 1:
        raise ValueError(f"granularidade mista ({', '.join(sorted(grans))}) em {base}")
    granularidade = "mensal" if grans == {_MENSAL_POR_MEMBRO} else next(iter(grans))

    periodos = sorted(by_period)
    linhas: list[int] = []
    # nome -> {indice_do_periodo: nulos}; ordem de inserção = primeira aparição
    nulos: dict[str, dict[int, int]] = {}
    dtype: dict[str, str] = {}
    for i, period in enumerate(periodos):
        in_period = by_period[period]
        rows_total = sum(rows for rows, _ in in_period)
        names: dict[str, None] = {}  # união das colunas do período, em ordem
        for _, cols in in_period:
            for name, (type_name, _) in cols.items():
                if name not in excluded:
                    names.setdefault(name)
                    dtype[name] = type_name
        per_col = {
            name: sum(
                cols[name][1] if name in cols else rows for rows, cols in in_period
            )
            for name in names
        }
        linhas.append(rows_total)
        for name, n_null in per_col.items():
            nulos.setdefault(name, {})[i] = n_null

    colunas_doc = {
        name: {"nulos": [by_i.get(i) for i in range(len(periodos))]}
        for name, by_i in nulos.items()
    }
    perfil = {
        "versao": PROFILE_VERSION,
        "granularidade": granularidade,
        "periodos": periodos,
        "linhas": linhas,
        "colunas": colunas_doc,
    }
    colunas: list[ProfileColumn] = []
    for name, by_i in nulos.items():
        colunas.append(
            {
                "nome": name,
                "dtype_arrow": dtype[name],
                "periodo_inicio": periodos[min(by_i)],
                "periodo_fim": periodos[max(by_i)],
            }
        )
    return LakeProfile(perfil, colunas, perfil_sha256(perfil))


def derivar_eras(perfil: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Eras de esquema de um documento ``perfil``.

    Período consecutivos com o **mesmo conjunto de colunas existentes**
    (``nulos[i] is not None``) formam uma era. Cada era é::

        {"inicio": "1992-01", "fim": "1996-12", "n_colunas": 35,
         "entrou": ["col_a"], "saiu": ["col_b"]}

    ``entrou`` e ``saiu`` (ordenadas) comparam com a era anterior: colunas que
    passam a existir e colunas que deixam de existir. A primeira era tem ambas
    vazias. Uma coluna que some e volta gera uma era a mais, com ``saiu`` e
    depois ``entrou``. Função pura: não lê o lake; aceita o ``perfil`` vindo do
    JSON do banco.
    """
    periodos: list[str] = list(perfil.get("periodos", []))
    colunas: Mapping[str, Any] = perfil.get("colunas", {})
    eras: list[dict[str, Any]] = []
    atual: frozenset[str] | None = None
    anterior: frozenset[str] = frozenset()
    for i, periodo in enumerate(periodos):
        existentes = frozenset(
            nome for nome, c in colunas.items() if c["nulos"][i] is not None
        )
        if eras and existentes == atual:
            eras[-1]["fim"] = periodo
            continue
        if eras:
            anterior = atual  # type: ignore[assignment]
        eras.append(
            {
                "inicio": periodo,
                "fim": periodo,
                "n_colunas": len(existentes),
                "entrou": sorted(existentes - anterior) if eras else [],
                "saiu": sorted(anterior - existentes) if eras else [],
            }
        )
        atual = existentes
    return eras
