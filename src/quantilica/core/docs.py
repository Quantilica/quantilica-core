"""Verificação da documentação dos dados dos fetchers.

Implementa a norma "Documentação dos dados". Cada fetcher tem::

    docs/
      README.md                  # página da fonte
      datasets/
        <dataset_id>.md          # uma página por dataset
        <dataset_id>.schema.json # esquema de referência do lake (gerado)

Este módulo lê o cabeçalho YAML das páginas, confere a estrutura (seções,
partições, dicionário de variáveis) e gera as partes automáticas (ficha técnica
e esquema de referência). Um fetcher o usa com o teste-padrão::

    from quantilica.core.docs import assert_fetcher_docs

    def test_docs():
        assert_fetcher_docs(DOCS_DIR, converter.datasets(), converter.source_id)

Dependências opcionais (extra ``docs``: ``pip install "quantilica-core[docs]"``):
``pyyaml`` lê o cabeçalho das páginas e ``pyarrow`` lê os rodapés dos Parquet em
:func:`schema_from_lake`. Ambos são importados só quando usados.

Formato do ``<dataset_id>.schema.json``::

    {
      "fonte": "bcb-sgs",
      "dataset": "series",
      "gerado_em": "2026-11-07T12:00:00+00:00",
      "particoes": ["ano", "mes"],
      "colunas": [
        {"nome": "valor", "tipos": ["double"],
         "periodo_inicio": "2020-01", "periodo_fim": "2026-08"},
        {"nome": "codigo", "tipos": ["int32", "string"],
         "periodo_inicio": "2020-01", "periodo_fim": "2026-08"}
      ],
      "arquivos": 24
    }

``tipos`` é uma lista (ordenada, sem repetição) porque o tipo de uma coluna
pode variar entre eras ou partições. Os nomes de tipo são os do Arrow
(``str(pyarrow.DataType)``). ``colunas`` segue a ordem em que as colunas
aparecem nos arquivos (ordenados por caminho); ``particoes`` são as chaves
``chave=valor`` dos diretórios, da mais externa para a mais interna.

``periodo_inicio`` e ``periodo_fim`` (opcionais por coluna) são o primeiro e o
último período em que a coluna existe nos arquivos, lidos das partições
partições do caminho, no formato de
:func:`quantilica.core.lake_profile.period_from_path` (``"AAAA"``, ``"AAAA-S1"``,
``"AAAA-T1"``, ``"AAAA-MM"`` ou ``"AAAA-MM-DD"``).
Ficam ausentes se o dataset não tem partição de período (``ano=``,
``periodo=AAAA`` ou ``competencia=``) ou se algum arquivo tem um período
inválido (por exemplo ``periodo=ate-2017``). Quem lê o esquema deve
tratar as duas chaves como opcionais; a verificação (``check_fetcher_docs``)
não as usa. As colunas físicas ``uf`` e ``_origem`` constam no esquema (e levam
período), ao contrário do documento de :mod:`quantilica.core.lake_profile`.

Estados de ``lake.estado`` (:data:`LAKE_ESTADOS`):

- ``convertido``: está no lake; exige esquema, partições e dicionário;
- ``parcial``: está no lake, mas falta converter parte do bruto; exige o mesmo
  que ``convertido`` e o campo ``lake.falta`` (o que falta);
- ``so-bruto``: é coletado e não vai ao lake; a página pode existir sem o id
  estar em ``datasets`` (o conversor declara só o que grava) e não tem esquema;
- ``catalogado``: conhecido e não coletado; a página pode existir sem o id estar
  em ``datasets``, não tem esquema e o conversor não o declara.

O cabeçalho aceita ``dataset.colecao`` (opcional): o id da coleção de que o
dataset é uma tabela (ver :mod:`quantilica.core.identifiers`).

Regras de verificação (seção 6 da norma), todas erros, exceto onde indicado:

- página sem dataset (salvo página ``so-bruto`` ou ``catalogado``) e dataset
  sem página;
  ``docs/README.md`` ausente;
- cabeçalho fora do esquema; ``id`` e ``fonte`` diferentes do nome do arquivo
  e do ``source_id``;
- as nove seções ausentes ou fora de ordem; marcador ``<!-- gerado:ficha -->``
  ausente;
- com ``lake.estado == convertido``: ``<id>.schema.json`` ausente, partições do
  cabeçalho diferentes das do esquema, dicionário de variáveis (tabela cuja
  primeira coluna é "Coluna no lake") que não cobre exatamente as colunas do
  esquema (colunas de partição não precisam constar). O nome é comparado
  exato: espaço nas pontas do nome da coluna faz parte dele, e a página o
  escreve entre crases (``` ` NOME ` ```);
- **aviso**: o dicionário escreve um nome que só difere do da coluna do esquema
  nos espaços das pontas (aparado, por exemplo), e o aviso traz o nome exato
  esperado; o esquema tem
  coluna numérica que não é chave nem partição e ``unidades_de_medida`` não a
  menciona (ou está vazio); e ``lake.colunas`` do cabeçalho diferente do número
  de colunas do esquema.

Regras novas (gramática do identificador): **avisos** por padrão e **erros**
com ``strict=True`` em :func:`check_fetcher_docs` e :func:`assert_fetcher_docs`:

- id de cada página e de cada dataset declarado fora da gramática
  (:func:`quantilica.core.identifiers.check_dataset_id`, com ``colecao`` do
  cabeçalho quando houver);
- ``parcial`` sem ``lake.falta``; para ``parcial`` as verificações de esquema,
  partições, dicionário e unidades são as de ``convertido``, mas valem como
  avisos (erros com ``strict``), porque o estado não tinha definição antes;
- ``catalogado`` ou ``so-bruto`` com ``<id>.schema.json``, ou declarado pelo
  conversor;
- ``<id>.schema.json`` sem página correspondente.

Contrato de colunas (``<pacote>/contratos/<dataset_id>.columns.toml``, ver
:func:`ler_contratos`): a tabela ``Variáveis`` de um dataset com contrato deriva
dele (:func:`gerar_tabela_variaveis`, :func:`atualizar_variaveis`) e é conferida
contra o esquema real. A verificação de um dataset **com** contrato acrescenta
estes **erros** (a transição é por fetcher: sem contrato nada muda):

- as colunas do contrato diferem exatamente das do ``<id>.schema.json``
  (ignorando as colunas reservadas do motor ``_origem``, ``geom_*`` e ``bbox_*``
  e as partições). Uma série anual (``anos = [2000, 2099]``, ``{ano}`` no ``nome``)
  cobre as colunas do esquema que o modelo gera com ano dentro de ``anos`` e
  precisa cobrir ao menos uma; a tabela ``Variáveis`` tem uma linha por ano;
- a coluna ``Tipo`` do dicionário é incompatível com o tipo Arrow do esquema
  (``string`` é ``texto``; ``int*``, ``inteiro``; ``float``/``double``, ``número``
  ou ``decimal``; ``decimal128``, ``decimal``; ``date32``, ``data``;
  ``timestamp``, ``data e hora``; ``time32``/``time64``, ``hora``;
  ``bool``, ``lógico``);
- coluna do contrato sem ``descricao``.

O contrato é lido com ``tomllib``, só nos campos que a documentação usa; a
validação completa fica no ``quantilica-analytics``, de que este pacote não
depende.
"""

from __future__ import annotations

import importlib.util  # noqa: F401
import json
import re  # noqa: F401
import tomllib  # noqa: F401
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime  # noqa: F401
from pathlib import Path
from typing import Any

# Os nomes com ``noqa`` já foram deste módulo: seguem importáveis daqui.
from quantilica.core.docs_base import (  # noqa: F401
    _FENCE,
    _H2,
    _NUMERIC_TYPE,
    FICHA_MARKER,
    LEGENDA_FIM,
    LEGENDA_INICIO,
    REQUIRED_SECTIONS,
    DocFormatError,
    DocProblem,
    _cell,
    _section_body,
    _split_row,
    _variable_name,
    _variables_rows,
    parse_variables_table,
)
from quantilica.core.docs_base import (
    VARIABLES_FIRST_COLUMN as VARIABLES_FIRST_COLUMN,
)
from quantilica.core.docs_cabecalho import (  # noqa: F401
    _ISO_DATE,
    _PERIOD,
    LAKE_ESTADOS,
    ler_campos,
)
from quantilica.core.docs_cabecalho import texto as _text  # noqa: F401
from quantilica.core.docs_serie import (  # noqa: F401
    colunas_concretas,
    conferir_nomes,
    erros_de_colisao,
    ler_anos,
)
from quantilica.core.docs_variaveis import (  # noqa: F401
    _DECIMAL_CONTRATO,
    _INT_ARROW,
    TIPOS_LEGIVEIS,
    ColunaContrato,
    ContratoColunas,
    _aplicar_legenda,
    _atualizar_tabela_variaveis,
    _cell_tipo,
    _conferir_contrato,
    _contratos_do_dir,
    _ler_contrato,
    _periodo_texto,
    _reservada,
    _section_span,
    _texto_opcional,
    _tipo_legivel,
    atualizar_variaveis,
    contratos_do_repositorio,
    gerar_legenda_variaveis,
    gerar_tabela_variaveis,
    ler_contratos,
    tipos_legiveis_do_arrow,
)
from quantilica.core.docs_variaveis import (  # noqa: F401
    CONTRATO_SUFIXO as CONTRATO_SUFIXO,
)
from quantilica.core.docs_variaveis import (
    VARIAVEIS_CABECALHO as VARIAVEIS_CABECALHO,
)
from quantilica.core.identifiers import check_dataset_id  # noqa: F401
from quantilica.core.lake_profile import (
    _hive_keys,
    _is_mes_zero,
    import_pyarrow_parquet,
    lake_parquet_files,
    period_from_path,
)

__all__ = [
    "FICHA_MARKER",
    "LEGENDA_FIM",
    "LEGENDA_INICIO",
    "LAKE_ESTADOS",
    "REQUIRED_SECTIONS",
    "TIPOS_LEGIVEIS",
    "ColunaContrato",
    "ContratoColunas",
    "DatasetDocHeader",
    "DocFormatError",
    "DocProblem",
    "assert_fetcher_docs",
    "atualizar_variaveis",
    "check_fetcher_docs",
    "contratos_do_repositorio",
    "gerar_legenda_variaveis",
    "gerar_tabela_variaveis",
    "ler_contratos",
    "parse_dataset_page",
    "parse_variables_table",
    "render_ficha",
    "schema_from_lake",
    "tipos_legiveis_do_arrow",
    "update_ficha",
    "write_schema",
]

# O que mudou de arquivo continua sendo de ``quantilica.core.docs``.
for _movido in (
    DocFormatError,
    DocProblem,
    parse_variables_table,
    ColunaContrato,
    ContratoColunas,
    tipos_legiveis_do_arrow,
    ler_contratos,
    contratos_do_repositorio,
    gerar_tabela_variaveis,
    gerar_legenda_variaveis,
    atualizar_variaveis,
):
    _movido.__module__ = __name__
del _movido


@dataclass
class DatasetDocHeader:
    """Cabeçalho YAML (chave ``dataset:``) de uma página de dataset."""

    id: str
    fonte: str
    titulo: str
    resumo: str
    orgao: str | None
    pagina_oficial: str | None
    licenca: str | None
    periodicidade: str | None
    cobertura_inicio: str | None
    cobertura_fim: str | None
    unidade: str | None
    granularidade_espacial: str | None
    granularidade_temporal: str | None
    formato_bruto: str | None
    lake_estado: str
    lake_particoes: list[str]
    lake_chave: list[str]
    lake_colunas: int | None
    unidades_de_medida: dict[str, str] | None
    dados_pessoais: list[dict[str, str]] | None  # None = "nenhum"
    eras: list[dict[str, str]]
    revisado_em: str
    versao_fetcher: str
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    colecao: str | None = None
    lake_falta: str | None = None

    @property
    def convertido(self) -> bool:
        return self.lake_estado == "convertido"

    @property
    def parcial(self) -> bool:
        return self.lake_estado == "parcial"

    @property
    def catalogado(self) -> bool:
        return self.lake_estado == "catalogado"

    @property
    def so_bruto(self) -> bool:
        return self.lake_estado == "so-bruto"


# --- cabeçalho -----------------------------------------------------------------


def _import_yaml() -> Any:
    try:
        import yaml
    except ImportError as exc:  # pragma: no cover - depende do ambiente
        raise ImportError(
            "quantilica.core.docs requer o pyyaml. "
            'Instale com: uv add "quantilica-core[docs]"'
        ) from exc
    return yaml


def _split_front_matter(text: str) -> tuple[str, str]:
    lines = text.lstrip("\ufeff").splitlines()
    if not lines or lines[0].strip() != "---":
        raise DocFormatError(["a página não começa com o cabeçalho YAML (---)"])
    for i in range(1, len(lines)):
        if lines[i].strip() == "---":
            return "\n".join(lines[1:i]), "\n".join(lines[i + 1 :])
    raise DocFormatError(["o cabeçalho YAML não é fechado por ---"])


def section_titles(body: str) -> list[str]:
    """Títulos ``##`` do corpo, ignorando blocos de código."""
    titles: list[str] = []
    in_fence = False
    for line in body.splitlines():
        if _FENCE.match(line):
            in_fence = not in_fence
            continue
        if not in_fence:
            match = _H2.match(line)
            if match:
                titles.append(match.group(1))
    return titles


def _validate(data: Any) -> tuple[DatasetDocHeader | None, list[str]]:
    if not isinstance(data, dict) or not isinstance(data.get("dataset"), dict):
        return None, ["o cabeçalho não tem a chave 'dataset:' com os campos"]
    d: dict[str, Any] = data["dataset"]
    campos, problems = ler_campos(d)
    textos = ("id", "fonte", "titulo", "resumo", "versao_fetcher")
    if (
        problems
        or any(campos[k] is None for k in textos)
        or campos["revisado_em"] is None
    ):
        return None, problems
    return DatasetDocHeader(**campos, raw=d), problems


def parse_dataset_page(path: Path | str) -> tuple[DatasetDocHeader, list[str]]:
    """Lê uma página de dataset: devolve o cabeçalho validado e os títulos ``##``.

    Levanta :class:`DocFormatError` (com ``problems``) se a página não puder ser
    lida, não tiver o front matter YAML ou se o cabeçalho violar o esquema da
    seção 3 da norma.
    """
    path = Path(path)
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise DocFormatError([f"não consegui ler a página: {exc}"]) from exc
    front, body = _split_front_matter(text)
    yaml = _import_yaml()
    try:
        data = yaml.safe_load(front)
    except yaml.YAMLError as exc:
        raise DocFormatError([f"YAML inválido no cabeçalho: {exc}"]) from exc
    header, problems = _validate(data)
    if header is None:
        raise DocFormatError(problems or ["cabeçalho inválido"])
    return header, section_titles(body)


# --- ficha técnica --------------------------------------------------------------


def render_ficha(header: DatasetDocHeader) -> str:
    """Tabela Markdown da ficha técnica, gerada do cabeçalho."""
    cobertura = f"{_cell(header.cobertura_inicio)} a {_cell(header.cobertura_fim)}"
    granularidade = (
        f"espacial: {_cell(header.granularidade_espacial)}; "
        f"temporal: {_cell(header.granularidade_temporal)}"
    )
    if header.unidades_de_medida:
        medidas = "; ".join(f"`{k}`: {v}" for k, v in header.unidades_de_medida.items())
    else:
        medidas = None
    if header.dados_pessoais is None:
        pessoais = "nenhum"
    else:
        pessoais = "; ".join(
            f"`{p['coluna']}` ({p['categoria']})" for p in header.dados_pessoais
        )
    eras = (
        "; ".join(f"{e['desde']}: {e['mudanca']}" for e in header.eras)
        if header.eras
        else "nenhuma"
    )
    rows = [
        ("Dataset", f"`{header.fonte}/{header.id}`"),
        ("Órgão", header.orgao),
        ("Página oficial", header.pagina_oficial),
        ("Licença", header.licenca),
        ("Periodicidade", header.periodicidade),
        ("Cobertura", cobertura),
        ("Unidade (uma linha)", header.unidade),
        ("Granularidade", granularidade),
        ("Formato bruto", header.formato_bruto),
        ("Estado no lake", header.lake_estado),
        ("Partições", ", ".join(f"`{p}`" for p in header.lake_particoes) or None),
        ("Chave", ", ".join(f"`{c}`" for c in header.lake_chave) or None),
        ("Colunas", header.lake_colunas),
        ("Unidades de medida", medidas),
        ("Dados pessoais", pessoais),
        ("Eras", eras),
        ("Revisado em", header.revisado_em),
        ("Versão do fetcher", header.versao_fetcher),
    ]
    lines = ["| Campo | Valor |", "|---|---|"]
    lines += [f"| {k} | {_cell(v)} |" for k, v in rows]
    return "\n".join(lines)


def update_ficha(page_path: Path | str) -> bool:
    """Reescreve a ficha técnica da página; devolve ``True`` se o arquivo mudou.

    Substitui só o que vem depois de ``<!-- gerado:ficha -->`` até o próximo
    ``##`` (ou o fim do arquivo). Idempotente. Levanta :class:`DocFormatError`
    se a página for inválida ou não tiver o marcador.
    """
    path = Path(page_path)
    header, _ = parse_dataset_page(path)
    text = path.read_text(encoding="utf-8")
    lines = text.splitlines()
    start = next(
        (i for i, line in enumerate(lines) if line.strip() == FICHA_MARKER), None
    )
    if start is None:
        raise DocFormatError([f"marcador {FICHA_MARKER} ausente"])
    end = len(lines)
    in_fence = False
    for i in range(start + 1, len(lines)):
        if _FENCE.match(lines[i]):
            in_fence = not in_fence
        elif not in_fence and _H2.match(lines[i]):
            end = i
            break
    new_lines = [*lines[: start + 1], "", *render_ficha(header).splitlines()]
    if end < len(lines):
        new_lines += ["", *lines[end:]]
    new_text = "\n".join(new_lines) + "\n"
    if new_text == text:
        return False
    path.write_text(new_text, encoding="utf-8")
    return True


# --- esquema de referência -----------------------------------------------------


def schema_from_lake(lake_dir: Path | str, source_id: str, dataset_id: str) -> dict:
    """Esquema de referência de ``<lake_dir>/<source_id>/<dataset_id>``.

    Lê apenas os rodapés dos arquivos Parquet (``pyarrow.parquet.read_schema``),
    une colunas e tipos de todos os arquivos e deduz as partições dos diretórios
    ``chave=valor``. Ignora arquivos e diretórios que começam com ``_`` e
    temporários (``.tmp`` no nome). Formato: ver o docstring do módulo.

    A leitura usa ``pyarrow`` (extra ``docs``), a dependência de Parquet que o
    ecossistema já adota; o ``polars`` não é exigido só para ler esquemas.
    """
    pq = import_pyarrow_parquet("schema_from_lake")

    base = Path(lake_dir) / source_id / dataset_id
    if not base.is_dir():
        raise FileNotFoundError(f"dataset não encontrado no lake: {base}")

    files = lake_parquet_files(base)
    if not files:
        raise FileNotFoundError(f"nenhum arquivo Parquet em {base}")

    particoes: list[str] = []
    columns: dict[str, list[str]] = {}
    periods: dict[str, tuple[str, str]] = {}
    found_by_file: dict[Path, tuple[str, str] | None] = {}
    periodo_invalido = False
    for file in files:
        try:
            found_by_file[file] = period_from_path(file.relative_to(base))
        except ValueError:
            found_by_file[file] = None
            periodo_invalido = True
    if periodo_invalido:
        # Um período inválido (por exemplo periodo=ate-2017) tira a cobertura do
        # dataset inteiro, como no perfil: sem ela, o resto afirmaria uma
        # cobertura que não é a do dataset.
        found_by_file = dict.fromkeys(files)
    # Com mes=0 (arquivo anual) no dataset, os meses 1..12 viram anuais, como no
    # perfil: os períodos de uma coluna ficam todos na mesma granularidade.
    anual = any(
        f is not None
        and f[1] == "anual"
        and _is_mes_zero(_hive_keys(file.relative_to(base)))
        for file, f in found_by_file.items()
    )
    for file in files:
        rel = file.relative_to(base)
        found = found_by_file[file]
        period = found[0] if found else None
        if anual and found and found[1] == "mensal":
            period = found[0][:4]
        for part in rel.parts[:-1]:
            key, sep, _ = part.partition("=")
            if sep and key not in particoes:
                particoes.append(key)
        for arrow_field in pq.read_schema(file):
            types = columns.setdefault(arrow_field.name, [])
            type_name = str(arrow_field.type)
            if type_name not in types:
                types.append(type_name)
            if period is not None:
                first, last = periods.get(arrow_field.name, (period, period))
                periods[arrow_field.name] = (min(first, period), max(last, period))
    return {
        "fonte": source_id,
        "dataset": dataset_id,
        "gerado_em": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "particoes": particoes,
        "colunas": [
            {
                "nome": name,
                "tipos": sorted(types),
                **(
                    {
                        "periodo_inicio": periods[name][0],
                        "periodo_fim": periods[name][1],
                    }
                    if name in periods
                    else {}
                ),
            }
            for name, types in columns.items()
        ],
        "arquivos": len(files),
    }


def write_schema(path: Path | str, schema: dict) -> bool:
    """Grava o esquema; devolve ``True`` se mudou.

    Se o conteúdo for igual ao existente (ignorando ``gerado_em``), o arquivo
    não é tocado, para não gerar diffs a cada execução.
    """
    path = Path(path)
    if path.exists():
        try:
            old = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            old = None
        if isinstance(old, dict):
            same = {k: v for k, v in old.items() if k != "gerado_em"} == {
                k: v for k, v in schema.items() if k != "gerado_em"
            }
            if same:
                return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(schema, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return True


# --- verificação ---------------------------------------------------------------


def _load_schema(path: Path) -> tuple[dict | None, str | None]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return None, f"esquema ilegível: {exc}"
    if (
        not isinstance(data, dict)
        or not isinstance(data.get("particoes"), list)
        or not isinstance(data.get("colunas"), list)
        or not all(isinstance(c, dict) and "nome" in c for c in data["colunas"])
    ):
        return None, "esquema fora do formato (particoes/colunas)"
    return data, None


def _match_trimmed_names(
    documented: list[str], schema_cols: list[str]
) -> tuple[list[str], list[tuple[str, str]]]:
    """Casa nomes da página que só diferem de uma coluna do esquema nos espaços.

    A comparação é pelo nome exato. Um nome da página sem par exato é comparado
    de novo ignorando os espaços das pontas (nos dois lados): o nome escrito
    aparado de uma coluna que tem espaços, ou o nome com espaços de uma coluna
    cujo esquema está aparado. Havendo mais de uma coluna candidata, vale a que
    a página ainda não cobre exatamente. Devolve a lista documentada com esses
    nomes trocados pelo nome exato do esquema e os pares ``(escrito, exato)``
    para o aviso.
    """
    free = [c for c in schema_cols if c not in documented]
    result: list[str] = []
    trimmed: list[tuple[str, str]] = []
    for name in documented:
        if name in schema_cols:
            result.append(name)
            continue
        key = name.strip()
        candidates = [c for c in schema_cols if c.strip() == key]
        if not candidates:
            result.append(name)
            continue
        match = next((c for c in candidates if c in free), candidates[0])
        if match in free:
            free.remove(match)
        result.append(match)
        trimmed.append((name, match))
    return result, trimmed


def check_fetcher_docs(
    docs_dir: Path | str,
    datasets: Iterable[str],
    source_id: str,
    *,
    strict: bool = False,
    contratos: Mapping[str, ContratoColunas] | str | Path | None = None,
) -> list[DocProblem]:
    """Verifica a pasta ``docs/`` de um fetcher (seção 6 da norma).

    ``datasets`` são os ids que o conversor do lake declara. Devolve a lista de
    :class:`DocProblem` (vazia se tudo estiver certo); ``severity`` distingue
    erros de avisos. As regras da gramática do identificador e dos estados
    ``parcial`` e ``catalogado`` são avisos, e viram erros com ``strict=True``.

    ``contratos`` são os contratos de colunas dos datasets (mapa por id, ou a
    pasta ou o pacote que :func:`ler_contratos` lê). Sem o argumento, procura
    ``../src/<pacote>/contratos/`` ao lado de ``docs_dir`` (o repositório do
    fetcher); ``{}`` desliga. Dataset com contrato recebe as checagens do
    docstring do módulo, sempre como erro; sem contrato nada muda.
    """
    # Importado aqui porque ``docs_checagem`` importa este módulo.
    from quantilica.core.docs_checagem import verificar_docs

    return verificar_docs(
        docs_dir, datasets, source_id, strict=strict, contratos=contratos
    )


def assert_fetcher_docs(
    docs_dir: Path | str,
    datasets: Iterable[str],
    source_id: str,
    *,
    strict: bool = False,
    contratos: Mapping[str, ContratoColunas] | str | Path | None = None,
) -> None:
    """Para o pytest de cada fetcher: levanta ``AssertionError`` se houver erros.

    Avisos não derrubam o teste; com ``strict=True`` as regras novas (gramática
    do identificador e estados ``parcial``/``catalogado``) viram erros. A
    mensagem lista cada erro em uma linha.
    """
    problems = check_fetcher_docs(
        docs_dir, datasets, source_id, strict=strict, contratos=contratos
    )
    errors = [p for p in problems if p.severity == "error"]
    if errors:
        raise AssertionError(
            f"{len(errors)} problema(s) na documentação dos dados de {source_id}:\n"
            + "\n".join(f"  - {p}" for p in errors)
        )
