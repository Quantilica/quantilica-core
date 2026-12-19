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
  e as partições);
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

import importlib.util
import json
import re
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from quantilica.core.identifiers import check_dataset_id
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

FICHA_MARKER = "<!-- gerado:ficha -->"
LEGENDA_INICIO = "<!-- gerado:legenda-variaveis -->"
LEGENDA_FIM = "<!-- /gerado:legenda-variaveis -->"
LAKE_ESTADOS = ("convertido", "parcial", "so-bruto", "catalogado")
REQUIRED_SECTIONS = (
    "Resumo",
    "Ficha técnica",
    "Origem e coleta",
    "Conteúdo",
    "Variáveis",
    "No lake",
    "Cuidados de uso",
    "Exemplos",
    "Referências",
)
VARIABLES_FIRST_COLUMN = "Coluna no lake"

_PERIOD = re.compile(r"^\d{4}(-(0[1-9]|1[0-2]))?$")
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_NUMERIC_TYPE = re.compile(r"^(u?int\d*|float\d*|double|decimal.*)$", re.IGNORECASE)
_FENCE = re.compile(r"^\s*(```|~~~)")
_H2 = re.compile(r"^##\s+(.*?)\s*#*\s*$")


class DocFormatError(ValueError):
    """Página ilegível ou cabeçalho fora do esquema; ``problems`` dá os motivos."""

    def __init__(self, problems: list[str]) -> None:
        self.problems = problems
        super().__init__("; ".join(problems))


@dataclass(frozen=True)
class DocProblem:
    """Um achado da verificação. ``severity`` é ``"error"`` ou ``"warning"``."""

    path: str
    message: str
    severity: str = "error"

    def __str__(self) -> str:
        label = "AVISO" if self.severity == "warning" else "ERRO"
        return f"[{label}] {self.path}: {self.message}"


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


def _text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10] if isinstance(value, date) else str(value)
    return str(value)


def _validate(data: Any) -> tuple[DatasetDocHeader | None, list[str]]:
    problems: list[str] = []
    if not isinstance(data, dict) or not isinstance(data.get("dataset"), dict):
        return None, ["o cabeçalho não tem a chave 'dataset:' com os campos"]
    d: dict[str, Any] = data["dataset"]

    required = (
        "id fonte titulo resumo orgao pagina_oficial licenca periodicidade "
        "cobertura unidade granularidade formato_bruto lake dados_pessoais "
        "eras revisado_em versao_fetcher"
    ).split()
    for key in required:
        if key not in d:
            problems.append(f"campo obrigatório ausente: {key}")

    def need_text(key: str, *, nullable: bool) -> str | None:
        if key not in d:
            return None
        value = d[key]
        if value is None:
            if not nullable:
                problems.append(f"{key}: não pode ser nulo")
            return None
        if isinstance(value, (dict, list)) or not str(value).strip():
            problems.append(f"{key}: deve ser um texto não vazio")
            return None
        return str(value).strip()

    id_ = need_text("id", nullable=False)
    fonte = need_text("fonte", nullable=False)
    titulo = need_text("titulo", nullable=False)
    resumo = need_text("resumo", nullable=False)
    orgao = need_text("orgao", nullable=True)
    pagina = need_text("pagina_oficial", nullable=True)
    licenca = need_text("licenca", nullable=True)
    periodicidade = need_text("periodicidade", nullable=True)
    unidade = need_text("unidade", nullable=True)
    formato = need_text("formato_bruto", nullable=True)
    versao = need_text("versao_fetcher", nullable=False)
    colecao = need_text("colecao", nullable=True)

    # cobertura
    inicio = fim = None
    cob = d.get("cobertura")
    if "cobertura" in d:
        if not isinstance(cob, dict):
            problems.append("cobertura: deve ter 'inicio' e 'fim'")
        else:
            for key in ("inicio", "fim"):
                if key not in cob:
                    problems.append(f"cobertura.{key}: ausente")
            inicio = _text(cob.get("inicio"))
            fim = _text(cob.get("fim"))
            if "inicio" in cob and (inicio is None or not _PERIOD.match(inicio)):
                problems.append(f"cobertura.inicio: {inicio!r} não é AAAA-MM ou AAAA")
            if "fim" in cob and (
                fim is None or not (fim == "em-curso" or _PERIOD.match(fim))
            ):
                problems.append(
                    f"cobertura.fim: {fim!r} não é AAAA-MM, AAAA nem 'em-curso'"
                )

    # granularidade
    espacial = temporal = None
    gran = d.get("granularidade")
    if "granularidade" in d:
        if not isinstance(gran, dict) or not {"espacial", "temporal"} <= gran.keys():
            problems.append("granularidade: deve ter 'espacial' e 'temporal'")
        else:
            espacial = _text(gran["espacial"])
            temporal = _text(gran["temporal"])

    # lake
    estado = ""
    particoes: list[str] = []
    chave: list[str] = []
    colunas: int | None = None
    falta: str | None = None
    lake = d.get("lake")
    if "lake" in d:
        if not isinstance(lake, dict):
            problems.append("lake: deve ter estado, particoes, chave e colunas")
        else:
            for key in ("estado", "particoes", "chave", "colunas"):
                if key not in lake:
                    problems.append(f"lake.{key}: ausente")
            estado = str(lake.get("estado") or "")
            if lake.get("falta") is not None:
                value = lake["falta"]
                if isinstance(value, (dict, list)) or not str(value).strip():
                    problems.append("lake.falta: deve ser um texto não vazio")
                else:
                    falta = str(value).strip()
            if "estado" in lake and estado not in LAKE_ESTADOS:
                problems.append(
                    f"lake.estado: {estado!r} fora de {', '.join(LAKE_ESTADOS)}"
                )
            for key, target in (("particoes", particoes), ("chave", chave)):
                value = lake.get(key)
                if key not in lake:
                    continue
                if value is None:
                    if estado == "convertido":
                        problems.append(f"lake.{key}: deve ser uma lista")
                elif not isinstance(value, list) or not all(
                    isinstance(v, str) for v in value
                ):
                    problems.append(f"lake.{key}: deve ser uma lista de nomes")
                else:
                    target.extend(value)
            if "colunas" in lake:
                value = lake["colunas"]
                if value is None:
                    if estado == "convertido":
                        problems.append("lake.colunas: deve ser um inteiro")
                elif isinstance(value, bool) or not isinstance(value, int):
                    problems.append("lake.colunas: deve ser um inteiro")
                else:
                    colunas = value

    # unidades_de_medida (opcional)
    unidades: dict[str, str] | None = None
    um = d.get("unidades_de_medida")
    if um is not None:
        if not isinstance(um, dict):
            problems.append("unidades_de_medida: deve ser coluna -> unidade")
        else:
            unidades = {str(k): str(v) for k, v in um.items()}

    # dados_pessoais
    pessoais: list[dict[str, str]] | None = None
    dp = d.get("dados_pessoais")
    if "dados_pessoais" in d:
        if dp == "nenhum":
            pessoais = None
        elif isinstance(dp, list) and dp:
            pessoais = []
            for item in dp:
                if (
                    isinstance(item, dict)
                    and item.get("coluna")
                    and item.get("categoria")
                ):
                    pessoais.append(
                        {
                            "coluna": str(item["coluna"]),
                            "categoria": str(item["categoria"]),
                        }
                    )
                else:
                    problems.append(
                        "dados_pessoais: cada item deve ter 'coluna' e 'categoria'"
                    )
                    break
        else:
            problems.append(
                "dados_pessoais: use 'nenhum' ou a lista de {coluna, categoria}"
            )

    # eras
    eras: list[dict[str, str]] = []
    raw_eras = d.get("eras")
    if "eras" in d:
        if not isinstance(raw_eras, list):
            problems.append("eras: deve ser uma lista (vazia se não houver quebras)")
        else:
            for item in raw_eras:
                desde = _text(item.get("desde")) if isinstance(item, dict) else None
                mudanca = _text(item.get("mudanca")) if isinstance(item, dict) else None
                if not desde or not mudanca or not _PERIOD.match(desde):
                    problems.append(
                        "eras: cada item deve ter 'desde' (AAAA-MM) e 'mudanca'"
                    )
                    break
                eras.append({"desde": desde, "mudanca": mudanca})

    # revisado_em
    revisado = _text(d.get("revisado_em"))
    if "revisado_em" in d and (revisado is None or not _ISO_DATE.match(revisado)):
        problems.append(f"revisado_em: {revisado!r} não é AAAA-MM-DD")
        revisado = None

    if problems or None in (id_, fonte, titulo, resumo, versao) or revisado is None:
        return None, problems
    assert id_ and fonte and titulo and resumo and versao and revisado
    header = DatasetDocHeader(
        id=id_,
        fonte=fonte,
        titulo=titulo,
        resumo=resumo,
        orgao=orgao,
        pagina_oficial=pagina,
        licenca=licenca,
        periodicidade=periodicidade,
        cobertura_inicio=inicio,
        cobertura_fim=fim,
        unidade=unidade,
        granularidade_espacial=espacial,
        granularidade_temporal=temporal,
        formato_bruto=formato,
        lake_estado=estado,
        lake_particoes=particoes,
        lake_chave=chave,
        lake_colunas=colunas,
        unidades_de_medida=unidades,
        dados_pessoais=pessoais,
        eras=eras,
        revisado_em=revisado,
        versao_fetcher=versao,
        raw=d,
        colecao=colecao,
        lake_falta=falta,
    )
    return header, problems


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


# --- seções e dicionário --------------------------------------------------------


def _section_body(text: str, title: str) -> str | None:
    """Texto entre ``## title`` e o próximo ``##`` (blocos de código respeitados)."""
    lines = text.splitlines()
    out: list[str] = []
    inside = False
    in_fence = False
    for line in lines:
        if _FENCE.match(line):
            in_fence = not in_fence
        elif not in_fence:
            match = _H2.match(line)
            if match:
                if inside:
                    break
                inside = match.group(1) == title
                continue
        if inside:
            out.append(line)
    return "\n".join(out) if inside else None


def _split_row(line: str) -> list[str]:
    line = line.strip()
    if line.startswith("|"):
        line = line[1:]
    if line.endswith("|") and not line.endswith("\\|"):
        line = line[:-1]
    return [c.strip() for c in re.split(r"(?<!\\)\|", line)]


def _variable_name(cell: str) -> str:
    """Nome de coluna escrito na primeira célula da tabela de variáveis.

    Nome entre crases vale **literalmente**: o texto entre a primeira e a última
    crase, com os espaços das pontas, que são parte do nome real da coluna no
    Parquet (``` ` NOME ` ``` é ``" NOME "``). Os espaços de fora das crases são
    o enchimento da tabela e saem. Sem crases, o nome é a célula aparada. O ``\\|`` que
    a tabela Markdown exige para um pipe dentro da célula volta a ser ``|``: a coluna
    ``Fração de Destilados|Lev|Cort`` é escrita ``Fração de Destilados\\|Lev\\|Cort``.
    """
    cell = cell.strip()
    if len(cell) >= 2 and cell.startswith("`") and cell.endswith("`"):
        return cell[1:-1].replace("\\|", "|")
    return cell.strip("`").strip().replace("\\|", "|")


def _variables_rows(text: str) -> tuple[list[str], list[list[str]]] | None:
    """Cabeçalho e linhas da tabela "Coluna no lake" da seção Variáveis.

    ``None`` se a seção ou a tabela não existir. A linha separadora fica de fora.
    """
    body = _section_body(text, "Variáveis")
    if body is None:
        return None
    header: list[str] | None = None
    rows: list[list[str]] = []
    for line in body.splitlines():
        if not line.strip().startswith("|"):
            if header is not None:
                break
            continue
        cells = _split_row(line)
        if header is None:
            if cells and cells[0].strip("` ").lower() == VARIABLES_FIRST_COLUMN.lower():
                header = cells
            continue
        first = cells[0] if cells else ""
        if re.fullmatch(r":?-{2,}:?", first.replace(" ", "")):
            continue
        rows.append(cells)
    return None if header is None else (header, rows)


def parse_variables_table(text: str) -> list[str] | None:
    """Nomes da primeira coluna da tabela "Coluna no lake" da seção Variáveis.

    As crases em volta do nome são removidas e o que está entre elas é o nome
    exato, inclusive com espaço nas pontas (``` ` NOME ` ``` devolve
    ``" NOME "``). ``None`` se a seção ou a tabela não existir.
    """
    table = _variables_rows(text)
    if table is None:
        return None
    names = (_variable_name(row[0]) for row in table[1])
    return [name for name in names if name]


# --- ficha técnica --------------------------------------------------------------


def _cell(value: Any) -> str:
    if value is None or value == "":
        return "—"
    return str(value).replace("|", "\\|").replace("\n", " ")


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


# --- contrato de colunas e tabela Variáveis ------------------------------------

CONTRATO_SUFIXO = ".columns.toml"
TIPOS_LEGIVEIS: dict[str, str] = {
    "string": "texto",
    "int32": "inteiro",
    "int64": "inteiro",
    "float64": "número",
    "decimal": "decimal",
    "date": "data",
    "timestamp": "data e hora",
    "timestamp_utc": "data e hora",
    "bool": "lógico",
    "time": "hora",
}
"""Tipo do contrato (``decimal(p,s)`` conta como ``decimal``) -> texto da coluna
``Tipo`` da tabela ``Variáveis``."""

VARIAVEIS_CABECALHO = (
    "Coluna no lake",
    "Na fonte",
    "Tipo",
    "Descrição",
    "Unidade / códigos",
    "Período",
)

_DECIMAL_CONTRATO = re.compile(r"^decimal\(\s*\d+\s*,\s*\d+\s*\)$")
_INT_ARROW = re.compile(r"^u?int\d+$")


@dataclass(frozen=True)
class ColunaContrato:
    """Uma ``[[coluna]]`` do contrato, só com os campos da documentação."""

    nome: str
    tipo: str
    nome_na_fonte: tuple[str, ...] = ()
    formato: str | None = None
    descricao: str | None = None
    unidade: str | None = None

    @property
    def tipo_legivel(self) -> str:
        """Tipo em português da tabela ``Variáveis`` (``texto``, ``inteiro``...)."""
        return _tipo_legivel(self.tipo)


@dataclass(frozen=True)
class ContratoColunas:
    """Contrato de colunas de um dataset (``<dataset_id>.columns.toml``)."""

    dataset_id: str
    versao: int | None
    colunas: tuple[ColunaContrato, ...]
    origem: Path | None = field(default=None, compare=False)


def _tipo_legivel(tipo: str) -> str:
    chave = "decimal" if _DECIMAL_CONTRATO.match(tipo.strip()) else tipo.strip()
    try:
        return TIPOS_LEGIVEIS[chave]
    except KeyError:
        raise DocFormatError(
            [f"tipo {tipo!r} fora de {', '.join(sorted(TIPOS_LEGIVEIS))}, decimal(p,s)"]
        ) from None


def tipos_legiveis_do_arrow(tipo_arrow: str) -> frozenset[str] | None:
    """Textos de ``Tipo`` compatíveis com um tipo Arrow do ``schema.json``.

    ``string`` é ``texto``; ``int*``, ``inteiro``; ``float``/``double``, ``número``
    ou ``decimal``; ``decimal128``, ``decimal``; ``date32``, ``data``;
    ``timestamp``, ``data e hora``; ``time32``/``time64``, ``hora``; ``bool``,
    ``lógico``. ``None`` para um tipo sem equivalente (``null``, ``dictionary``,
    ``binary``, listas...).
    """
    nome = tipo_arrow.strip().lower()
    if nome in ("string", "large_string", "utf8", "large_utf8"):
        return frozenset({"texto"})
    if _INT_ARROW.match(nome):
        return frozenset({"inteiro"})
    if nome in ("float", "halffloat", "double") or re.match(r"^float\d+$", nome):
        return frozenset({"número", "decimal"})
    if nome.startswith("decimal"):
        return frozenset({"decimal"})
    if nome.startswith("date"):
        return frozenset({"data"})
    if nome.startswith("timestamp"):
        return frozenset({"data e hora"})
    if nome.startswith("time"):
        return frozenset({"hora"})
    if nome in ("bool", "boolean"):
        return frozenset({"lógico"})
    return None


def _texto_opcional(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _ler_contrato(path: Path) -> ContratoColunas:
    """Lê um ``.columns.toml`` (só nome, tipo, fonte, descrição, unidade, formato)."""
    where = path.name
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise DocFormatError([f"{where}: contrato ilegível: {exc}"]) from exc
    dataset = data.get("dataset")
    if not isinstance(dataset, dict) or not isinstance(dataset.get("id"), str):
        raise DocFormatError([f"{where}: falta [dataset] com id"])
    dataset_id = dataset["id"].strip()
    esperado = path.name.removesuffix(CONTRATO_SUFIXO)
    if dataset_id != esperado:
        raise DocFormatError(
            [f"{where}: id {dataset_id!r} diferente do nome do arquivo {esperado!r}"]
        )
    raw_cols = data.get("coluna")
    if not isinstance(raw_cols, list) or not raw_cols:
        raise DocFormatError([f"{where}: o contrato não declara nenhuma [[coluna]]"])
    colunas: list[ColunaContrato] = []
    for i, col in enumerate(raw_cols, 1):
        nome = col.get("nome") if isinstance(col, dict) else None
        tipo = col.get("tipo") if isinstance(col, dict) else None
        if not isinstance(nome, str) or not isinstance(tipo, str):
            raise DocFormatError([f"{where}: coluna #{i}: faltam nome e tipo"])
        fonte = col.get("nome_na_fonte", [])
        if isinstance(fonte, str):
            fonte = [fonte]
        if not isinstance(fonte, list) or not all(isinstance(v, str) for v in fonte):
            raise DocFormatError(
                [f"{where}: coluna {nome!r}: nome_na_fonte deve ser lista de textos"]
            )
        try:
            _tipo_legivel(tipo)
        except DocFormatError as exc:
            raise DocFormatError([f"{where}: coluna {nome!r}: {exc}"]) from None
        colunas.append(
            ColunaContrato(
                nome=nome,
                tipo=tipo.strip(),
                nome_na_fonte=tuple(fonte),
                formato=_texto_opcional(col.get("formato")),
                descricao=_texto_opcional(col.get("descricao")),
                unidade=_texto_opcional(col.get("unidade")),
            )
        )
    versao = dataset.get("contract_version")
    return ContratoColunas(
        dataset_id=dataset_id,
        versao=versao if isinstance(versao, int) else None,
        colunas=tuple(colunas),
        origem=path,
    )


def _contratos_do_dir(folder: Path) -> dict[str, ContratoColunas]:
    contratos: dict[str, ContratoColunas] = {}
    for path in sorted(folder.glob(f"*{CONTRATO_SUFIXO}")):
        contrato = _ler_contrato(path)
        contratos[contrato.dataset_id] = contrato
    return contratos


def ler_contratos(pacote_ou_dir: str | Path) -> dict[str, ContratoColunas]:
    """Contratos de colunas empacotados, por ``dataset_id``.

    ``pacote_ou_dir`` é uma pasta com ``<dataset_id>.columns.toml`` ou o nome de um
    pacote importável (``"anac_fetcher"``), cuja subpasta ``contratos/`` é lida.
    Pacote sem a subpasta devolve ``{}``. Levanta :class:`DocFormatError` com um
    contrato ilegível ou fora do formato, e ``ValueError`` se o pacote não existir.
    """
    if isinstance(pacote_ou_dir, Path) or Path(pacote_ou_dir).is_dir():
        folder = Path(pacote_ou_dir)
        if not folder.is_dir():
            raise ValueError(f"pasta de contratos não encontrada: {folder}")
        return _contratos_do_dir(folder)
    try:
        spec = importlib.util.find_spec(str(pacote_ou_dir))
    except (ImportError, ValueError):
        spec = None
    locations = list(spec.submodule_search_locations or []) if spec else []
    if not locations:
        raise ValueError(
            f"pacote ou pasta de contratos não encontrado: {pacote_ou_dir}"
        )
    folder = Path(locations[0]) / "contratos"
    return _contratos_do_dir(folder) if folder.is_dir() else {}


def contratos_do_repositorio(repo_dir: Path | str) -> dict[str, ContratoColunas]:
    """Contratos de ``src/<pacote>/contratos/*.columns.toml`` de um repositório."""
    contratos: dict[str, ContratoColunas] = {}
    for folder in sorted(Path(repo_dir).glob("src/*/contratos")):
        if not folder.is_dir():
            continue
        for dataset_id, contrato in _contratos_do_dir(folder).items():
            if dataset_id in contratos:
                raise DocFormatError(
                    [f"contrato de {dataset_id!r} repetido em {folder}"]
                )
            contratos[dataset_id] = contrato
    return contratos


def _periodo_texto(coluna: Mapping[str, Any] | None) -> str | None:
    if not coluna:
        return None
    inicio, fim = coluna.get("periodo_inicio"), coluna.get("periodo_fim")
    if not inicio or not fim:
        return None
    return str(inicio) if inicio == fim else f"{inicio} a {fim}"


def gerar_tabela_variaveis(
    contrato: ContratoColunas, schema_json: Mapping[str, Any] | None = None
) -> str:
    """Tabela Markdown ``Variáveis`` derivada do contrato (sem quebra final).

    Uma linha por coluna do contrato, na ordem dele: ``Coluna no lake`` é o
    ``nome``; ``Na fonte`` lista os ``nome_na_fonte`` separados por `` / ``;
    ``Tipo`` é o tipo em português (:data:`TIPOS_LEGIVEIS`); ``Descrição`` e
    ``Unidade / códigos`` vêm de ``descricao`` e ``unidade``; ``Período`` é o
    ``periodo_inicio a periodo_fim`` da coluna no ``schema_json`` do dataset
    (``—`` sem ele). Campo vazio vira ``—``.
    """
    periodos = {
        str(c.get("nome")): c
        for c in (schema_json or {}).get("colunas", [])
        if isinstance(c, dict)
    }
    lines = [
        "| " + " | ".join(VARIAVEIS_CABECALHO) + " |",
        "|" + "---|" * len(VARIAVEIS_CABECALHO),
    ]
    for col in contrato.colunas:
        fonte = " / ".join(f"`{n}`" for n in col.nome_na_fonte) or None
        cells = (
            f"`{col.nome}`",
            fonte,
            col.tipo_legivel,
            col.descricao,
            col.unidade,
            _periodo_texto(periodos.get(col.nome)),
        )
        lines.append("| " + " | ".join(_cell(c) if c else "—" for c in cells) + " |")
    return "\n".join(lines)


def gerar_legenda_variaveis(contrato: ContratoColunas) -> str:
    """Texto curto que explica a tabela ``Variáveis`` de um dataset tipado.

    Descreve, em português, o que cada coluna da tabela quer dizer para quem lê o
    lake: o nome gravado e o nome na fonte, o tipo declarado no contrato (que é
    convertido na carga), os nulos (campo vazio, sentinelas do contrato e valor que
    não converte), a unidade e o período. A frase da unidade só entra quando o
    contrato declara alguma; a das datas, quando há coluna de data ou de hora.
    O texto é determinístico: depende só do contrato. Vai entre
    :data:`LEGENDA_INICIO` e :data:`LEGENDA_FIM` (ver :func:`atualizar_variaveis`).
    """
    tem_unidade = any(c.unidade for c in contrato.colunas)
    tem_data = any(
        c.tipo_legivel in ("data", "data e hora", "hora") for c in contrato.colunas
    )
    tem_varias_fontes = any(len(c.nome_na_fonte) > 1 for c in contrato.colunas)
    linhas = [
        "Cada linha é uma coluna do Parquet do lake, na ordem do arquivo.",
        "",
        "- **Coluna no lake**: o nome gravado no arquivo, já padronizado. "
        "**Na fonte**: o cabeçalho com que a fonte publica a coluna"
        + (
            "; quando há mais de um, a fonte mudou o nome ao longo do tempo e todos "
            "levam à mesma coluna do lake."
            if tem_varias_fontes
            else "."
        ),
        "- **Tipo**: o tipo declarado no contrato de colunas. O valor é convertido na "
        "carga e gravado já com esse tipo (`texto`, `inteiro`, `decimal`, `número`, "
        "`data`, `data e hora`, `hora` ou `lógico`); `decimal` guarda o valor exato, "
        "sem arredondamento de ponto flutuante."
        + (
            " As datas e horas são lidas no formato da fonte e gravadas no padrão "
            "do lake."
            if tem_data
            else ""
        ),
        "- **Nulos**: o campo vazio e os marcadores de ausência que o contrato declara "
        "(as sentinelas) viram nulo. O valor que não converte ao tipo "
        "também vira nulo e é contado no rodapé do Parquet; se passa do limite do "
        "contrato, a carga falha em vez de gravar dado ruim.",
    ]
    if tem_unidade:
        linhas.append(
            "- **Unidade / códigos**: a unidade de medida da coluna ou o significado "
            "dos códigos; `—` quando o contrato não informa."
        )
    linhas.append(
        "- **Período**: o primeiro e o último período, nas partições do lake, em que a "
        "coluna aparece; `—` quando o dataset não tem partição de período."
    )
    return "\n".join(linhas)


def _section_span(lines: list[str], title: str) -> tuple[int, int] | None:
    """``(linha do título, fim exclusivo)`` da seção ``## title``."""
    start: int | None = None
    in_fence = False
    for i, line in enumerate(lines):
        if _FENCE.match(line):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        match = _H2.match(line)
        if match:
            if start is not None:
                return start, i
            if match.group(1) == title:
                start = i
    return None if start is None else (start, len(lines))


def atualizar_variaveis(pagina_md: str, tabela: str, legenda: str | None = None) -> str:
    """Troca a tabela sob ``## Variáveis`` por ``tabela``, preservando o resto.

    O texto livre antes e depois da tabela, as outras seções e a quebra final da
    página ficam como estão. Sem tabela "Coluna no lake" na seção, ``tabela`` entra
    no fim da seção. Levanta :class:`DocFormatError` se a página não tem a seção.

    Com ``legenda`` (:func:`gerar_legenda_variaveis`), o texto entra logo abaixo do
    título da seção, entre :data:`LEGENDA_INICIO` e :data:`LEGENDA_FIM`: a página que
    já tem o bloco o troca, e a que não tem o ganha, sem mexer na introdução escrita
    à mão. Sem ``legenda`` (o padrão) o bloco, se existir, fica como está.
    """
    texto = _atualizar_tabela_variaveis(pagina_md, tabela)
    return texto if legenda is None else _aplicar_legenda(texto, legenda)


def _aplicar_legenda(pagina_md: str, legenda: str) -> str:
    lines = pagina_md.split("\n")
    span = _section_span(lines, "Variáveis")
    if span is None:  # pragma: no cover - a tabela já exigiu a seção
        raise DocFormatError(["a página não tem a seção '## Variáveis'"])
    start, end = span
    bloco = [LEGENDA_INICIO, "", *legenda.strip("\n").split("\n"), "", LEGENDA_FIM]
    ini = next(
        (i for i in range(start + 1, end) if lines[i].strip() == LEGENDA_INICIO), None
    )
    if ini is not None:
        fim = next(
            (i for i in range(ini + 1, end) if lines[i].strip() == LEGENDA_FIM), None
        )
        if fim is None:
            raise DocFormatError([f"marcador {LEGENDA_FIM} ausente na seção Variáveis"])
        return "\n".join([*lines[:ini], *bloco, *lines[fim + 1 :]])
    resto = lines[start + 1 :]
    if resto and resto[0].strip():
        resto.insert(0, "")
    return "\n".join([*lines[: start + 1], "", *bloco, *resto])


def _atualizar_tabela_variaveis(pagina_md: str, tabela: str) -> str:
    lines = pagina_md.split("\n")
    span = _section_span(lines, "Variáveis")
    if span is None:
        raise DocFormatError(["a página não tem a seção '## Variáveis'"])
    start, end = span
    table_lines = tabela.strip("\n").split("\n")

    first: int | None = None
    in_fence = False
    for i in range(start + 1, end):
        if _FENCE.match(lines[i]):
            in_fence = not in_fence
            continue
        if in_fence or not lines[i].strip().startswith("|"):
            continue
        cells = _split_row(lines[i])
        if cells and cells[0].strip("` ").lower() == VARIABLES_FIRST_COLUMN.lower():
            first = i
            break
    if first is not None:
        last = first
        while last + 1 < end and lines[last + 1].strip().startswith("|"):
            last += 1
        return "\n".join([*lines[:first], *table_lines, *lines[last + 1 :]])

    body_end = end
    while body_end - 1 > start and not lines[body_end - 1].strip():
        body_end -= 1
    head = lines[:body_end]
    if head[-1].strip():
        head.append("")
    tail = lines[body_end:]
    if tail and tail[0].strip():
        tail.insert(0, "")
    return "\n".join([*head, *table_lines, *tail])


def _cell_tipo(text: str) -> str:
    return text.strip().strip("`").strip().lower()


def _conferir_contrato(
    rel_schema: str,
    contrato: ContratoColunas,
    schema: Mapping[str, Any],
    parts: set[str],
    page_text: str,
) -> list[str]:
    """Achados do dataset com contrato (a), (b) e (c) do docstring do módulo."""
    out: list[str] = []
    schema_cols = [str(c["nome"]) for c in schema["colunas"]]
    ignoradas = parts | {c for c in schema_cols if _reservada(c)}
    do_contrato = [c.nome for c in contrato.colunas if c.nome not in ignoradas]
    do_schema = [c for c in schema_cols if c not in ignoradas]
    so_contrato = [c for c in do_contrato if c not in do_schema]
    so_schema = [c for c in do_schema if c not in do_contrato]
    if so_contrato:
        out.append(
            f"colunas do contrato que não estão no esquema {rel_schema}: "
            + ", ".join(so_contrato)
        )
    if so_schema:
        out.append(
            f"colunas do esquema {rel_schema} que não estão no contrato: "
            + ", ".join(so_schema)
        )
    vazias = [c.nome for c in contrato.colunas if not (c.descricao or "").strip()]
    if vazias:
        out.append("colunas do contrato sem descrição: " + ", ".join(vazias))

    table = _variables_rows(page_text)
    if table is None:
        return out
    header, rows = table
    idx = next(
        (i for i, h in enumerate(header) if h.strip("` ").lower() == "tipo"), None
    )
    if idx is None:
        out.append("a tabela de variáveis não tem a coluna 'Tipo'")
        return out
    arrow = {
        str(c["nome"]): [str(t) for t in c.get("tipos", [])] for c in schema["colunas"]
    }
    for row in rows:
        nome = _variable_name(row[0]) if row else ""
        if nome not in arrow or nome in parts or idx >= len(row):
            continue
        escrito = _cell_tipo(row[idx])
        for tipo in arrow[nome]:
            aceitos = tipos_legiveis_do_arrow(tipo)
            if aceitos is None:
                out.append(
                    f"variável {nome!r}: o tipo {tipo!r} do esquema não tem "
                    "equivalente na coluna 'Tipo'"
                )
            elif escrito not in aceitos:
                out.append(
                    f"variável {nome!r}: Tipo {row[idx]!r} não confere com o "
                    f"tipo {tipo!r} do esquema (esperado: "
                    + " ou ".join(sorted(aceitos))
                    + ")"
                )
    return out


def _reservada(nome: str) -> bool:
    return nome == "_origem" or nome.startswith(("geom_", "bbox_"))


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
    docs_dir = Path(docs_dir)
    problems: list[DocProblem] = []

    def err(path: str, msg: str) -> None:
        problems.append(DocProblem(path, msg))

    def warn(path: str, msg: str) -> None:
        problems.append(DocProblem(path, msg, "warning"))

    def new(path: str, msg: str) -> None:
        """Regra nova: aviso por padrão, erro com ``strict``."""
        (err if strict else warn)(path, msg)

    def id_check(path: str, dataset_id: str, collection: str | None) -> None:
        for p in check_dataset_id(
            dataset_id, source_id=source_id, collection=collection, strict=strict
        ):
            new(path, f"identificador ({p.rule}): {p.subject}: {p.message}")

    mapa_contratos: Mapping[str, ContratoColunas] = {}
    try:
        if contratos is None:
            mapa_contratos = contratos_do_repositorio(docs_dir.parent)
        elif isinstance(contratos, Mapping):
            mapa_contratos = contratos
        else:
            mapa_contratos = ler_contratos(contratos)
    except (DocFormatError, ValueError) as exc:
        err("contratos", f"contrato de colunas inválido: {exc}")

    if not (docs_dir / "README.md").is_file():
        err("docs/README.md", "página da fonte ausente")

    datasets_dir = docs_dir / "datasets"
    declared = sorted(set(datasets))
    pages = (
        {p.stem: p for p in datasets_dir.glob("*.md")} if datasets_dir.is_dir() else {}
    )
    for dataset in declared:
        if dataset not in pages:
            err(f"docs/datasets/{dataset}.md", "dataset declarado sem página")
            id_check(f"docs/datasets/{dataset}.md", dataset, None)
    for dataset in sorted(mapa_contratos):
        if dataset not in pages and dataset not in declared:
            err(
                f"docs/datasets/{dataset}.md",
                "contrato de colunas sem página do dataset",
            )

    # Páginas lidas uma vez. Página fora da declaração só é aceita se for
    # ``catalogado`` (conhecido e não coletado).
    parsed: dict[str, tuple[DatasetDocHeader, list[str]]] = {}
    to_check: list[str] = []
    for stem in sorted(pages):
        if stem in declared:
            to_check.append(stem)
            continue
        try:
            header_, titles_ = parse_dataset_page(pages[stem])
        except DocFormatError:
            err(f"docs/datasets/{stem}.md", "página sem dataset correspondente")
            continue
        if header_.catalogado or header_.so_bruto:
            # Fora do lake por definição: o conversor só declara o que grava.
            parsed[stem] = (header_, titles_)
            to_check.append(stem)
        else:
            err(f"docs/datasets/{stem}.md", "página sem dataset correspondente")

    for dataset in to_check:
        page = pages[dataset]
        rel = f"docs/datasets/{page.name}"
        if dataset in parsed:
            header, titles = parsed[dataset]
        else:
            try:
                header, titles = parse_dataset_page(page)
            except DocFormatError as exc:
                for message in exc.problems:
                    err(rel, message)
                id_check(rel, dataset, None)
                continue

        if header.id != dataset:
            err(rel, f"id {header.id!r} diferente do nome do arquivo {dataset!r}")
        if header.fonte != source_id:
            err(rel, f"fonte {header.fonte!r} diferente da fonte {source_id!r}")
        id_check(rel, dataset, header.colecao)

        missing = [s for s in REQUIRED_SECTIONS if s not in titles]
        if missing:
            err(rel, "seções ausentes: " + ", ".join(missing))
        else:
            order = [t for t in titles if t in REQUIRED_SECTIONS]
            if order != list(REQUIRED_SECTIONS):
                err(
                    rel,
                    "seções fora de ordem: esperado "
                    + " > ".join(REQUIRED_SECTIONS)
                    + "; encontrado "
                    + " > ".join(order),
                )
        text = page.read_text(encoding="utf-8")
        if FICHA_MARKER not in text:
            err(rel, f"marcador {FICHA_MARKER} ausente")

        schema_path = datasets_dir / f"{dataset}.schema.json"
        rel_schema = f"docs/datasets/{schema_path.name}"

        if header.catalogado:
            if dataset in declared:
                new(
                    rel,
                    "dataset catalogado declarado pelo conversor; "
                    "catalogado é conhecido e não coletado",
                )
            if schema_path.is_file():
                new(rel_schema, "dataset catalogado não pode ter esquema de referência")
            continue

        if header.so_bruto:
            if dataset in declared:
                new(
                    rel,
                    "dataset so-bruto declarado pelo conversor; o conversor declara "
                    "só o que grava no lake",
                )
            if schema_path.is_file():
                new(rel_schema, "dataset so-bruto não tem esquema de referência")
            continue

        if header.parcial and not header.lake_falta:
            new(rel, "estado parcial sem lake.falta (o que falta converter)")

        if not (header.convertido or header.parcial):
            continue

        # ``parcial`` tem as mesmas verificações de ``convertido``, mas como
        # regra nova: aviso por padrão, erro com ``strict``.
        chk = err if header.convertido else new

        if not schema_path.is_file():
            chk(rel_schema, f"dataset {header.lake_estado} sem esquema de referência")
            continue
        schema, bad = _load_schema(schema_path)
        if schema is None:
            chk(rel_schema, bad or "esquema inválido")
            continue

        if list(header.lake_particoes) != list(schema["particoes"]):
            chk(
                rel,
                f"partições do cabeçalho {header.lake_particoes} diferentes das do "
                f"esquema {schema['particoes']}",
            )

        schema_cols = [str(c["nome"]) for c in schema["colunas"]]
        if header.lake_colunas is not None and header.lake_colunas != len(schema_cols):
            warn(
                rel,
                f"lake.colunas={header.lake_colunas}, mas o esquema tem "
                f"{len(schema_cols)} colunas",
            )

        contrato = mapa_contratos.get(dataset)
        reservadas = (
            {c for c in schema_cols if _reservada(c)} if contrato is not None else set()
        )

        documented = parse_variables_table(text)
        if documented is None:
            if "Variáveis" in titles:
                chk(
                    rel,
                    f"seção Variáveis sem tabela cuja primeira coluna é "
                    f"'{VARIABLES_FIRST_COLUMN}'",
                )
        else:
            parts = set(schema["particoes"]) | set(header.lake_particoes)
            expected = [
                c for c in schema_cols if c not in parts and c not in reservadas
            ]
            documented, trimmed = _match_trimmed_names(documented, schema_cols)
            for written, exact in trimmed:
                warn(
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
                    "variáveis do dicionário que não estão no esquema: "
                    + ", ".join(extra),
                )

        if contrato is not None:
            parts_contrato = set(schema["particoes"]) | set(header.lake_particoes)
            for message in _conferir_contrato(
                rel_schema, contrato, schema, parts_contrato, text
            ):
                err(rel, message)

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
            warn(
                rel,
                "unidades_de_medida não cobre colunas numéricas: "
                + ", ".join(unmeasured),
            )

    if datasets_dir.is_dir():
        for schema_file in sorted(datasets_dir.glob("*.schema.json")):
            stem = schema_file.name.removesuffix(".schema.json")
            if stem not in pages:
                new(
                    f"docs/datasets/{schema_file.name}",
                    "esquema de referência sem página correspondente",
                )
    return problems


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
