"""Caracterização de ``_validate`` e ``check_fetcher_docs`` (quantilica.core.docs).

Fixa o comportamento atual, inclusive o estranho, antes de dividir as duas
funções: o que cada uma aceita, recusa e escreve (texto e ordem das mensagens).
Os valores esperados foram gravados da implementação anterior à divisão; não são
a especificação, só a prova de que a divisão não mudou nada.
"""

from __future__ import annotations

import copy
import datetime
import json
from pathlib import Path
from typing import Any

import pytest

from quantilica.core import docs
from quantilica.core.docs import check_fetcher_docs

# --- _validate: o cabeçalho, campo a campo ------------------------------------

BASE: dict[str, Any] = {
    "dataset": {
        "id": "vendas",
        "fonte": "alfa",
        "titulo": "Vendas",
        "resumo": "Vendas.",
        "orgao": "Org",
        "pagina_oficial": "https://x",
        "licenca": "CC",
        "periodicidade": "mensal",
        "cobertura": {"inicio": "2020-01", "fim": "em-curso"},
        "unidade": "uma venda",
        "granularidade": {"espacial": "Brasil", "temporal": "mês"},
        "formato_bruto": "CSV",
        "lake": {
            "estado": "convertido",
            "particoes": ["ano"],
            "chave": ["id"],
            "colunas": 3,
        },
        "dados_pessoais": "nenhum",
        "eras": [],
        "revisado_em": "2026-11-07",
        "versao_fetcher": "1.0.0",
    }
}
_DEL = object()
_LAKE = {"particoes": [], "chave": [], "colunas": 1}
_DATA = datetime.date(2020, 1, 1)


def _mod(**campos: Any) -> dict[str, Any]:
    """``BASE`` com campos trocados (``a__b`` entra em ``a`` -> ``b``)."""
    data = copy.deepcopy(BASE)
    for chave, valor in campos.items():
        *caminho, ultimo = chave.split("__")
        alvo = data["dataset"]
        for parte in caminho:
            alvo = alvo[parte]
        if valor is _DEL:
            alvo.pop(ultimo, None)
        else:
            alvo[ultimo] = valor
    return data


CASOS: dict[str, Any] = {
    "valido": BASE,
    "nao_dict": [1],
    "sem_dataset": {"x": 1},
    "dataset_nao_dict": {"dataset": "x"},
    "vazio": {"dataset": {}},
    "id_nulo": _mod(id=None),
    "orgao_nulo_ok": _mod(orgao=None),
    "id_dict": _mod(id={"a": 1}),
    "id_lista": _mod(id=["a"]),
    "id_vazio": _mod(id="  "),
    "id_numero": _mod(id=123),
    "colecao": _mod(colecao=" c "),
    "colecao_vazia": _mod(colecao=""),
    "cob_nao_dict": _mod(cobertura="x"),
    "cob_sem_chaves": _mod(cobertura={}),
    "cob_inicio_ruim": _mod(cobertura={"inicio": "20-1", "fim": "2021"}),
    "cob_inicio_nulo": _mod(cobertura={"inicio": None, "fim": "2021"}),
    "cob_fim_ruim": _mod(cobertura={"inicio": "2020", "fim": "x"}),
    "cob_fim_nulo": _mod(cobertura={"inicio": "2020", "fim": None}),
    "cob_fim_data": _mod(cobertura={"inicio": _DATA, "fim": "2021-12"}),
    "gran_nao_dict": _mod(granularidade="x"),
    "gran_sem_chave": _mod(granularidade={"espacial": "x"}),
    "gran_extra": _mod(granularidade={"espacial": 1, "temporal": 2, "z": 3}),
    "lake_nao_dict": _mod(lake="x"),
    "lake_vazio": _mod(lake={}),
    "lake_estado_ruim": _mod(lake={"estado": "pronto", **_LAKE}),
    "lake_estado_nulo": _mod(lake={"estado": None, **_LAKE}),
    "lake_falta_ok": _mod(lake={"estado": "parcial", **_LAKE, "falta": " x "}),
    "lake_falta_dict": _mod(lake={"estado": "parcial", **_LAKE, "falta": {"a": 1}}),
    "lake_falta_vazia": _mod(lake={"estado": "parcial", **_LAKE, "falta": " "}),
    "lake_part_nulo_conv": _mod(
        lake={"estado": "convertido", "particoes": None, "chave": None, "colunas": 1}
    ),
    "lake_part_nulo_catalogado": _mod(
        lake={"estado": "catalogado", "particoes": None, "chave": None, "colunas": None}
    ),
    "lake_part_nao_lista": _mod(
        lake={"estado": "convertido", "particoes": "ano", "chave": [1], "colunas": 1}
    ),
    "lake_colunas_nulo_conv": _mod(
        lake={"estado": "convertido", "particoes": [], "chave": [], "colunas": None}
    ),
    "lake_colunas_bool": _mod(
        lake={"estado": "convertido", "particoes": [], "chave": [], "colunas": True}
    ),
    "lake_colunas_texto": _mod(
        lake={"estado": "convertido", "particoes": [], "chave": [], "colunas": "3"}
    ),
    "um_ok": _mod(unidades_de_medida={"a": 1, 2: "b"}),
    "um_ruim": _mod(unidades_de_medida=["a"]),
    "um_nulo": _mod(unidades_de_medida=None),
    "dp_lista": _mod(
        dados_pessoais=[
            {"coluna": "n", "categoria": "nome"},
            {"coluna": 1, "categoria": 2},
        ]
    ),
    "dp_item_ruim": _mod(
        dados_pessoais=[{"coluna": "n"}, {"coluna": "x", "categoria": "y"}]
    ),
    "dp_item_nao_dict": _mod(dados_pessoais=["x"]),
    "dp_ruim": _mod(dados_pessoais="todos"),
    "dp_lista_vazia": _mod(dados_pessoais=[]),
    "dp_ausente": _mod(dados_pessoais=_DEL),
    "eras_ok": _mod(
        eras=[
            {"desde": "2022-01", "mudanca": "novo"},
            {"desde": datetime.date(2023, 1, 1), "mudanca": "x"},
        ]
    ),
    "eras_nao_lista": _mod(eras={}),
    "eras_item_ruim": _mod(
        eras=[
            {"desde": "2022-01", "mudanca": "novo"},
            {"desde": "2022-13", "mudanca": "x"},
            {"desde": "x"},
        ]
    ),
    "eras_item_nao_dict": _mod(eras=["x"]),
    "eras_sem_mudanca": _mod(eras=[{"desde": "2022-01"}]),
    "rev_ruim": _mod(revisado_em="ontem"),
    "rev_nulo": _mod(revisado_em=None),
    "rev_data": _mod(revisado_em=datetime.date(2026, 1, 2)),
    "rev_datetime": _mod(revisado_em=datetime.datetime(2026, 1, 2, 3, 4)),
    "rev_ausente": _mod(revisado_em=_DEL),
    "varios": _mod(
        id=None,
        cobertura="x",
        granularidade=3,
        lake=[],
        unidades_de_medida=3,
        dados_pessoais=3,
        eras=3,
        revisado_em="x",
    ),
}

CABECALHO_BASE = {
    "id": "vendas",
    "fonte": "alfa",
    "titulo": "Vendas",
    "resumo": "Vendas.",
    "orgao": "Org",
    "pagina_oficial": "https://x",
    "licenca": "CC",
    "periodicidade": "mensal",
    "cobertura_inicio": "2020-01",
    "cobertura_fim": "em-curso",
    "unidade": "uma venda",
    "granularidade_espacial": "Brasil",
    "granularidade_temporal": "mês",
    "formato_bruto": "CSV",
    "lake_estado": "convertido",
    "lake_particoes": ["ano"],
    "lake_chave": ["id"],
    "lake_colunas": 3,
    "unidades_de_medida": None,
    "dados_pessoais": None,
    "eras": [],
    "revisado_em": "2026-11-07",
    "versao_fetcher": "1.0.0",
    "colecao": None,
    "lake_falta": None,
}

CABECALHO = {
    "valido": {},
    "nao_dict": None,
    "sem_dataset": None,
    "dataset_nao_dict": None,
    "vazio": None,
    "id_nulo": None,
    "orgao_nulo_ok": {"orgao": None},
    "id_dict": None,
    "id_lista": None,
    "id_vazio": None,
    "id_numero": {"id": "123"},
    "colecao": {"colecao": "c"},
    "colecao_vazia": None,
    "cob_nao_dict": None,
    "cob_sem_chaves": None,
    "cob_inicio_ruim": None,
    "cob_inicio_nulo": None,
    "cob_fim_ruim": None,
    "cob_fim_nulo": None,
    "cob_fim_data": None,
    "gran_nao_dict": None,
    "gran_sem_chave": None,
    "gran_extra": {"granularidade_espacial": "1", "granularidade_temporal": "2"},
    "lake_nao_dict": None,
    "lake_vazio": None,
    "lake_estado_ruim": None,
    "lake_estado_nulo": None,
    "lake_falta_ok": {
        "lake_estado": "parcial",
        "lake_particoes": [],
        "lake_chave": [],
        "lake_colunas": 1,
        "lake_falta": "x",
    },
    "lake_falta_dict": None,
    "lake_falta_vazia": None,
    "lake_part_nulo_conv": None,
    "lake_part_nulo_catalogado": {
        "lake_estado": "catalogado",
        "lake_particoes": [],
        "lake_chave": [],
        "lake_colunas": None,
    },
    "lake_part_nao_lista": None,
    "lake_colunas_nulo_conv": None,
    "lake_colunas_bool": None,
    "lake_colunas_texto": None,
    "um_ok": {"unidades_de_medida": {"a": "1", "2": "b"}},
    "um_ruim": None,
    "um_nulo": {},
    "dp_lista": {
        "dados_pessoais": [
            {"coluna": "n", "categoria": "nome"},
            {"coluna": "1", "categoria": "2"},
        ]
    },
    "dp_item_ruim": None,
    "dp_item_nao_dict": None,
    "dp_ruim": None,
    "dp_lista_vazia": None,
    "dp_ausente": None,
    "eras_ok": None,
    "eras_nao_lista": None,
    "eras_item_ruim": None,
    "eras_item_nao_dict": None,
    "eras_sem_mudanca": None,
    "rev_ruim": None,
    "rev_nulo": None,
    "rev_data": {"revisado_em": "2026-01-02"},
    "rev_datetime": {"revisado_em": "2026-01-02"},
    "rev_ausente": None,
    "varios": None,
}

PROBLEMAS = {
    "valido": [],
    "nao_dict": ["o cabeçalho não tem a chave 'dataset:' com os campos"],
    "sem_dataset": ["o cabeçalho não tem a chave 'dataset:' com os campos"],
    "dataset_nao_dict": ["o cabeçalho não tem a chave 'dataset:' com os campos"],
    "vazio": [
        "campo obrigatório ausente: id",
        "campo obrigatório ausente: fonte",
        "campo obrigatório ausente: titulo",
        "campo obrigatório ausente: resumo",
        "campo obrigatório ausente: orgao",
        "campo obrigatório ausente: pagina_oficial",
        "campo obrigatório ausente: licenca",
        "campo obrigatório ausente: periodicidade",
        "campo obrigatório ausente: cobertura",
        "campo obrigatório ausente: unidade",
        "campo obrigatório ausente: granularidade",
        "campo obrigatório ausente: formato_bruto",
        "campo obrigatório ausente: lake",
        "campo obrigatório ausente: dados_pessoais",
        "campo obrigatório ausente: eras",
        "campo obrigatório ausente: revisado_em",
        "campo obrigatório ausente: versao_fetcher",
    ],
    "id_nulo": ["id: não pode ser nulo"],
    "orgao_nulo_ok": [],
    "id_dict": ["id: deve ser um texto não vazio"],
    "id_lista": ["id: deve ser um texto não vazio"],
    "id_vazio": ["id: deve ser um texto não vazio"],
    "id_numero": [],
    "colecao": [],
    "colecao_vazia": ["colecao: deve ser um texto não vazio"],
    "cob_nao_dict": ["cobertura: deve ter 'inicio' e 'fim'"],
    "cob_sem_chaves": ["cobertura.inicio: ausente", "cobertura.fim: ausente"],
    "cob_inicio_ruim": ["cobertura.inicio: '20-1' não é AAAA-MM ou AAAA"],
    "cob_inicio_nulo": ["cobertura.inicio: None não é AAAA-MM ou AAAA"],
    "cob_fim_ruim": ["cobertura.fim: 'x' não é AAAA-MM, AAAA nem 'em-curso'"],
    "cob_fim_nulo": ["cobertura.fim: None não é AAAA-MM, AAAA nem 'em-curso'"],
    "cob_fim_data": ["cobertura.inicio: '2020-01-01' não é AAAA-MM ou AAAA"],
    "gran_nao_dict": ["granularidade: deve ter 'espacial' e 'temporal'"],
    "gran_sem_chave": ["granularidade: deve ter 'espacial' e 'temporal'"],
    "gran_extra": [],
    "lake_nao_dict": ["lake: deve ter estado, particoes, chave e colunas"],
    "lake_vazio": [
        "lake.estado: ausente",
        "lake.particoes: ausente",
        "lake.chave: ausente",
        "lake.colunas: ausente",
    ],
    "lake_estado_ruim": [
        "lake.estado: 'pronto' fora de convertido, parcial, so-bruto, catalogado"
    ],
    "lake_estado_nulo": [
        "lake.estado: '' fora de convertido, parcial, so-bruto, catalogado"
    ],
    "lake_falta_ok": [],
    "lake_falta_dict": ["lake.falta: deve ser um texto não vazio"],
    "lake_falta_vazia": ["lake.falta: deve ser um texto não vazio"],
    "lake_part_nulo_conv": [
        "lake.particoes: deve ser uma lista",
        "lake.chave: deve ser uma lista",
    ],
    "lake_part_nulo_catalogado": [],
    "lake_part_nao_lista": [
        "lake.particoes: deve ser uma lista de nomes",
        "lake.chave: deve ser uma lista de nomes",
    ],
    "lake_colunas_nulo_conv": ["lake.colunas: deve ser um inteiro"],
    "lake_colunas_bool": ["lake.colunas: deve ser um inteiro"],
    "lake_colunas_texto": ["lake.colunas: deve ser um inteiro"],
    "um_ok": [],
    "um_ruim": ["unidades_de_medida: deve ser coluna -> unidade"],
    "um_nulo": [],
    "dp_lista": [],
    "dp_item_ruim": ["dados_pessoais: cada item deve ter 'coluna' e 'categoria'"],
    "dp_item_nao_dict": ["dados_pessoais: cada item deve ter 'coluna' e 'categoria'"],
    "dp_ruim": ["dados_pessoais: use 'nenhum' ou a lista de {coluna, categoria}"],
    "dp_lista_vazia": [
        "dados_pessoais: use 'nenhum' ou a lista de {coluna, categoria}"
    ],
    "dp_ausente": ["campo obrigatório ausente: dados_pessoais"],
    "eras_ok": ["eras: cada item deve ter 'desde' (AAAA-MM) e 'mudanca'"],
    "eras_nao_lista": ["eras: deve ser uma lista (vazia se não houver quebras)"],
    "eras_item_ruim": ["eras: cada item deve ter 'desde' (AAAA-MM) e 'mudanca'"],
    "eras_item_nao_dict": ["eras: cada item deve ter 'desde' (AAAA-MM) e 'mudanca'"],
    "eras_sem_mudanca": ["eras: cada item deve ter 'desde' (AAAA-MM) e 'mudanca'"],
    "rev_ruim": ["revisado_em: 'ontem' não é AAAA-MM-DD"],
    "rev_nulo": ["revisado_em: None não é AAAA-MM-DD"],
    "rev_data": [],
    "rev_datetime": [],
    "rev_ausente": ["campo obrigatório ausente: revisado_em"],
    "varios": [
        "id: não pode ser nulo",
        "cobertura: deve ter 'inicio' e 'fim'",
        "granularidade: deve ter 'espacial' e 'temporal'",
        "lake: deve ter estado, particoes, chave e colunas",
        "unidades_de_medida: deve ser coluna -> unidade",
        "dados_pessoais: use 'nenhum' ou a lista de {coluna, categoria}",
        "eras: deve ser uma lista (vazia se não houver quebras)",
        "revisado_em: 'x' não é AAAA-MM-DD",
    ],
}


def _campos(header: docs.DatasetDocHeader) -> dict[str, Any]:
    campos = dict(vars(header))
    campos.pop("raw")
    return campos


@pytest.mark.parametrize("caso", list(CASOS))
def test_validate_devolve_cabecalho_e_problemas(caso: str) -> None:
    header, problems = docs._validate(CASOS[caso])
    assert problems == PROBLEMAS[caso]
    if CABECALHO[caso] is None:
        assert header is None
    else:
        assert header is not None
        esperado = {**CABECALHO_BASE, **CABECALHO[caso]}
        assert _campos(header) == esperado
        assert header.raw is CASOS[caso]["dataset"]


# --- check_fetcher_docs: o relatório inteiro, na ordem ------------------------

_CABECALHO = """\
---
dataset:
  id: {id}
  fonte: {fonte}
  titulo: T
  resumo: R.
  orgao: O
  pagina_oficial: https://x
  licenca: CC
  periodicidade: mensal
  cobertura: {{inicio: 2020-01, fim: em-curso}}
  unidade: uma linha
  granularidade: {{espacial: Brasil, temporal: mês}}
  formato_bruto: CSV
  lake: {{estado: {estado}, particoes: {particoes}, chave: [k],
    colunas: {colunas}{falta}}}
{colecao}  unidades_de_medida: {unidades}
  dados_pessoais: nenhum
  eras: []
  revisado_em: 2026-11-07
  versao_fetcher: 1.0.0
---
"""

_CONTRATO = """\
[dataset]
id = "{id}"

[[coluna]]
nome = "id"
tipo = "int64"
descricao = "Identificador."

[[coluna]]
nome = "valor"
tipo = "float64"
descricao = ""

[[coluna]]
nome = "uf"
tipo = "string"
descricao = "Estado."
"""


def _pagina(
    *,
    secoes: tuple[str, ...] = docs.REQUIRED_SECTIONS,
    marcador: bool = True,
    tabela: str | None = None,
    falta: str = "",
    colecao: str = "",
    **cabecalho: Any,
) -> str:
    padrao = {
        "id": "vendas",
        "fonte": "alfa",
        "estado": "convertido",
        "particoes": "[ano]",
        "colunas": 3,
        "unidades": "{}",
    }
    texto = _CABECALHO.format(
        falta=f', falta: "{falta}"' if falta else "",
        colecao=f"  colecao: {colecao}\n" if colecao else "",
        **{**padrao, **cabecalho},
    )
    for secao in secoes:
        texto += f"\n## {secao}\n\n"
        if secao == "Ficha técnica" and marcador:
            texto += "<!-- gerado:ficha -->\n"
        if secao == "Variáveis" and tabela is not None:
            texto += tabela
    return texto


def _tabela(*nomes: str, tipo: str = "inteiro") -> str:
    linhas = "".join(f"| `{n}` | {tipo} |\n" for n in nomes)
    return "| Coluna no lake | Tipo |\n|---|---|\n" + linhas


def _esquema(particoes: list[str], *colunas: tuple[str, str]) -> dict[str, Any]:
    return {
        "particoes": particoes,
        "colunas": [{"nome": n, "tipos": [t]} for n, t in colunas],
    }


def _monta(
    raiz: Path,
    paginas: dict[str, str],
    esquemas: dict[str, Any],
    *,
    readme: bool = True,
) -> Path:
    pasta = raiz / "docs"
    (pasta / "datasets").mkdir(parents=True)
    if readme:
        (pasta / "README.md").write_text("# Alfa\n", encoding="utf-8")
    for nome, texto in paginas.items():
        (pasta / "datasets" / f"{nome}.md").write_text(texto, encoding="utf-8")
    for nome, esquema in esquemas.items():
        texto = esquema if isinstance(esquema, str) else json.dumps(esquema)
        (pasta / "datasets" / f"{nome}.schema.json").write_text(texto, encoding="utf-8")
    return pasta


def _contratos(raiz: Path, *ids: str) -> dict[str, Any]:
    pasta = raiz / "contratos"
    pasta.mkdir()
    for id_ in ids:
        texto = _CONTRATO.format(id=id_)
        (pasta / f"{id_}.columns.toml").write_text(texto, encoding="utf-8")
    return docs.ler_contratos(pasta)


def _cenario_completo(raiz: Path) -> tuple[Path, list[str], dict[str, Any]]:
    """Um repositório com quase todos os defeitos que a verificação conhece."""
    vendas = _pagina(
        particoes="[ano]",
        colunas=5,
        tabela=_tabela("id", " valor", "fantasma", "ano", tipo="texto"),
    )
    paginas = {
        "vendas": vendas,
        "secoes": _pagina(
            id="secoes",
            secoes=("Resumo", "Variáveis", "Exemplos"),
            marcador=False,
            tabela=_tabela("k"),
        ),
        "ordem": _pagina(
            id="ordem",
            secoes=(
                "Resumo",
                "Origem e coleta",
                "Ficha técnica",
                "Conteúdo",
                "Variáveis",
                "No lake",
                "Cuidados de uso",
                "Exemplos",
                "Referências",
            ),
            tabela=_tabela("k"),
        ),
        "parc": _pagina(id="parc", estado="parcial", unidades="{k: u}"),
        "cat": _pagina(id="cat", estado="catalogado"),
        "bruto": _pagina(id="bruto", estado="so-bruto"),
        "diverge": _pagina(id="outro", fonte="beta", estado="so-bruto"),
        "solto": _pagina(id="solto"),
        "quebrada": "sem cabeçalho\n",
        "decl_quebrada": "---\ndataset: 3\n---\n",
        "esq_ruim": _pagina(id="esq_ruim"),
        "esq_forma": _pagina(id="esq_forma", estado="parcial", falta="resto"),
        "sem_variaveis": _pagina(
            id="sem_variaveis",
            secoes=tuple(s for s in docs.REQUIRED_SECTIONS if s != "Variáveis"),
        ),
        "sem_tabela": _pagina(id="sem_tabela", tabela="texto sem tabela\n"),
        "colecao_ok": _pagina(
            id="colecao_ok", colecao="colecao", estado="so-bruto", fonte="alfa"
        ),
    }
    esquemas: dict[str, Any] = {
        "vendas": _esquema(
            ["ano", "mes"],
            ("id", "int64"),
            ("valor", "double"),
            ("uf", "string"),
            ("qtd", "int32"),
        ),
        "secoes": _esquema(["ano"], ("k", "int64")),
        "ordem": _esquema(["ano"], ("k", "int64")),
        "cat": _esquema([], ("k", "int64")),
        "bruto": _esquema([], ("k", "int64")),
        "sem_variaveis": _esquema([], ("k", "int64")),
        "sem_tabela": _esquema(["ano"], ("k", "int64")),
        "esq_ruim": "{não é json",
        "esq_forma": {"particoes": "ano", "colunas": []},
        "orfao": _esquema([], ("k", "int64")),
    }
    declarados = [
        "vendas",
        "secoes",
        "ordem",
        "parc",
        "cat",
        "bruto",
        "diverge",
        "decl_quebrada",
        "esq_ruim",
        "esq_forma",
        "sem_variaveis",
        "sem_tabela",
        "Ausente_Id",
        "vendas",
    ]
    pasta = _monta(raiz, paginas, esquemas, readme=False)
    contratos = _contratos(raiz, "vendas", "sem_pagina")
    return pasta, declarados, contratos


def _linhas(problemas: list[docs.DocProblem]) -> list[str]:
    return [str(p) for p in problemas]


RELATORIO_PADRAO = [
    "[ERRO] docs/README.md: página da fonte ausente",
    "[ERRO] docs/datasets/Ausente_Id.md: dataset declarado sem página",
    "[AVISO] docs/datasets/Ausente_Id.md: identificador (gramatica): Ausente_Id: fora "
    "da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/sem_pagina.md: contrato de colunas sem página do dataset",
    "[ERRO] docs/datasets/quebrada.md: página sem dataset correspondente",
    "[ERRO] docs/datasets/solto.md: página sem dataset correspondente",
    "[AVISO] docs/datasets/bruto.md: dataset so-bruto declarado pelo conversor; o "
    "conversor declara só o que grava no lake",
    "[AVISO] docs/datasets/bruto.schema.json: dataset so-bruto não tem esquema de "
    "referência",
    "[AVISO] docs/datasets/cat.md: dataset catalogado declarado pelo conversor; "
    "catalogado é conhecido e não coletado",
    "[AVISO] docs/datasets/cat.schema.json: dataset catalogado não pode ter esquema "
    "de referência",
    "[AVISO] docs/datasets/colecao_ok.md: identificador (gramatica): colecao_ok: fora "
    "da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[AVISO] docs/datasets/colecao_ok.md: identificador (colecao): colecao_ok: não "
    "começa por 'colecao-' (nem é a própria coleção)",
    "[ERRO] docs/datasets/decl_quebrada.md: o cabeçalho não tem a chave 'dataset:' "
    "com os campos",
    "[AVISO] docs/datasets/decl_quebrada.md: identificador (gramatica): "
    "decl_quebrada: fora da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e "
    "hífen)",
    "[ERRO] docs/datasets/diverge.md: id 'outro' diferente do nome do arquivo "
    "'diverge'",
    "[ERRO] docs/datasets/diverge.md: fonte 'beta' diferente da fonte 'alfa'",
    "[AVISO] docs/datasets/diverge.md: dataset so-bruto declarado pelo conversor; o "
    "conversor declara só o que grava no lake",
    "[AVISO] docs/datasets/esq_forma.md: identificador (gramatica): esq_forma: fora "
    "da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[AVISO] docs/datasets/esq_forma.schema.json: esquema fora do formato "
    "(particoes/colunas)",
    "[AVISO] docs/datasets/esq_ruim.md: identificador (gramatica): esq_ruim: fora da "
    "gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/esq_ruim.schema.json: esquema ilegível: Expecting property "
    "name enclosed in double quotes: line 1 column 2 (char 1)",
    "[ERRO] docs/datasets/ordem.md: seções fora de ordem: esperado Resumo > Ficha "
    "técnica > Origem e coleta > Conteúdo > Variáveis > No lake > Cuidados de uso > "
    "Exemplos > Referências; encontrado Resumo > Origem e coleta > Ficha técnica > "
    "Conteúdo > Variáveis > No lake > Cuidados de uso > Exemplos > Referências",
    "[AVISO] docs/datasets/ordem.md: lake.colunas=3, mas o esquema tem 1 colunas",
    "[AVISO] docs/datasets/parc.md: estado parcial sem lake.falta (o que falta "
    "converter)",
    "[AVISO] docs/datasets/parc.schema.json: dataset parcial sem esquema de referência",
    "[ERRO] docs/datasets/secoes.md: seções ausentes: Ficha técnica, Origem e coleta, "
    "Conteúdo, No lake, Cuidados de uso, Referências",
    "[ERRO] docs/datasets/secoes.md: marcador <!-- gerado:ficha --> ausente",
    "[AVISO] docs/datasets/secoes.md: lake.colunas=3, mas o esquema tem 1 colunas",
    "[AVISO] docs/datasets/sem_tabela.md: identificador (gramatica): sem_tabela: fora "
    "da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[AVISO] docs/datasets/sem_tabela.md: lake.colunas=3, mas o esquema tem 1 colunas",
    "[ERRO] docs/datasets/sem_tabela.md: seção Variáveis sem tabela cuja primeira "
    "coluna é 'Coluna no lake'",
    "[AVISO] docs/datasets/sem_variaveis.md: identificador (gramatica): "
    "sem_variaveis: fora da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e "
    "hífen)",
    "[ERRO] docs/datasets/sem_variaveis.md: seções ausentes: Variáveis",
    "[ERRO] docs/datasets/sem_variaveis.md: partições do cabeçalho ['ano'] diferentes "
    "das do esquema []",
    "[AVISO] docs/datasets/sem_variaveis.md: lake.colunas=3, mas o esquema tem 1 "
    "colunas",
    "[ERRO] docs/datasets/vendas.md: partições do cabeçalho ['ano'] diferentes das do "
    "esquema ['ano', 'mes']",
    "[AVISO] docs/datasets/vendas.md: lake.colunas=5, mas o esquema tem 4 colunas",
    "[AVISO] docs/datasets/vendas.md: variável ' valor' difere do nome exato da "
    "coluna no lake, 'valor', só pelos espaços das pontas; escreva `valor` (entre "
    "crases, sem espaço a mais ou a menos) na tabela de variáveis",
    "[ERRO] docs/datasets/vendas.md: colunas do esquema fora do dicionário: uf, qtd",
    "[ERRO] docs/datasets/vendas.md: variáveis do dicionário que não estão no "
    "esquema: fantasma",
    "[ERRO] docs/datasets/vendas.md: colunas do esquema "
    "docs/datasets/vendas.schema.json que não estão no contrato: qtd",
    "[ERRO] docs/datasets/vendas.md: colunas do contrato sem descrição: valor",
    "[ERRO] docs/datasets/vendas.md: variável 'id': Tipo 'texto' não confere com o "
    "tipo 'int64' do esquema (esperado: inteiro)",
    "[AVISO] docs/datasets/vendas.md: unidades_de_medida não cobre colunas numéricas: "
    "id, valor, qtd",
    "[AVISO] docs/datasets/orfao.schema.json: esquema de referência sem página "
    "correspondente",
]

RELATORIO_ESTRITO = [
    "[ERRO] docs/README.md: página da fonte ausente",
    "[ERRO] docs/datasets/Ausente_Id.md: dataset declarado sem página",
    "[ERRO] docs/datasets/Ausente_Id.md: identificador (gramatica): Ausente_Id: fora "
    "da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/sem_pagina.md: contrato de colunas sem página do dataset",
    "[ERRO] docs/datasets/quebrada.md: página sem dataset correspondente",
    "[ERRO] docs/datasets/solto.md: página sem dataset correspondente",
    "[ERRO] docs/datasets/bruto.md: dataset so-bruto declarado pelo conversor; o "
    "conversor declara só o que grava no lake",
    "[ERRO] docs/datasets/bruto.schema.json: dataset so-bruto não tem esquema de "
    "referência",
    "[ERRO] docs/datasets/cat.md: dataset catalogado declarado pelo conversor; "
    "catalogado é conhecido e não coletado",
    "[ERRO] docs/datasets/cat.schema.json: dataset catalogado não pode ter esquema de "
    "referência",
    "[ERRO] docs/datasets/colecao_ok.md: identificador (gramatica): colecao_ok: fora "
    "da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/colecao_ok.md: identificador (colecao): colecao_ok: não "
    "começa por 'colecao-' (nem é a própria coleção)",
    "[ERRO] docs/datasets/decl_quebrada.md: o cabeçalho não tem a chave 'dataset:' "
    "com os campos",
    "[ERRO] docs/datasets/decl_quebrada.md: identificador (gramatica): decl_quebrada: "
    "fora da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/diverge.md: id 'outro' diferente do nome do arquivo "
    "'diverge'",
    "[ERRO] docs/datasets/diverge.md: fonte 'beta' diferente da fonte 'alfa'",
    "[ERRO] docs/datasets/diverge.md: dataset so-bruto declarado pelo conversor; o "
    "conversor declara só o que grava no lake",
    "[ERRO] docs/datasets/esq_forma.md: identificador (gramatica): esq_forma: fora da "
    "gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/esq_forma.schema.json: esquema fora do formato "
    "(particoes/colunas)",
    "[ERRO] docs/datasets/esq_ruim.md: identificador (gramatica): esq_ruim: fora da "
    "gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/esq_ruim.schema.json: esquema ilegível: Expecting property "
    "name enclosed in double quotes: line 1 column 2 (char 1)",
    "[ERRO] docs/datasets/ordem.md: seções fora de ordem: esperado Resumo > Ficha "
    "técnica > Origem e coleta > Conteúdo > Variáveis > No lake > Cuidados de uso > "
    "Exemplos > Referências; encontrado Resumo > Origem e coleta > Ficha técnica > "
    "Conteúdo > Variáveis > No lake > Cuidados de uso > Exemplos > Referências",
    "[AVISO] docs/datasets/ordem.md: lake.colunas=3, mas o esquema tem 1 colunas",
    "[ERRO] docs/datasets/parc.md: estado parcial sem lake.falta (o que falta "
    "converter)",
    "[ERRO] docs/datasets/parc.schema.json: dataset parcial sem esquema de referência",
    "[ERRO] docs/datasets/secoes.md: seções ausentes: Ficha técnica, Origem e coleta, "
    "Conteúdo, No lake, Cuidados de uso, Referências",
    "[ERRO] docs/datasets/secoes.md: marcador <!-- gerado:ficha --> ausente",
    "[AVISO] docs/datasets/secoes.md: lake.colunas=3, mas o esquema tem 1 colunas",
    "[ERRO] docs/datasets/sem_tabela.md: identificador (gramatica): sem_tabela: fora "
    "da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[AVISO] docs/datasets/sem_tabela.md: lake.colunas=3, mas o esquema tem 1 colunas",
    "[ERRO] docs/datasets/sem_tabela.md: seção Variáveis sem tabela cuja primeira "
    "coluna é 'Coluna no lake'",
    "[ERRO] docs/datasets/sem_variaveis.md: identificador (gramatica): sem_variaveis: "
    "fora da gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
    "[ERRO] docs/datasets/sem_variaveis.md: seções ausentes: Variáveis",
    "[ERRO] docs/datasets/sem_variaveis.md: partições do cabeçalho ['ano'] diferentes "
    "das do esquema []",
    "[AVISO] docs/datasets/sem_variaveis.md: lake.colunas=3, mas o esquema tem 1 "
    "colunas",
    "[ERRO] docs/datasets/vendas.md: partições do cabeçalho ['ano'] diferentes das do "
    "esquema ['ano', 'mes']",
    "[AVISO] docs/datasets/vendas.md: lake.colunas=5, mas o esquema tem 4 colunas",
    "[AVISO] docs/datasets/vendas.md: variável ' valor' difere do nome exato da "
    "coluna no lake, 'valor', só pelos espaços das pontas; escreva `valor` (entre "
    "crases, sem espaço a mais ou a menos) na tabela de variáveis",
    "[ERRO] docs/datasets/vendas.md: colunas do esquema fora do dicionário: uf, qtd",
    "[ERRO] docs/datasets/vendas.md: variáveis do dicionário que não estão no "
    "esquema: fantasma",
    "[ERRO] docs/datasets/vendas.md: colunas do esquema "
    "docs/datasets/vendas.schema.json que não estão no contrato: qtd",
    "[ERRO] docs/datasets/vendas.md: colunas do contrato sem descrição: valor",
    "[ERRO] docs/datasets/vendas.md: variável 'id': Tipo 'texto' não confere com o "
    "tipo 'int64' do esquema (esperado: inteiro)",
    "[AVISO] docs/datasets/vendas.md: unidades_de_medida não cobre colunas numéricas: "
    "id, valor, qtd",
    "[ERRO] docs/datasets/orfao.schema.json: esquema de referência sem página "
    "correspondente",
]


def test_relatorio_completo_padrao(tmp_path: Path) -> None:
    pasta, declarados, contratos = _cenario_completo(tmp_path)
    problemas = check_fetcher_docs(pasta, declarados, "alfa", contratos=contratos)
    assert _linhas(problemas) == RELATORIO_PADRAO


def test_relatorio_completo_estrito(tmp_path: Path) -> None:
    pasta, declarados, contratos = _cenario_completo(tmp_path)
    problemas = check_fetcher_docs(
        pasta, declarados, "alfa", strict=True, contratos=contratos
    )
    assert _linhas(problemas) == RELATORIO_ESTRITO


def test_assert_fetcher_docs_lista_so_os_erros_na_ordem(tmp_path: Path) -> None:
    pasta, declarados, contratos = _cenario_completo(tmp_path)
    with pytest.raises(AssertionError) as exc:
        docs.assert_fetcher_docs(pasta, declarados, "alfa", contratos=contratos)
    erros = [linha for linha in RELATORIO_PADRAO if linha.startswith("[ERRO]")]
    esperado = f"{len(erros)} problema(s) na documentação dos dados de alfa:\n" + (
        "\n".join(f"  - {linha}" for linha in erros)
    )
    assert str(exc.value) == esperado


def test_sem_pasta_docs_so_o_readme_ausente(tmp_path: Path) -> None:
    problemas = check_fetcher_docs(tmp_path / "docs", [], "alfa")
    assert _linhas(problemas) == ["[ERRO] docs/README.md: página da fonte ausente"]


def test_sem_pasta_de_datasets_cada_declarado_sem_pagina(tmp_path: Path) -> None:
    (tmp_path / "docs").mkdir()
    problemas = check_fetcher_docs(tmp_path / "docs", ["a", "B_c"], "alfa")
    assert _linhas(problemas) == [
        "[ERRO] docs/README.md: página da fonte ausente",
        "[ERRO] docs/datasets/B_c.md: dataset declarado sem página",
        "[AVISO] docs/datasets/B_c.md: identificador (gramatica): B_c: fora da "
        "gramática ^[a-z0-9]+(-[a-z0-9]+)*$ (minúsculas, dígitos e hífen)",
        "[ERRO] docs/datasets/a.md: dataset declarado sem página",
    ]


@pytest.mark.parametrize(
    ("tipo", "mensagem"),
    [
        (Path, "pasta de contratos não encontrada"),
        (str, "pacote ou pasta de contratos não encontrado"),
    ],
)
def test_contratos_inexistentes_viram_o_primeiro_erro(
    tmp_path: Path, tipo: type, mensagem: str
) -> None:
    (tmp_path / "docs").mkdir()
    ausente = tipo(tmp_path / "nao_existe")
    problemas = check_fetcher_docs(tmp_path / "docs", [], "alfa", contratos=ausente)
    assert [p.path for p in problemas] == ["contratos", "docs/README.md"]
    assert problemas[0].severity == "error"
    assert problemas[0].message.startswith("contrato de colunas inválido: ")
    assert mensagem in problemas[0].message


def test_declarados_precisa_ser_iteravel(tmp_path: Path) -> None:
    (tmp_path / "docs").mkdir()
    with pytest.raises(TypeError, match="'int' object is not iterable"):
        check_fetcher_docs(tmp_path / "docs", 5, "alfa")  # type: ignore[arg-type]


def test_declarados_repetidos_e_em_qualquer_ordem(tmp_path: Path) -> None:
    pasta = _monta(
        tmp_path,
        {
            "a": _pagina(id="a", estado="so-bruto"),
            "b": _pagina(id="b", estado="so-bruto"),
        },
        {},
    )
    um = check_fetcher_docs(pasta, ["b", "a", "b"], "alfa")
    assert _linhas(um) == _linhas(check_fetcher_docs(pasta, ["a", "b"], "alfa"))
    assert [p.path for p in um] == ["docs/datasets/a.md", "docs/datasets/b.md"]
    assert [p.severity for p in um] == ["warning", "warning"]


def test_pagina_ilegivel_como_utf8_vira_erro_do_cabecalho(tmp_path: Path) -> None:
    pasta = _monta(tmp_path, {}, {})
    (pasta / "datasets" / "vendas.md").write_bytes(b"---\n\xff\xfe\n---\n")
    problemas = check_fetcher_docs(pasta, ["vendas"], "alfa")
    assert len(problemas) == 1
    assert problemas[0].path == "docs/datasets/vendas.md"
    assert problemas[0].message.startswith("não consegui ler a página: ")
