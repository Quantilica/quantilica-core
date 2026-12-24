"""Série anual no contrato de colunas, para o guarda de documentação.

Uma ``[[coluna]]`` com ``anos = [primeiro, ultimo]`` é um modelo: ``nome``, cada
``nome_na_fonte`` e, se quiser, ``descricao`` levam o marcador ``{ano}``, e a
entrada vale para uma coluna por ano de quatro dígitos dentro da faixa
(``valor_ano_{ano}`` com ``anos = [2000, 2099]`` cobre ``valor_ano_2000`` a
``valor_ano_2099``). O guarda lê o modelo, confere o que o ``schema.json`` traz
e gera uma linha da tabela ``Variáveis`` por ano presente no esquema.

Este módulo não importa :mod:`quantilica.core.docs` (que o importa): trabalha com
qualquer objeto que tenha os campos de ``ColunaContrato`` e devolve os problemas
como texto, para quem lê o contrato levantar o erro.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import replace
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from quantilica.core.docs import ColunaContrato

__all__ = ["colunas_concretas", "conferir_nomes", "erros_de_colisao", "ler_anos"]

MARCADOR = "{ano}"


def _com_ano(texto: str, ano: int) -> str:
    return texto.replace(MARCADOR, str(ano))


def ler_anos(
    col: Mapping[str, Any], nome: str, fonte: Sequence[str]
) -> tuple[tuple[int, int] | None, list[str]]:
    """``anos`` da ``[[coluna]]`` e os problemas da definição da série.

    ``(None, [])`` para a coluna comum. ``{ano}`` em ``nome`` ou ``nome_na_fonte`` de
    uma coluna sem ``anos`` é problema, assim como ``anos`` malformado ou sem
    ``{ano}`` exatamente uma vez em ``nome`` e em cada ``nome_na_fonte``.
    """
    if "anos" not in col:
        if MARCADOR in nome or any(MARCADOR in n for n in fonte):
            return None, [f"{MARCADOR} só vale em coluna com 'anos'"]
        return None, []
    anos = col["anos"]
    if (
        not isinstance(anos, list)
        or len(anos) != 2
        or not all(isinstance(a, int) and not isinstance(a, bool) for a in anos)
        or not 1000 <= anos[0] <= anos[1] <= 9999
    ):
        return None, [
            "anos deve ser [primeiro, ultimo], dois inteiros de quatro dígitos "
            f"com primeiro <= ultimo (veio {anos!r})"
        ]
    erros = [
        f"{campo} {texto!r} deve ter {MARCADOR} exatamente uma vez"
        for campo, texto in [("nome", nome), *(("nome_na_fonte", n) for n in fonte)]
        if texto.count(MARCADOR) != 1
    ]
    return (None, erros) if erros else ((anos[0], anos[1]), [])


def _forma(col: ColunaContrato) -> re.Pattern[str]:
    antes, depois = col.nome.split(MARCADOR)
    return re.compile(rf"^{re.escape(antes)}([0-9]{{4}}){re.escape(depois)}$")


def _ano_da_serie(col: ColunaContrato, forma: re.Pattern[str], nome: str) -> int | None:
    """Ano que ``nome`` tem na série, ou ``None`` se não é da série."""
    achou = forma.match(nome)
    primeiro, ultimo = col.anos or (0, -1)
    if achou and primeiro <= int(achou.group(1)) <= ultimo:
        return int(achou.group(1))
    return None


def erros_de_colisao(colunas: Iterable[ColunaContrato]) -> list[str]:
    """Séries repetidas e colunas comuns que uma série também produziria.

    Só acusa quando ao menos uma das duas entradas é série: duas colunas comuns de
    mesmo nome não são problema deste guarda. Duas séries com o mesmo modelo de
    ``nome`` colidem qualquer que seja a faixa; coluna comum colide com a série
    cujo modelo gera o nome dela com ano dentro de ``anos``.
    """
    series: list[ColunaContrato] = []
    comuns: list[ColunaContrato] = []
    erros: list[str] = []
    for col in colunas:
        if col.anos is None:
            erros += [
                f"coluna {col.nome!r} também é produzida pela série {s.nome!r}"
                for s in series
                if _ano_da_serie(s, _forma(s), col.nome) is not None
            ]
            comuns.append(col)
            continue
        if any(s.nome == col.nome for s in series):
            erros.append(f"série {col.nome!r} declarada mais de uma vez")
        forma = _forma(col)
        erros += [
            f"coluna {c.nome!r} também é produzida pela série {col.nome!r}"
            for c in comuns
            if _ano_da_serie(col, forma, c.nome) is not None
        ]
        series.append(col)
    return erros


def anos_no_esquema(col: ColunaContrato, nomes: Iterable[str]) -> list[tuple[int, str]]:
    """``(ano, nome)`` das colunas do esquema que a série cobre, por ano crescente.

    Cobre o nome que é o modelo com ``{ano}`` trocado por quatro dígitos e o ano
    dentro de ``anos``; a mesma forma com o ano fora da faixa não é coberta.
    """
    forma = _forma(col)
    achadas = []
    for nome in nomes:
        ano = _ano_da_serie(col, forma, nome)
        if ano is not None:
            achadas.append((ano, nome))
    return sorted(achadas)


def colunas_concretas(
    colunas: Iterable[ColunaContrato], schema_json: Mapping[str, Any] | None
) -> list[ColunaContrato]:
    """Colunas do contrato com cada série trocada por uma coluna por ano do esquema.

    Cada coluna de ano tem nome, fontes e descrição com o ano, e fica na posição
    da série, em ordem crescente. Sem ``schema_json`` (``None``) a série segue como
    modelo, com ``{ano}``.
    """
    nomes = None
    if schema_json is not None:
        nomes = [
            str(c.get("nome"))
            for c in schema_json.get("colunas", [])
            if isinstance(c, dict)
        ]
    saida: list[ColunaContrato] = []
    for col in colunas:
        if col.anos is None or nomes is None:
            saida.append(col)
            continue
        for ano, nome in anos_no_esquema(col, nomes):
            saida.append(
                replace(
                    col,
                    nome=nome,
                    nome_na_fonte=tuple(_com_ano(n, ano) for n in col.nome_na_fonte),
                    descricao=None
                    if col.descricao is None
                    else _com_ano(col.descricao, ano),
                    anos=None,
                )
            )
    return saida


def conferir_nomes(
    rel_schema: str,
    colunas: Sequence[ColunaContrato],
    schema_cols: Sequence[str],
    ignoradas: set[str],
) -> list[str]:
    """Nomes do contrato contra os do esquema, e as colunas sem descrição.

    ``ignoradas`` (partições e colunas reservadas) ficam de fora dos dois lados.
    Uma série cobre as colunas do esquema que o modelo gera; a que não cobre
    nenhuma entra em "não estão no esquema" com o modelo (``valor_ano_{ano}``).
    """
    do_schema = [c for c in schema_cols if c not in ignoradas]
    declaradas: set[str] = set()
    so_contrato: list[str] = []
    for col in colunas:
        if col.anos is not None:
            cobertas = [nome for _, nome in anos_no_esquema(col, do_schema)]
            declaradas.update(cobertas)
            if not cobertas:
                so_contrato.append(col.nome)
        elif col.nome not in ignoradas:
            declaradas.add(col.nome)
            if col.nome not in do_schema:
                so_contrato.append(col.nome)
    so_schema = [c for c in do_schema if c not in declaradas]
    out: list[str] = []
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
    vazias = [c.nome for c in colunas if not (c.descricao or "").strip()]
    if vazias:
        out.append("colunas do contrato sem descrição: " + ", ".join(vazias))
    return out
