"""Leitura dos campos do cabeçalho YAML de uma página de dataset.

Etapas de :func:`quantilica.core.docs.parse_dataset_page`: cada função confere um
grupo de campos de ``dataset:`` e devolve os valores, acrescentando os motivos de
recusa a ``problems`` na ordem em que a norma os lista. Não depende de
:mod:`quantilica.core.docs`, que monta o :class:`~quantilica.core.docs.DatasetDocHeader`
com o resultado de :func:`ler_campos`.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from typing import Any

__all__ = ["LAKE_ESTADOS", "ler_campos", "texto"]

LAKE_ESTADOS = ("convertido", "parcial", "so-bruto", "catalogado")

_PERIOD = re.compile(r"^\d{4}(-(0[1-9]|1[0-2]))?$")
_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

_OBRIGATORIOS = (
    "id fonte titulo resumo orgao pagina_oficial licenca periodicidade "
    "cobertura unidade granularidade formato_bruto lake dados_pessoais "
    "eras revisado_em versao_fetcher"
).split()
# (campo, pode ser nulo), na ordem em que os motivos são escritos.
_TEXTOS = (
    ("id", False),
    ("fonte", False),
    ("titulo", False),
    ("resumo", False),
    ("orgao", True),
    ("pagina_oficial", True),
    ("licenca", True),
    ("periodicidade", True),
    ("unidade", True),
    ("formato_bruto", True),
    ("versao_fetcher", False),
    ("colecao", True),
)


def texto(value: Any) -> str | None:
    """Valor do YAML como texto (data vira ISO); ``None`` fica ``None``."""
    if value is None:
        return None
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10] if isinstance(value, date) else str(value)
    return str(value)


def ler_campos(d: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """Campos do cabeçalho ``d`` (a chave ``dataset:``) e os motivos de recusa.

    Os campos têm os nomes de :class:`~quantilica.core.docs.DatasetDocHeader`
    (sem ``raw``). Campo recusado fica ``None`` ou com o valor padrão.
    """
    problems: list[str] = []
    for key in _OBRIGATORIOS:
        if key not in d:
            problems.append(f"campo obrigatório ausente: {key}")
    campos: dict[str, Any] = {
        key: _texto_obrigatorio(d, key, nullable, problems) for key, nullable in _TEXTOS
    }
    campos.update(_cobertura(d, problems))
    campos.update(_granularidade(d, problems))
    campos.update(_lake(d, problems))
    campos["unidades_de_medida"] = _unidades_de_medida(d, problems)
    campos["dados_pessoais"] = _dados_pessoais(d, problems)
    campos["eras"] = _eras(d, problems)
    campos["revisado_em"] = _revisado_em(d, problems)
    return campos, problems


def _texto_obrigatorio(
    d: dict[str, Any], key: str, nullable: bool, problems: list[str]
) -> str | None:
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


def _cobertura(d: dict[str, Any], problems: list[str]) -> dict[str, str | None]:
    inicio = fim = None
    cob = d.get("cobertura")
    if "cobertura" in d:
        if not isinstance(cob, dict):
            problems.append("cobertura: deve ter 'inicio' e 'fim'")
        else:
            for key in ("inicio", "fim"):
                if key not in cob:
                    problems.append(f"cobertura.{key}: ausente")
            inicio = texto(cob.get("inicio"))
            fim = texto(cob.get("fim"))
            if "inicio" in cob and (inicio is None or not _PERIOD.match(inicio)):
                problems.append(f"cobertura.inicio: {inicio!r} não é AAAA-MM ou AAAA")
            if "fim" in cob and (
                fim is None or not (fim == "em-curso" or _PERIOD.match(fim))
            ):
                problems.append(
                    f"cobertura.fim: {fim!r} não é AAAA-MM, AAAA nem 'em-curso'"
                )
    return {"cobertura_inicio": inicio, "cobertura_fim": fim}


def _granularidade(d: dict[str, Any], problems: list[str]) -> dict[str, str | None]:
    espacial = temporal = None
    gran = d.get("granularidade")
    if "granularidade" in d:
        if not isinstance(gran, dict) or not {"espacial", "temporal"} <= gran.keys():
            problems.append("granularidade: deve ter 'espacial' e 'temporal'")
        else:
            espacial = texto(gran["espacial"])
            temporal = texto(gran["temporal"])
    return {
        "granularidade_espacial": espacial,
        "granularidade_temporal": temporal,
    }


def _lake(d: dict[str, Any], problems: list[str]) -> dict[str, Any]:
    campos: dict[str, Any] = {
        "lake_estado": "",
        "lake_particoes": [],
        "lake_chave": [],
        "lake_colunas": None,
        "lake_falta": None,
    }
    lake = d.get("lake")
    if "lake" not in d:
        return campos
    if not isinstance(lake, dict):
        problems.append("lake: deve ter estado, particoes, chave e colunas")
        return campos
    for key in ("estado", "particoes", "chave", "colunas"):
        if key not in lake:
            problems.append(f"lake.{key}: ausente")
    estado = str(lake.get("estado") or "")
    campos["lake_estado"] = estado
    campos["lake_falta"] = _lake_falta(lake, problems)
    if "estado" in lake and estado not in LAKE_ESTADOS:
        problems.append(f"lake.estado: {estado!r} fora de {', '.join(LAKE_ESTADOS)}")
    for key, destino in (
        ("particoes", campos["lake_particoes"]),
        ("chave", campos["lake_chave"]),
    ):
        _lake_lista(lake, key, estado, destino, problems)
    if "colunas" in lake:
        campos["lake_colunas"] = _lake_colunas(lake["colunas"], estado, problems)
    return campos


def _lake_falta(lake: dict[str, Any], problems: list[str]) -> str | None:
    if lake.get("falta") is None:
        return None
    value = lake["falta"]
    if isinstance(value, (dict, list)) or not str(value).strip():
        problems.append("lake.falta: deve ser um texto não vazio")
        return None
    return str(value).strip()


def _lake_lista(
    lake: dict[str, Any],
    key: str,
    estado: str,
    destino: list[str],
    problems: list[str],
) -> None:
    value = lake.get(key)
    if key not in lake:
        return
    if value is None:
        if estado == "convertido":
            problems.append(f"lake.{key}: deve ser uma lista")
    elif not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        problems.append(f"lake.{key}: deve ser uma lista de nomes")
    else:
        destino.extend(value)


def _lake_colunas(value: Any, estado: str, problems: list[str]) -> int | None:
    if value is None:
        if estado == "convertido":
            problems.append("lake.colunas: deve ser um inteiro")
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        problems.append("lake.colunas: deve ser um inteiro")
        return None
    return value


def _unidades_de_medida(
    d: dict[str, Any], problems: list[str]
) -> dict[str, str] | None:
    um = d.get("unidades_de_medida")
    if um is None:
        return None
    if not isinstance(um, dict):
        problems.append("unidades_de_medida: deve ser coluna -> unidade")
        return None
    return {str(k): str(v) for k, v in um.items()}


def _dados_pessoais(
    d: dict[str, Any], problems: list[str]
) -> list[dict[str, str]] | None:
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
    return pessoais


def _eras(d: dict[str, Any], problems: list[str]) -> list[dict[str, str]]:
    eras: list[dict[str, str]] = []
    raw_eras = d.get("eras")
    if "eras" in d:
        if not isinstance(raw_eras, list):
            problems.append("eras: deve ser uma lista (vazia se não houver quebras)")
        else:
            for item in raw_eras:
                desde = texto(item.get("desde")) if isinstance(item, dict) else None
                mudanca = texto(item.get("mudanca")) if isinstance(item, dict) else None
                if not desde or not mudanca or not _PERIOD.match(desde):
                    problems.append(
                        "eras: cada item deve ter 'desde' (AAAA-MM) e 'mudanca'"
                    )
                    break
                eras.append({"desde": desde, "mudanca": mudanca})
    return eras


def _revisado_em(d: dict[str, Any], problems: list[str]) -> str | None:
    revisado = texto(d.get("revisado_em"))
    if "revisado_em" in d and (revisado is None or not _ISO_DATE.match(revisado)):
        problems.append(f"revisado_em: {revisado!r} não é AAAA-MM-DD")
        return None
    return revisado
