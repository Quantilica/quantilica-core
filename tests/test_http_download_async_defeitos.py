"""Corpo que não bate com o ``Content-Length`` no ``download_with_manifest``.

O cliente assíncrono promovia o arquivo como bom quando recebia menos (ou mais)
bytes do que o servidor declarou, e o sidecar gravava o tamanho recebido. O
síncrono recusa nos dois casos; aqui os dois clientes têm de se comportar igual:
mesma exceção, nada promovido, sem sidecar e sem temporário.
"""

from __future__ import annotations

from pathlib import Path

import httpx2
import pytest
from test_http_download_defeitos import (
    ASYNC,
    CORPO,
    CORTE,
    ETAG,
    _baixa,
    _Corpo,
    _get,
    _Servidor,
    pausas,  # noqa: F401  (fixture usada por ``usefixtures``)
)

from quantilica.core.exceptions import StorageError


def _maior_que_o_declarado(req: httpx2.Request) -> httpx2.Response:
    """Responde com 20 bytes a mais do que o ``Content-Length`` declara."""
    return httpx2.Response(
        200,
        headers={"Content-Length": str(len(CORPO) - 20), "ETag": ETAG},
        stream=_Corpo(CORPO),
    )


def _nada_em_disco(pasta: Path) -> bool:
    """Sem o alvo, sem sidecar e sem temporário esquecido."""
    return not list(pasta.iterdir())


@pytest.mark.usefixtures("pausas")
@ASYNC
def test_corpo_menor_que_o_content_length_levanta_sem_repetir(
    tmp_path: Path, usa_async: bool
) -> None:
    srv = _Servidor([_get(cut=CORTE), _get()])
    with pytest.raises(StorageError) as info:
        _baixa(srv, tmp_path, usa_async=usa_async)
    assert str(info.value) == (
        f"Incomplete download for dados.csv: received {CORTE} bytes, "
        f"expected {len(CORPO)}"
    )
    assert srv.n_gets == 1
    assert _nada_em_disco(tmp_path)


@pytest.mark.usefixtures("pausas")
@ASYNC
def test_corpo_maior_que_o_content_length_levanta(
    tmp_path: Path, usa_async: bool
) -> None:
    srv = _Servidor([_maior_que_o_declarado])
    with pytest.raises(StorageError) as info:
        _baixa(srv, tmp_path, usa_async=usa_async)
    assert str(info.value) == (
        f"Incomplete download for dados.csv: received {len(CORPO)} bytes, "
        f"expected {len(CORPO) - 20}"
    )
    assert srv.n_gets == 1
    assert _nada_em_disco(tmp_path)
