"""Entrada de linha de comando autônoma dos fetchers (``<fonte>-fetcher``).

O ``cli.py`` de um fetcher é uma casca: importa o ``plugin`` (que depende do host
``quantilica-cli``, com ``typer`` e ``rich``) e, se o host não está instalado,
orienta a instalação em vez de levantar ``ModuleNotFoundError``. Era o mesmo
arquivo copiado em cada fetcher; aqui está a única implementação::

    from quantilica.core.standalone import load_host_app, standalone_main

    app, _PLUGIN_ERROR = load_host_app(f"{__package__}.plugin")


    def main(argv: list[str] | None = None) -> None:
        standalone_main(app, _PLUGIN_ERROR, install_name="exemplo", argv=argv)

``app`` e ``_PLUGIN_ERROR`` ficam no módulo do fetcher de propósito: os testes de
import guard recarregam o ``cli`` e olham esses dois nomes.

Este módulo não importa ``typer``, ``rich`` nem ``quantilica.cli``: o ``core`` não
depende do host.
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Callable, Sequence
from typing import Any

#: Primeiro componente dos módulos do host. Um ``ImportError`` de qualquer um deles
#: significa "host ausente"; de qualquer outro, bug do fetcher, e propaga.
HOST_MODULES = frozenset({"typer", "rich", "quantilica"})

#: Código de saída de ``KeyboardInterrupt`` (128 + SIGINT).
EXIT_INTERRUPTED = 130


def load_host_app(
    plugin_module: str,
) -> tuple[Callable[..., Any] | None, ImportError | None]:
    """Importa ``app`` do plugin do fetcher, tolerando a falta do host.

    Args:
        plugin_module: Nome absoluto do módulo do plugin (``"exemplo_fetcher.plugin"``).

    Returns:
        ``(app, None)`` quando o plugin importa; ``(None, erro)`` quando o
        ``ImportError`` veio de um módulo do host (``typer``, ``rich`` ou
        ``quantilica``).

    Raises:
        ImportError: Se o erro não é da falta do host (um bug do próprio fetcher
            não vira "instale o host").
    """
    try:
        module = importlib.import_module(plugin_module)
        try:
            app = module.app
        except AttributeError as exc:
            raise ImportError(
                f"cannot import name 'app' from {plugin_module!r}",
                name=plugin_module,
            ) from exc
    except ImportError as exc:
        if (exc.name or "").split(".")[0] not in HOST_MODULES:
            raise
        return None, exc
    return app, None


def standalone_main(
    app: Callable[..., Any] | None,
    plugin_error: BaseException | None,
    *,
    install_name: str,
    argv: Sequence[str] | None = None,
) -> None:
    """Executa a CLI autônoma do fetcher.

    Args:
        app: O ``app`` do plugin, ou ``None`` se o host não está instalado.
        plugin_error: O erro que ``load_host_app`` devolveu (vai na mensagem).
        install_name: Nome do fetcher em ``quantilica install <nome>``.
        argv: Argumentos a parsear; ``None`` usa ``sys.argv[1:]``. Não altera
            ``sys.argv``.

    Raises:
        SystemExit: ``1`` com instrução de instalação se ``app`` é ``None``;
            ``130`` em ``KeyboardInterrupt``; o código do Typer nos demais casos.
    """
    if app is None:
        print(
            "Erro: CLI requer 'typer' e 'rich' (via quantilica-cli). "
            f'Instale via "quantilica install {install_name}". '
            f"Detalhe: {plugin_error}",
            file=sys.stderr,
        )
        raise SystemExit(1)
    # Com ``None`` é o próprio click que lê ``sys.argv``: só assim, no Windows, ele
    # expande ``~``, variáveis de ambiente e curingas.
    args = None if argv is None else list(argv)
    try:
        app(args)
    except KeyboardInterrupt:
        sys.exit(EXIT_INTERRUPTED)
