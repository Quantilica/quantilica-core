"""Cliente HTTP padrão do ecossistema.

:func:`default_client` monta o :class:`~quantilica.core.http.HttpClient` com a
configuração comum (cabeçalhos de navegador, orçamento de tentativas, verificação
TLS) e as variáveis de ambiente que a operação usa para ajustá-la. Os fetchers o
usam no lugar de montar o próprio cliente.
"""

from __future__ import annotations

import os
from typing import Any

from .http import HttpClient, resolve_verify_from_env
from .logging import get_logger

__all__ = ["default_client"]

logger = get_logger(__name__)


def default_client(*, min_timeout: float | None = None) -> HttpClient:
    """Create a default HttpClient with standard configuration.

    TLS verification and retry budget can be overridden via environment:

    - ``QUANTILICA_CA_BUNDLE``: path to a custom CA bundle.
    - ``QUANTILICA_SSL_VERIFY``: ``0``/``false`` disables verification
      (ops escape hatch for hosts with broken chains — never default);
      a path uses it as CA bundle.
    - ``QUANTILICA_HTTP_ATTEMPTS`` / ``QUANTILICA_HTTP_TIMEOUT`` /
      ``QUANTILICA_HTTP_RETRY_DELAY``: retry budget overrides.
    - ``QUANTILICA_HTTP_MAX_RESUMES``: teto de retomadas com progresso de
      downloads interrompidos (default do ``HttpClient`` quando ausente).

    Args:
        min_timeout: Piso do prazo por requisição, em segundos, para fontes lentas.
            Só vale quando ``QUANTILICA_HTTP_TIMEOUT`` não está definida: um prazo
            fixado pela operação nunca é alterado.

    Returns:
        A pre-configured HttpClient instance (browser-like WAF headers + pooling).
    """
    verify = resolve_verify_from_env()
    if verify is False:
        logger.warning(
            "TLS verification disabled via QUANTILICA_SSL_VERIFY — "
            "use only for hosts with broken chains"
        )
    attempts = int(os.environ.get("QUANTILICA_HTTP_ATTEMPTS", "5"))
    timeout = float(os.environ.get("QUANTILICA_HTTP_TIMEOUT", "180.0"))
    if min_timeout is not None and "QUANTILICA_HTTP_TIMEOUT" not in os.environ:
        timeout = max(timeout, float(min_timeout))
    retry_base_delay = float(os.environ.get("QUANTILICA_HTTP_RETRY_DELAY", "2.0"))
    # Só repassado quando definido: preserva o default do core.
    extra: dict[str, Any] = {}
    max_resumes = os.environ.get("QUANTILICA_HTTP_MAX_RESUMES", "").strip()
    if max_resumes:
        extra["max_resumes"] = int(max_resumes)
    return HttpClient(
        timeout=timeout,
        verify=verify,
        attempts=attempts,
        retry_base_delay=retry_base_delay,
        emulate_browser=True,
        **extra,
    )
