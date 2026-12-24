"""Etapas do download assíncrono com manifesto de ``AsyncHttpClient``.

Implementa :meth:`quantilica.core.http.AsyncHttpClient.download_with_manifest`.
Espelha :mod:`quantilica.core.http_download` (a versão síncrona) e reusa as etapas
que não dependem do tipo de cliente. O que o assíncrono faz diferente fica aqui, e
o que ele não faz continua não sendo feito: não obedece ao ``Retry-After`` do GET,
não confere o espaço livre em disco nem o prazo do host, não tem ``max_bytes``,
``expect_header`` nem deduplicação, e recusa um CSV só com cabeçalho (o
``allow_header_only`` do ``check_payload`` fica no padrão dele). Os bytes
recebidos são conferidos com o ``Content-Length`` como no síncrono. Depende de
:mod:`quantilica.core.http`, que só importa este módulo dentro do método.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from collections.abc import Mapping
from pathlib import Path

import httpx2

from .exceptions import FetchError, StorageError
from .http import (
    DEFAULT_RETRY_EXCEPTIONS,
    AsyncHttpClient,
    HttpStatusError,
    IncompleteDownloadError,
    _open_atomic_temp,
)
from .http_download import (
    DownloadParams,
    _begin_attempt,
    _check_received_size,
    _check_resume,
    _count_resume,
    _fresh_target,
    _log_head_failure,
    _measure_response,
    _Next,
    _on_status_error,
    _publish,
    _raise_exhausted,
    _record_outcome,
    _record_transient,
    _remember_validators,
    _resume_mode,
    _Transfer,
    _verify_payload,
    aread_chunks,
)
from .logging import log_step
from .retry import RetryError, exponential_delay

__all__ = ["run_download_async"]

_NOUN = "Async operation"


async def run_download_async(client: AsyncHttpClient, p: DownloadParams) -> Path:
    """Baixa ``p.url`` para ``p.target`` com verificação e manifesto."""
    with log_step(
        client.logger,
        "download-with-manifest-async",
        url=p.url,
        target=p.target.name,
        expected_exceptions=(HttpStatusError,),
    ):
        fresh = await _skip_if_fresh(client, p)
        if fresh is not None:
            return fresh

        # Same resume semantics as the sync variant.
        fd, temp_path = _open_atomic_temp(p.target)
        os.close(fd)
        tx = _Transfer(temp_path=temp_path, policy=None, start_monotonic=0.0)
        try:
            await _download_and_promote(client, p, tx)
        finally:
            if temp_path.exists():
                with contextlib.suppress(OSError):
                    temp_path.unlink()

        _publish(p, tx.outcome)
        return p.target


async def _skip_if_fresh(client: AsyncHttpClient, p: DownloadParams) -> Path | None:
    """O alvo, se o arquivo (ou só o sidecar) já está atualizado; senão ``None``."""
    try:
        head = await client.head_or_get(p.url, params=p.params, headers=p.headers)
    except (FetchError, RetryError) as exc:
        _log_head_failure(client, p, exc)
        return None
    return _fresh_target(client, p, head)


async def _download_and_promote(
    client: AsyncHttpClient, p: DownloadParams, tx: _Transfer
) -> None:
    """Baixa para o temporário, confere e promove."""
    while await _attempt_round(client, p, tx) is _Next.AGAIN:
        pass
    if not tx.succeeded:
        _raise_exhausted(client, tx, noun=_NOUN)
    tx.outcome["sha256"] = tx.digest.hexdigest()
    tx.outcome["size_bytes"] = tx.downloaded
    _verify_payload(p, tx.temp_path, size_verified=tx.size_verified)
    tx.temp_path.replace(p.target)


async def _attempt_round(
    client: AsyncHttpClient, p: DownloadParams, tx: _Transfer
) -> _Next:
    """Uma tentativa de GET (com ``Range`` se há parcial) e o que fazer depois."""
    req_headers = _begin_attempt(p, tx)
    try:
        await _fetch(client, p, tx, req_headers)
    except HttpStatusError as exc:
        decision = _on_status_error(client, p, tx, exc)
        if decision is not None:
            return decision
    except (*DEFAULT_RETRY_EXCEPTIONS, IncompleteDownloadError) as exc:
        _record_transient(tx, exc)
    else:
        tx.succeeded = True
        return _Next.STOP
    return await _after_failure(client, p, tx)


async def _after_failure(
    client: AsyncHttpClient, p: DownloadParams, tx: _Transfer
) -> _Next:
    """Tentativa falhou e o erro é repetível: retomar, recomeçar ou desistir.

    Mesmo orçamento por progresso do síncrono, mas a espera de uma falha sem
    progresso é sempre a exponencial: o ``Retry-After`` do servidor não é lido.
    """
    _restart_if_unresumable(client, p, tx)
    if tx.downloaded > tx.start_downloaded and not tx.restarted:
        _count_resume(client, p, tx, noun=_NOUN)
        await asyncio.sleep(client.retry_base_delay)
        return _Next.AGAIN
    tx.failures += 1
    if tx.failures >= client.attempts:
        return _Next.STOP
    await asyncio.sleep(
        exponential_delay(tx.failures, base_delay=client.retry_base_delay)
    )
    return _Next.AGAIN


def _restart_if_unresumable(
    client: AsyncHttpClient, p: DownloadParams, tx: _Transfer
) -> None:
    """Sem validador (ou com corpo codificado) não se retoma: descarta o parcial."""
    if (
        tx.downloaded
        and (tx.partial_validator is None or tx.encoded)
        and not tx.restarted
    ):
        # Nothing proves the next bytes belong to the same file
        # (or a Range cannot address decoded bytes): start over
        # rather than gluing two versions.
        client.logger.debug(f"No validator to resume {p.target.name}; restarting")
        tx.discard_partial()
        tx.restarted = True


async def _fetch(
    client: AsyncHttpClient,
    p: DownloadParams,
    tx: _Transfer,
    req_headers: Mapping[str, str],
) -> None:
    """Abre o GET e grava o corpo no temporário; levanta se a tentativa falha."""
    async with client.stream(
        "GET", p.url, params=p.params, headers=req_headers
    ) as response:
        resumed = _check_resume(client, p, tx, response)
        _measure_response(p, tx, response)
        _record_outcome(tx, response, resumed=resumed)
        mode = _resume_mode(tx, p.target.name)
        if mode == "wb":
            _remember_validators(tx, response)
        try:
            await _write_body(p, tx, response, mode)
            _check_received_size(client, p, tx)
        except OSError as exc:
            raise StorageError(f"Could not stream download to {p.target}") from exc


async def _write_body(
    p: DownloadParams, tx: _Transfer, response: httpx2.Response, mode: str
) -> None:
    """Grava o corpo no temporário, com ``progress``."""
    with open(tx.temp_path, mode) as stream:
        async for chunk in aread_chunks(response, p.chunk_size):
            if not chunk:
                continue
            stream.write(chunk)
            tx.digest.update(chunk)
            tx.downloaded += len(chunk)
            if p.progress is not None:
                p.progress(tx.downloaded, tx.total)
        stream.flush()
        os.fsync(stream.fileno())
