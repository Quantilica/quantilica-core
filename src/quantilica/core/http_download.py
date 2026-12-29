"""Etapas do download com manifesto de :class:`~quantilica.core.http.HttpClient`.

Implementa :meth:`quantilica.core.http.HttpClient.download_with_manifest` (o
contrato está no docstring dele). O método público só reúne os argumentos num
:class:`DownloadParams` e chama :func:`run_download`. Depende de
:mod:`quantilica.core.http`, que só importa este módulo dentro do método.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import enum
import hashlib
import json
import logging
import os
import time
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NoReturn, Protocol

import httpx2

from .exceptions import DeadlineExceededError, FetchError, StorageError
from .files import (
    DEFAULT_MIN_FREE_MARGIN,
    check_free_space,
    check_payload,
    ensure_parent,
    sha256_file,
)
from .http import (
    DEFAULT_RETRY_EXCEPTIONS,
    RETRY_STATUS_CODES,
    HostPolicy,
    HttpClient,
    HttpStatusError,
    IncompleteDownloadError,
    ProgressCallback,
    _enrich_sidecar_from_head,
    _enrich_sidecar_from_outcome,
    _head_fresh,
    _if_range_validator,
    _implied_total,
    _is_content_encoded,
    _is_incomplete,
    _LogicalCall,
    _mark_verified,
    _mark_verified_sibling_for_url,
    _open_atomic_temp,
    _requested_url,
    _resume_mismatch,
    _source_meta_from_outcome,
    _sync_mtime_from_last_modified,
    _write_manifest,
)
from .logging import log_step
from .manifests import manifest_sidecar_path, read_manifest_sidecar
from .ratelimit import CircuitOpenError
from .retry import RetryError, _check_retry_after, exponential_delay
from .sidecar import parse_remote_datetime
from .storage import ExpectedFormat, validate_payload_signature

__all__ = ["DownloadParams", "aread_chunks", "read_chunks", "run_download"]


class _Client(Protocol):
    """O que as etapas comuns pedem ao cliente (síncrono ou assíncrono)."""

    logger: logging.Logger
    attempts: int
    max_resumes: int
    retry_base_delay: float


@dataclass(frozen=True)
class DownloadParams:
    """Os argumentos de ``download_with_manifest``, congelados e na mesma ordem."""

    url: str
    target: Path
    source_id: str
    dataset_id: str
    producer: str
    params: Mapping[str, Any] | None
    headers: Mapping[str, str] | None
    force: bool
    check_size: bool
    progress: ProgressCallback | None
    chunk_size: int
    max_bytes: int | None
    expect_header: Callable[[bytes], bool] | None
    allow_header_only: bool
    expected_format: ExpectedFormat | None
    deduplicate_by_sha256: bool
    source_modified: dt.datetime | None
    modified_source: str | None
    expected_size: int | None
    target_for_last_modified: Callable[[dt.datetime], Path] | None = None


class _Next(enum.Enum):
    """O que fazer depois de uma rodada de tentativa."""

    AGAIN = "again"
    STOP = "stop"


@dataclass
class _Transfer:
    """Estado mutável de um download em curso, compartilhado entre as etapas.

    ``downloaded`` e ``digest`` andam juntos (veja :meth:`discard_partial`).
    ``partial_*`` são os validadores da resposta que começou o arquivo parcial:
    toda retomada os leva como ``If-Range`` (e um 206 cujos validadores diferem é
    descartado); sem nenhum, a transferência recomeça, para nunca colar duas
    versões. ``encoded`` diz que o corpo da última resposta veio com
    ``Content-Encoding``: os bytes gravados são os decodificados, que não casam
    com os deslocamentos de um ``Range``, então nunca se retoma. Os campos do
    último grupo valem só dentro de uma tentativa.
    """

    temp_path: Path
    policy: HostPolicy | None
    start_monotonic: float
    call: Any = None
    """The ``_LogicalCall`` of the whole download (the sync client only), so its
    attempts count at most one failure for the circuit breaker."""
    outcome: dict[str, Any] = field(default_factory=dict)
    downloaded: int = 0
    digest: Any = field(default_factory=hashlib.sha256)
    last_error: BaseException | None = None
    succeeded: bool = False
    failures: int = 0
    resumes: int = 0
    total: int = 0
    size_verified: bool = False
    encoded: bool = False
    partial_etag: str | None = None
    partial_lm: str | None = None
    partial_validator: str | None = None
    partial_total: int | None = None
    start_downloaded: int = 0
    restarted: bool = False
    expected_len: int = 0
    implied: tuple[int, str] | None = None
    final: Path | None = None
    """Where the file was kept, when that is not ``DownloadParams.target``."""

    def discard_partial(self) -> None:
        """Esquece os bytes já recebidos: o próximo GET começa do zero."""
        self.downloaded = 0
        self.digest = hashlib.sha256()


def run_download(client: HttpClient, p: DownloadParams) -> Path:
    """Baixa ``p.url`` para ``p.target`` com verificação, deduplicação e manifesto."""
    policy = client._policy_for(p.url)
    start_monotonic = time.monotonic()
    with log_step(
        client.logger,
        "download-with-manifest",
        url=p.url,
        target=p.target.name,
        expected_exceptions=(HttpStatusError,),
    ):
        fresh = _skip_if_fresh(client, p)
        if fresh is not None:
            return fresh

        # Stream with resume: a partial temp file survives across
        # attempts and the next attempt sends ``Range`` so flaky
        # hosts don't force a restart from zero on every reset.
        fd, temp_path = _open_atomic_temp(p.target)
        os.close(fd)
        tx = _Transfer(
            temp_path=temp_path,
            policy=policy,
            start_monotonic=start_monotonic,
            call=_LogicalCall(client._clock()),
        )
        try:
            kept = _download_and_promote(client, p, tx)
            if kept is not None:
                return kept
        finally:
            if temp_path.exists():
                with contextlib.suppress(OSError):
                    temp_path.unlink()

        final = tx.final or p.target
        _publish(p, tx.outcome, final)
        return final


def _download_and_promote(
    client: HttpClient, p: DownloadParams, tx: _Transfer
) -> Path | None:
    """Baixa para o temporário, confere e promove; a versão mantida, se houver."""
    while _attempt_round(client, p, tx) is _Next.AGAIN:
        pass
    if not tx.succeeded:
        _raise_exhausted(client, tx)
    tx.outcome["sha256"] = tx.digest.hexdigest()
    tx.outcome["size_bytes"] = tx.downloaded
    _verify_payload(p, tx.temp_path, size_verified=tx.size_verified)
    target = p.target
    if p.target_for_last_modified is not None:
        target, exists = _stamp_from_response(client, p, tx)
        if exists:
            _keep_existing(client, p, target, tx.outcome)
            return target
        tx.final = target
    kept = _keep_identical_version(client, p, tx.temp_path, tx.outcome, target)
    if kept is not None:
        return kept
    ensure_parent(target)
    tx.temp_path.replace(target)
    return None


def _raise_exhausted(
    client: _Client, tx: _Transfer, *, noun: str = "Operation"
) -> NoReturn:
    """As tentativas acabaram sem sucesso: o erro mais informativo."""
    if isinstance(tx.last_error, IncompleteDownloadError):
        raise tx.last_error
    raise RetryError(
        f"{noun} failed after {client.attempts} attempt(s)",
        attempts=client.attempts,
    ) from tx.last_error


def _attempt_round(client: HttpClient, p: DownloadParams, tx: _Transfer) -> _Next:
    """Uma tentativa de GET (com ``Range`` se há parcial) e o que fazer depois."""
    req_headers = _begin_attempt(p, tx)
    try:
        _fetch(client, p, tx, req_headers)
    except HttpStatusError as exc:
        decision = _on_status_error(client, p, tx, exc)
        if decision is not None:
            return decision
    except (*DEFAULT_RETRY_EXCEPTIONS, IncompleteDownloadError) as exc:
        _record_transient(tx, exc)
    else:
        tx.succeeded = True
        return _Next.STOP
    return _after_failure(client, p, tx)


def _begin_attempt(p: DownloadParams, tx: _Transfer) -> dict[str, str]:
    """Abre a tentativa: os cabeçalhos do GET (com ``Range`` se há parcial)."""
    tx.start_downloaded = tx.downloaded
    tx.restarted = False
    req_headers = dict(p.headers or {})
    if tx.downloaded:
        req_headers["Range"] = f"bytes={tx.downloaded}-"
        if tx.partial_validator is not None:
            req_headers["If-Range"] = tx.partial_validator
    if p.progress is not None:
        p.progress(tx.downloaded, tx.downloaded)
    return req_headers


def _on_status_error(
    client: _Client, p: DownloadParams, tx: _Transfer, exc: HttpStatusError
) -> _Next | None:
    """Status de erro no GET: a decisão do 416, ``None`` se repetível; senão levanta."""
    if exc.status_code == 416 and tx.downloaded:
        return _range_unsatisfiable(client, p, tx, exc)
    if exc.status_code not in RETRY_STATUS_CODES:
        raise exc
    tx.last_error = exc
    return None


def _record_transient(tx: _Transfer, exc: BaseException) -> None:
    """Falha repetível da tentativa; "changed" já descarta o parcial."""
    tx.last_error = exc
    if isinstance(exc, IncompleteDownloadError) and exc.source == "changed":
        tx.discard_partial()
        tx.restarted = True


def _range_unsatisfiable(
    client: _Client, p: DownloadParams, tx: _Transfer, exc: HttpStatusError
) -> _Next:
    """416 com parcial: o offset passou do fim (a fonte encolheu?); recomeça."""
    client.logger.debug(f"Range unsatisfiable for {p.target.name}; restarting")
    tx.discard_partial()
    if not isinstance(tx.last_error, IncompleteDownloadError):
        # Keep the more telling error (received x expected).
        tx.last_error = exc
    tx.failures += 1
    return _Next.STOP if tx.failures >= client.attempts else _Next.AGAIN


def _after_failure(client: HttpClient, p: DownloadParams, tx: _Transfer) -> _Next:
    """Tentativa falhou e o erro é repetível: retomar, recomeçar ou desistir.

    O orçamento é por progresso: falha depois de avançar o parcial (com o
    servidor honrando ``Range``) não gasta ``attempts``, só ``max_resumes``, e
    espera apenas ``retry_base_delay``. Sem progresso, ou com o servidor
    ignorando ``Range`` (ou com o corpo codificado, que não se retoma), gasta
    ``attempts`` e espera de forma exponencial.
    """
    if tx.downloaded and tx.encoded and not tx.restarted:
        # A ``Range`` counts wire bytes, the partial file holds decoded ones.
        client.logger.debug(
            f"Encoded body of {p.target.name} cannot resume; restarting"
        )
        tx.discard_partial()
        tx.restarted = True
    if tx.downloaded and tx.partial_validator is None and not tx.restarted:
        # Nothing proves the next bytes belong to the same file:
        # start over rather than gluing two versions.
        client.logger.debug(f"No validator to resume {p.target.name}; restarting")
        tx.discard_partial()
        tx.restarted = True
    if tx.downloaded > tx.start_downloaded and not tx.restarted:
        return _resume_after_progress(client, p, tx)
    tx.failures += 1
    if tx.failures >= client.attempts:
        return _Next.STOP
    time.sleep(_failure_delay(client, tx))
    return _Next.AGAIN


def _failure_delay(client: HttpClient, tx: _Transfer) -> float:
    """Pausa antes da próxima tentativa: o ``Retry-After`` do servidor ou a exponencial.

    Como nas demais requisições do cliente (:func:`~quantilica.core.retry.retry_call`):
    um ``Retry-After`` positivo é esperado, e acima de ``retry_after_max`` levanta
    :class:`~quantilica.core.retry.RetryError` sem esperar.
    """
    error = tx.last_error
    retry_after = getattr(error, "retry_after", None)
    if error is not None and retry_after is not None and retry_after > 0:
        _check_retry_after(retry_after, client.retry_after_max, tx.failures, error)
        return float(retry_after)
    return exponential_delay(tx.failures, base_delay=client.retry_base_delay)


def _resume_after_progress(
    client: HttpClient, p: DownloadParams, tx: _Transfer
) -> _Next:
    """Conta uma retomada (limitada por ``max_resumes``) e espera o atraso base."""
    _count_resume(client, p, tx)
    time.sleep(client.retry_base_delay)
    return _Next.AGAIN


def _count_resume(
    client: _Client, p: DownloadParams, tx: _Transfer, *, noun: str = "Operation"
) -> None:
    """Conta uma retomada e a registra; passando de ``max_resumes``, levanta."""
    tx.resumes += 1
    if tx.resumes > client.max_resumes:
        raise RetryError(
            f"{noun} exceeded {client.max_resumes} resume(s) "
            f"({tx.downloaded} bytes downloaded)",
            attempts=tx.failures + tx.resumes,
        ) from tx.last_error
    client.logger.info(
        f"Resuming {p.target.name} after interruption: "
        f"{tx.downloaded}/{tx.total} bytes "
        f"(resume {tx.resumes}/{client.max_resumes})"
    )


def _fetch(
    client: HttpClient,
    p: DownloadParams,
    tx: _Transfer,
    req_headers: Mapping[str, str],
) -> None:
    """Abre o GET e grava o corpo no temporário; levanta se a tentativa falha."""
    with client.stream(
        "GET", p.url, params=p.params, headers=req_headers, _call=tx.call
    ) as response:
        resumed = _check_resume(client, p, tx, response)
        _plan_size(p, tx, response)
        _record_outcome(tx, response, resumed=resumed)
        mode = _open_mode(tx, response)
        try:
            _write_body(p, tx, response, mode)
            _check_received_size(client, p, tx)
        except OSError as exc:
            # Only the writes: a failure reading the body arrives as an httpx2
            # error (see ``read_chunks``), which the attempt loop retries.
            raise StorageError(f"Could not stream download to {p.target}") from exc


def _check_resume(
    client: _Client, p: DownloadParams, tx: _Transfer, response: httpx2.Response
) -> bool:
    """Se ``resumed``: a resposta continua o parcial; senão o parcial é descartado.

    Um 200 a um pedido com ``Range`` (o servidor o ignorou) recomeça do zero; um
    206 que não casa com o parcial levanta :class:`IncompleteDownloadError`
    (``source="changed"``), que descarta o parcial na rodada seguinte.
    """
    if tx.downloaded and response.status_code == 200:
        # Server ignored Range — restart from zero.
        client.logger.debug(f"Range ignored for {p.target.name}; restarting")
        tx.discard_partial()
        tx.restarted = True
    resumed = tx.downloaded > 0
    if resumed and response.status_code == 206:
        bad_resume = _resume_mismatch(
            response.headers,
            offset=tx.downloaded,
            etag=tx.partial_etag,
            last_modified=tx.partial_lm,
            total=tx.partial_total,
        )
        if bad_resume is not None:
            changed = IncompleteDownloadError(
                f"Cannot resume {p.target.name}: "
                f"{bad_resume}; discarding the partial file"
            )
            changed.source = "changed"
            raise changed
    return resumed


def _plan_size(p: DownloadParams, tx: _Transfer, response: httpx2.Response) -> None:
    """Tamanho esperado da resposta e checagem de espaço livre antes de gravar."""
    _measure_response(p, tx, response)
    _check_disk_space(p, tx)


def _measure_response(
    p: DownloadParams, tx: _Transfer, response: httpx2.Response
) -> None:
    """Tamanho esperado da resposta, sem conferir o disco.

    ``tx.implied`` é o tamanho que a resposta sugere sem ``Content-Length``
    (``Content-Range``, ``ETag`` com tamanho ou o ``expected_size`` do chamador);
    ``tx.size_verified`` diz se algum tamanho foi afirmado, o que dispensa a guarda
    de quebra de linha final.
    """
    # With ``Content-Encoding`` the ``Content-Length`` is the wire size, not the
    # size of what is written: it is not a size to compare (nor to resume from).
    tx.encoded = _is_content_encoded(response.headers)
    tx.expected_len = (
        0 if tx.encoded else int(response.headers.get("Content-Length", 0) or 0)
    )
    tx.total = tx.downloaded + tx.expected_len
    tx.implied = _implied_total(response.headers, p.expected_size)
    tx.size_verified = tx.expected_len > 0 or tx.implied is not None


def _check_disk_space(p: DownloadParams, tx: _Transfer) -> None:
    """Levanta ``StorageError`` se o disco não comporta o que falta baixar."""
    needed_bytes = (
        (tx.total - tx.downloaded)
        if tx.expected_len > 0
        else (p.max_bytes if p.max_bytes is not None else DEFAULT_MIN_FREE_MARGIN)
    )
    if not check_free_space(p.target, required_bytes=needed_bytes):
        req_mb = needed_bytes / (1024 * 1024)
        raise StorageError(
            f"Insufficient disk space to download "
            f"{p.target.name} to {p.target.parent} "
            f"(required: {req_mb:.1f} MB)"
        )


def _record_outcome(tx: _Transfer, response: httpx2.Response, *, resumed: bool) -> None:
    """Guarda o que a resposta disse (vira o ``source_meta`` do sidecar)."""
    outcome = tx.outcome
    # A 206 that does not repeat the validators leaves the
    # ones of the response that began the file.
    outcome["etag"] = response.headers.get("ETag") or (
        tx.partial_etag if resumed else None
    )
    outcome["last_modified"] = response.headers.get("Last-Modified") or (
        tx.partial_lm if resumed else None
    )
    outcome["final_url"] = str(response.url)
    outcome["content_type"] = response.headers.get("Content-Type")
    outcome["content_length"] = tx.total if tx.expected_len > 0 else None
    outcome["date"] = response.headers.get("Date")


def _open_mode(tx: _Transfer, response: httpx2.Response) -> str:
    """Modo de abertura do temporário (``ab`` retoma, ``wb`` recomeça).

    Num arquivo novo, fixa os validadores e o tamanho da resposta que o começa.
    Se o parcial sumiu ou mudou de tamanho, o corpo que chega (só o resto) não
    serve: levanta :class:`IncompleteDownloadError` (``source="changed"``), que
    descarta o parcial e recomeça do zero na rodada seguinte.
    """
    mode = _resume_mode(tx, tx.temp_path.name)
    if mode == "wb":
        _remember_validators(tx, response)
    return mode


def _resume_mode(tx: _Transfer, name: str) -> str:
    """``ab`` se há parcial a continuar, ``wb`` se não; ``name`` rotula o erro."""
    mode = "ab" if tx.downloaded else "wb"
    if mode == "ab" and (
        not tx.temp_path.exists() or tx.temp_path.stat().st_size != tx.downloaded
    ):
        # Partial file vanished or changed underneath us.
        changed = IncompleteDownloadError(
            f"Cannot resume {name}: the partial file vanished or "
            "changed size; discarding it"
        )
        changed.source = "changed"
        raise changed
    return mode


def _remember_validators(tx: _Transfer, response: httpx2.Response) -> None:
    """Guarda os validadores e o tamanho da resposta que começa o arquivo."""
    tx.partial_etag = response.headers.get("ETag")
    tx.partial_lm = response.headers.get("Last-Modified")
    # The size the file is known to have: its
    # Content-Length or, failing that, the one its
    # own sized ETag states.
    tx.partial_total = (
        tx.expected_len
        if tx.expected_len > 0
        else (
            tx.implied[0]
            if tx.implied is not None and tx.implied[1] == "etag"
            else None
        )
    )
    tx.partial_validator = _if_range_validator(response.headers)


def _write_body(
    p: DownloadParams, tx: _Transfer, response: httpx2.Response, mode: str
) -> None:
    """Grava o corpo no temporário, com limite de bytes, prazo e ``progress``."""
    with open(tx.temp_path, mode) as stream:
        for chunk in read_chunks(response, p.chunk_size):
            if not chunk:
                continue
            stream.write(chunk)
            tx.digest.update(chunk)
            tx.downloaded += len(chunk)
            if p.max_bytes is not None and tx.downloaded > p.max_bytes:
                raise StorageError(
                    f"Download of {p.target.name} exceeded "
                    f"max_bytes limit ({p.max_bytes} bytes)"
                )
            _check_deadline(p, tx)
            if p.progress is not None:
                p.progress(tx.downloaded, tx.total)
        stream.flush()
        os.fsync(stream.fileno())


def _read_error(exc: OSError) -> httpx2.TransportError:
    """O erro de rede (repetível) em que um ``OSError`` da leitura se transforma."""
    message = str(exc) or type(exc).__name__
    if isinstance(exc, TimeoutError):
        return httpx2.ReadTimeout(message)
    return httpx2.ReadError(message)


def read_chunks(response: httpx2.Response, chunk_size: int) -> Iterator[bytes]:
    """Os pedaços do corpo da resposta; um ``OSError`` da leitura vira erro de rede.

    Um ``OSError`` (``ConnectionResetError``, ``TimeoutError``...) levantado ao LER
    o corpo é falha de rede, transitória, e entra na política de tentativas como o
    ``httpx2.ReadError``. Quem grava só trata como erro de disco o ``OSError`` da
    ESCRITA, que não passa por aqui.
    """
    try:
        yield from response.iter_bytes(chunk_size=chunk_size)
    except OSError as exc:
        raise _read_error(exc) from exc


async def aread_chunks(
    response: httpx2.Response, chunk_size: int
) -> AsyncIterator[bytes]:
    """Versão assíncrona de :func:`read_chunks`."""
    try:
        async for chunk in response.aiter_bytes(chunk_size=chunk_size):
            yield chunk
    except OSError as exc:
        raise _read_error(exc) from exc


def _check_deadline(p: DownloadParams, tx: _Transfer) -> None:
    """Levanta ``DeadlineExceededError`` se o prazo do host (o download todo) passou."""
    policy = tx.policy
    if policy is None or policy.deadline is None:
        return
    if (time.monotonic() - tx.start_monotonic) > policy.deadline:
        raise DeadlineExceededError(
            f"Download deadline of {policy.deadline}s exceeded for {p.url}"
        )


def _check_received_size(client: _Client, p: DownloadParams, tx: _Transfer) -> None:
    """Confere os bytes recebidos com o tamanho que a resposta afirmou."""
    if tx.expected_len > 0 and tx.downloaded != tx.total:
        raise StorageError(
            f"Incomplete download for {p.target.name}: "
            f"received {tx.downloaded} bytes, expected {tx.total}"
        )
    _check_implied_size(client, p, tx)


def _check_implied_size(client: _Client, p: DownloadParams, tx: _Transfer) -> None:
    """Confere os bytes recebidos com o tamanho que a resposta só sugeriu."""
    implied = tx.implied
    if implied is None:
        return
    if _is_incomplete(implied, tx.downloaded, client.logger):
        incomplete = IncompleteDownloadError(
            f"Incomplete download for {p.target.name}: "
            f"received {tx.downloaded} bytes, "
            f"{implied[1]} implies {implied[0]}"
        )
        incomplete.source = implied[1]
        raise incomplete
    if tx.downloaded != implied[0]:
        # Accepted only because a heuristic (ETag or
        # catalog) was smaller than the body: the size
        # check proves nothing, keep the final-newline
        # guard.
        tx.size_verified = False


def _skip_if_fresh(client: HttpClient, p: DownloadParams) -> Path | None:
    """O alvo, se o arquivo (ou só o sidecar) já está atualizado; senão ``None``.

    Um HEAD que falha (erro definitivo, ou erro transitório depois de esgotadas as
    tentativas) não impede o download: é "sem informação" e devolve ``None``. A
    exceção é a fonte que não aceitou conexão (ver :func:`_on_head_failure`): aí o
    download termina sem pedir o GET. Com ``force`` o HEAD é feito mesmo assim, mas
    o veredito é ignorado. Quando pula, enriquece o sidecar com o que o HEAD
    ensinou.
    """
    try:
        head = client.head_or_get(p.url, params=p.params, headers=p.headers)
    except (FetchError, RetryError) as exc:
        _on_head_failure(client, p, exc)
        return None
    return _fresh_target(client, p, head)


_CONNECT_ERRORS = (httpx2.ConnectError, httpx2.ConnectTimeout)
"""Os erros de "não conectou" do cliente: ``ConnectError`` (recusa, rede fora,
falha de resolução de nome ou do aperto de mão TLS) e ``ConnectTimeout``."""


def _never_connected(exc: BaseException) -> bool:
    """O HEAD esgotou as tentativas e NENHUMA delas conseguiu conectar.

    ``RetryError.errors`` guarda a exceção de cada tentativa; todas têm de ser
    ``ConnectError`` ou ``ConnectTimeout``. ``ReadTimeout``, ``RemoteProtocolError``
    (a conexão existiu), 5xx e 4xx não contam, e basta uma tentativa dessas para o
    HEAD valer como "sem informação". Um ``RetryError`` sem a lista (o que desistiu
    por um ``Retry-After`` longo demais) também não conta.
    """
    return (
        isinstance(exc, RetryError)
        and bool(exc.errors)
        and all(isinstance(e, _CONNECT_ERRORS) for e in exc.errors)
    )


def _on_head_failure(client: _Client, p: DownloadParams, exc: Exception) -> None:
    """O HEAD de frescor falhou: segue para o GET ou encerra o download.

    Encerra, sem GET e sem tocar em disco, quando a fonte está fora do ar:

    - nenhuma das tentativas do HEAD conseguiu conectar (:func:`_never_connected`):
      levanta :class:`~quantilica.core.retry.RetryError`, o tipo que o chamador veria
      se o GET falhasse por conexão, com a causa original encadeada;
    - o disjuntor do host está aberto (``CircuitOpenError``): o próprio GET seria
      recusado, então o erro sobe igual.

    Qualquer outro erro (5xx, 4xx, ``ReadTimeout``, resposta inválida, prazo do
    host) é "sem informação": registra e deixa o download seguir.
    """
    if isinstance(exc, CircuitOpenError):
        raise exc
    if _never_connected(exc):
        assert isinstance(exc, RetryError)
        raise RetryError(
            f"The source did not accept a connection on the freshness check "
            f"(HEAD) for {p.target.name} after {exc.attempts} attempt(s); "
            "download not attempted",
            attempts=exc.attempts,
            errors=exc.errors,
        ) from exc
    client.logger.debug(
        f"Could not check freshness for {p.target.name} ({exc}); will (re)download"
    )


def _fresh_target(
    client: _Client, p: DownloadParams, head: httpx2.Response
) -> Path | None:
    """O alvo, se o HEAD mostra que está atualizado (e não há ``force``)."""
    if p.force:
        return None
    for target in _fresh_candidates(p, head):
        up_to_date, ephemeral = _head_fresh(
            head, target, check_size=p.check_size, expected_size=p.expected_size
        )
        if up_to_date:
            return _confirm_fresh(client, p, head, target, ephemeral=ephemeral)
    return None


def _fresh_candidates(p: DownloadParams, head: httpx2.Response) -> list[Path]:
    """Onde procurar a versão em dia: só o alvo, ou os nomes pela data do HEAD.

    Com ``target_for_last_modified`` e um ``Last-Modified`` no HEAD, o nome pela
    data que o servidor diz agora, o irmão com hora (onde vai a segunda edição do
    mesmo dia) e, por último, o alvo pedido (que pode ter sido calculado com uma
    consulta mais antiga). Sem a opção, só o alvo.
    """
    candidates = [p.target]
    if p.target_for_last_modified is None:
        return candidates
    from .lake import timed_version_path

    modified = parse_remote_datetime(head.headers.get("Last-Modified"))
    if modified is None:
        return candidates
    wanted = p.target_for_last_modified(modified)
    found = [wanted, timed_version_path(wanted, modified), p.target]
    return list(dict.fromkeys(found))


def _confirm_fresh(
    client: _Client,
    p: DownloadParams,
    head: httpx2.Response,
    target: Path,
    *,
    ephemeral: bool,
) -> Path:
    """O alvo em dia: registra e completa o sidecar com o que o HEAD ensinou."""
    if ephemeral:
        client.logger.debug(
            f"File (ephemeral) is up to date via manifest: {target.name}"
        )
    else:
        client.logger.debug(f"File is up to date: {target.name}")
    _enrich_sidecar_from_head(
        target,
        head,
        ephemeral=ephemeral,
        requested_url=_requested_url(p.url, p.params),
        source_modified=p.source_modified,
        modified_source=p.modified_source,
        logger=client.logger,
    )
    return target


def _verify_payload(p: DownloadParams, temp_path: Path, *, size_verified: bool) -> None:
    """Confere o conteúdo do temporário antes de promovê-lo (levanta se não presta)."""
    check_payload(
        temp_path,
        p.target.name,
        expect_header=p.expect_header,
        allow_header_only=p.allow_header_only,
        require_final_newline=not size_verified,
    )
    if p.expected_format is not None:
        validate_payload_signature(temp_path, p.expected_format)


def _response_modified(outcome: Mapping[str, Any]) -> dt.datetime | None:
    """O ``Last-Modified`` da resposta do GET como ``datetime`` com fuso, ou ``None``.

    Mantém o fuso em que o servidor escreveu a data (``GMT``, em toda data HTTP
    válida), para que ``.date()`` dê o mesmo dia que quem lê o cabeçalho cru.
    """
    return parse_remote_datetime(outcome.get("last_modified"))


def _stamp_from_response(
    client: HttpClient, p: DownloadParams, tx: _Transfer
) -> tuple[Path, bool]:
    """O destino final pela data do arquivo baixado e se ele já guarda este conteúdo.

    Só roda com ``target_for_last_modified``, depois do corpo baixado e validado
    no temporário. Sem ``Last-Modified`` na resposta o destino pedido vale.
    Devolve ``(destino, existe)``: com ``existe`` o
    arquivo do destino já tem exatamente este conteúdo e não se regrava nada.
    O nome irmão, sem ``Last-Modified``, leva a hora do ``Date`` da resposta (ou
    a do relógio local).

    Nunca sobrescreve um bruto com conteúdo diferente: se o destino calculado
    está ocupado por outro conteúdo, o arquivo vai para o irmão com o carimbo de
    hora do próprio ``Last-Modified`` (``@AAAAMMDDTHHMMSS``); se esse também está
    ocupado por outro conteúdo, levanta :class:`StorageError`, sem apagar nada.
    Um destino ocupado por um arquivo que não confere com o próprio manifesto
    (cópia truncada ou corrompida) não conta como ocupado e é substituído.
    """
    from .lake import timed_version_path

    assert p.target_for_last_modified is not None
    modified = _response_modified(tx.outcome)
    wanted = p.target
    if modified is not None:
        wanted = p.target_for_last_modified(modified)
    # A sibling needs a time to be named by: the file's own, else the server's
    # clock (``Date``), else ours.
    moment = (
        modified
        or parse_remote_datetime(tx.outcome.get("date"))
        or dt.datetime.now(dt.UTC)
    )
    if wanted != p.target:
        client.logger.debug(
            f"Stamping {p.target.name} as {wanted.name} "
            f"(Last-Modified of the downloaded file)"
        )
    candidates = [wanted]
    sibling = timed_version_path(wanted, moment)
    if sibling != wanted:
        candidates.append(sibling)
    for candidate in candidates:
        verdict = _occupant(candidate, tx.outcome["sha256"])
        if verdict == "same":
            return candidate, True
        if verdict == "free":
            if candidate is not wanted:
                client.logger.info(
                    f"{wanted.name} already holds other content; "
                    f"keeping the new edition as {candidate.name}"
                )
            return candidate, False
    raise StorageError(
        f"Cannot keep the new edition of {wanted.name}: it and "
        f"{candidates[-1].name} already hold other content; nothing was changed"
    )


def _occupant(path: Path, sha256: str) -> str:
    """O que ocupa ``path`` diante de um conteúdo de ``sha256``.

    ``"free"``: pode gravar (não existe, ou existe e não confere com o próprio
    manifesto, caso em que é cópia truncada ou corrompida e se substitui);
    ``"same"``: já guarda este conteúdo; ``"other"``: guarda conteúdo diferente
    e confere com o manifesto (ou não há manifesto para dizer o contrário), e
    portanto nunca se sobrescreve. Sem o arquivo, o manifesto que sobrou
    (retenção só do sidecar) com outro ``sha256`` também ocupa o nome.
    """
    manifest = read_manifest_sidecar(path)
    recorded = (manifest.sha256 or "").lower() if manifest is not None else ""
    if not path.is_file():
        if manifest_sidecar_path(path).exists() and recorded not in ("", sha256):
            return "other"
        return "free"
    actual = sha256_file(path).lower()
    if actual == sha256:
        return "same"
    if recorded and recorded != actual:
        return "free"
    return "other"


def _keep_identical_version(
    client: HttpClient,
    p: DownloadParams,
    temp_path: Path,
    outcome: Mapping[str, Any],
    target: Path,
) -> Path | None:
    """Deduplicação por sha256: a versão vigente com o mesmo conteúdo, ou ``None``.

    Com ``deduplicate_by_sha256``, procura na pasta uma versão do mesmo arquivo
    lógico com o mesmo sha256. Achando, descarta o temporário, ajusta o mtime da
    versão mantida, completa o sidecar dela e registra a confirmação
    (``verified_at``) nela e no irmão que descreve o endereço final.
    """
    if not p.deduplicate_by_sha256:
        return None
    existing = _find_existing_by_sha256(target, outcome["sha256"], client.logger)
    if existing is None:
        return None
    client.logger.debug(
        f"CAS-by-SHA256 deduplication: returning existing "
        f"{existing.name} instead of creating new {target.name}"
    )
    # Clean up temp file
    with contextlib.suppress(OSError):
        temp_path.unlink()
    _confirm_kept(client, p, existing, outcome)
    return existing


def _keep_existing(
    client: HttpClient, p: DownloadParams, existing: Path, outcome: Mapping[str, Any]
) -> None:
    """O destino já guarda este conteúdo: não regrava o dado, só o confirma.

    O manifesto que existe é preservado (só se completa o que faltava e se
    registra ``verified_at``); sem manifesto, grava o que descreve o arquivo.
    """
    if not manifest_sidecar_path(existing).exists():
        _publish(p, outcome, existing)
        return
    _confirm_kept(client, p, existing, outcome)


def _confirm_kept(
    client: HttpClient, p: DownloadParams, existing: Path, outcome: Mapping[str, Any]
) -> None:
    """A versão mantida vale: mtime, sidecar completado e ``verified_at``."""
    # Sync mtime (the kept version already has its manifest)
    _sync_mtime_from_last_modified(existing, outcome.get("last_modified"))
    _enrich_sidecar_from_outcome(
        existing,
        outcome,
        requested_url=_requested_url(p.url, p.params),
        source_modified=p.source_modified,
        modified_source=p.modified_source,
        logger=client.logger,
    )
    _mark_verified(existing, client.logger)
    _mark_verified_sibling_for_url(
        existing,
        outcome["sha256"],
        outcome.get("final_url", p.url),
        client.logger,
    )


def _find_existing_by_sha256(
    target: Path,
    sha256: str,
    logger: logging.Logger,
) -> Path | None:
    """Find an existing file in the same directory with matching SHA-256.

    Used for CAS-by-SHA256 deduplication ("remote_only + CAS sha256" policy):
    when a source regenerates files daily with identical content, we avoid
    creating a new @YYYYMMDD version by matching against existing manifests.
    Legacy files without the ``@YYYYMMDD`` stamp (same logical key and
    extension) are also matched; their SHA-256 comes from the manifest or,
    when there is none, is computed from the file itself.

    Args:
        target: The target path that would be created (includes @timestamp).
        sha256: The SHA-256 of the newly downloaded content.
        logger: Logger for debug output.

    Returns:
        Path to existing file with matching SHA-256, or None if not found.
    """
    from .files import sha256_file
    from .lake import file_key

    # A chave lógica ignora a extensão e o carimbo ``@AAAAMMDD``; o arquivo
    # legado (sem ``@``) tem a mesma chave do nome com carimbo.
    if "@" not in target.stem:
        return None
    base_key = file_key(target)
    ext = target.suffix.lower()
    directory = target.parent

    if not directory.exists():
        return None

    for existing in directory.iterdir():
        if not existing.is_file():
            continue
        if existing.name == target.name:
            continue
        if existing.name.endswith(".manifest.json"):
            continue
        if existing.suffix.lower() != ext:
            continue
        if file_key(existing) != base_key:
            continue

        existing_sha: str | None = None
        manifest_path = existing.with_name(f"{existing.name}.manifest.json")
        try:
            if manifest_path.exists():
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                existing_sha = manifest.get("sha256")
            elif "@" not in existing.stem:
                # Arquivo legado sem carimbo e sem manifesto: calcula o hash.
                existing_sha = sha256_file(existing)
        except (OSError, ValueError):
            continue
        if existing_sha == sha256:
            logger.debug(
                f"CAS-by-SHA256 match found: {existing.name} has same content "
                f"as {target.name}, skipping new version creation"
            )
            return existing
    return None


def _publish(
    p: DownloadParams, outcome: Mapping[str, Any], target: Path | None = None
) -> None:
    """Depois da promoção: mtime pelo ``Last-Modified`` e o sidecar do download.

    ``target`` é onde o arquivo ficou (o do pedido, se omitido).
    """
    target = target or p.target
    _sync_mtime_from_last_modified(target, outcome.get("last_modified"))
    # ``head`` may be unbound when the freshness check failed with
    # a FetchError (e.g. HEAD 404/5xx) — always read headers captured
    # from the successful GET stream in ``outcome`` instead.
    _write_manifest(
        target,
        source_id=p.source_id,
        dataset_id=p.dataset_id,
        url=outcome.get("final_url", p.url),
        sha256=outcome["sha256"],
        size_bytes=outcome["size_bytes"],
        producer=p.producer,
        source_meta=_source_meta_from_outcome(
            outcome,
            requested_url=_requested_url(p.url, p.params),
            source_modified=p.source_modified,
            modified_source=p.modified_source,
        ),
    )
