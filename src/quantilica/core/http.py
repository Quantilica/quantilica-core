"""HTTP helpers for data clients and ingestion jobs."""

from __future__ import annotations

import contextlib
import dataclasses  # noqa: F401
import datetime as dt  # noqa: F401
import email.utils  # noqa: F401
import json  # noqa: F401
import logging
import math  # noqa: F401
import os  # noqa: F401
import re  # noqa: F401
import ssl  # noqa: F401
import struct  # noqa: F401
import tempfile  # noqa: F401
import threading
import time
import warnings  # noqa: F401
from collections.abc import (  # noqa: F401
    AsyncGenerator,
    Callable,
    Mapping,
)
from dataclasses import dataclass  # noqa: F401
from http.cookiejar import CookieJar
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit  # noqa: F401

import httpx2

from .dates import isoformat_utc  # noqa: F401
from .exceptions import (  # noqa: F401
    DeadlineExceededError as DeadlineExceededError,
)
from .exceptions import (  # noqa: F401
    FetchError,
    StorageError,
    TooManyRedirects,
)
from .files import (  # noqa: F401
    DEFAULT_MIN_FREE_MARGIN,
    check_free_space,
    ensure_parent,
    remove_stale_atomic_temps,
    write_bytes_atomic,
)
from .http_async import AsyncHttpClient  # noqa: F401
from .http_base import (  # noqa: F401
    _CONTENT_RANGE_RE,
    _CONTENT_RANGE_TOTAL_RE,
    _DEFAULT_MAX_REDIRECTS,
    _FALSE_VALUES,
    _HTML_SUFFIXES,
    _TRUE_VALUES,
    BROWSER_HEADERS,
    DEFAULT_LIMITS,
    DEFAULT_MAX_RESUMES,
    DEFAULT_RETRY_EXCEPTIONS,
    DEFAULT_STREAM_CHUNK_SIZE,
    DEFAULT_TIMEOUT,
    DEFAULT_USER_AGENT,
    RETRY_STATUS_CODES,
    HttpStatusError,
    IncompleteDownloadError,
    MaintenancePageError,
    ProgressCallback,
    RetryableHttpStatusError,
    VerifyOption,
    _expects_html,
    _html_where_data_expected,
    _if_range_validator,
    _implied_total,
    _is_content_encoded,
    _is_incomplete,
    _resume_mismatch,
    resolve_verify_from_env,
)
from .http_downloads_api import _HttpDownloads
from .http_freshness import (  # noqa: F401
    _catalog_size_if_unstated,
    _etag_size_for_freshness,
    _head_fresh,
    _is_remote_more_recent,
    _is_up_to_date_via_manifest,
    _parse_http_datetime,
    _size_says_stale,
    is_remote_more_recent,
)
from .http_host_traffic import _HostTraffic
from .http_policy import (  # noqa: F401
    _RETRY_AFTER_CEILING,
    HostPolicy,
    RateLimiter,
    _LogicalCall,
    _parse_retry_after,
    _RateLimiter,
)
from .http_reads import _HttpReads
from .http_sidecar import (  # noqa: F401
    _clean,
    _enrich_sidecar,
    _enrich_sidecar_from_head,
    _enrich_sidecar_from_outcome,
    _iso_utc_or_none,
    _open_atomic_temp,
    _recorded_size,
    _requested_url,
    _resolve_modified,
    _source_meta_from_head,
    _source_meta_from_outcome,
    _sync_mtime_from_last_modified,
    _write_manifest,
)
from .http_zip import (  # noqa: F401
    ZipMember,
    remote_zip_members,
)
from .logging import (
    bind_context,
    get_logger,
)
from .manifests import (  # noqa: F401
    DownloadManifest,
    ModifiedSource,
    SourceMetadata,
    enrich_sidecar_source_meta,
    etag_implied_size,
    has_source_metadata,
    manifest_matches_remote,
    manifest_sidecar_path,
    mark_sidecar_url_confirmed,
    mark_sidecar_verified,
    parse_remote_datetime,
    write_manifest_sidecar,
)
from .ratelimit import (  # noqa: F401
    HostGuard,
    looks_like_maintenance_html,
)
from .retry import (  # noqa: F401
    DEFAULT_RETRY_AFTER_MAX,
    async_retry_call,
    retry_call,
)
from .sidecar import (
    _newest_sibling_describing,
    _read_sidecar,
    _sidecar_describes,
)
from .storage import ExpectedFormat  # noqa: F401

# O que mudou de arquivo continua sendo, para pickle, ``repr`` e traceback,
# de ``quantilica.core.http``.
for _movido in (
    AsyncHttpClient,
    HttpStatusError,
    RetryableHttpStatusError,
    MaintenancePageError,
    IncompleteDownloadError,
    HostPolicy,
    RateLimiter,
    ZipMember,
    _LogicalCall,
    is_remote_more_recent,
    remote_zip_members,
    resolve_verify_from_env,
):
    _movido.__module__ = __name__
del _movido

HOST_SLOT_WARN_AFTER = 60.0
"""Seconds a request waits for a ``max_concurrency`` slot before logging a warning."""

__all__ = [
    "AsyncHttpClient",
    "BROWSER_HEADERS",
    "DEFAULT_LIMITS",
    "DEFAULT_MAX_RESUMES",
    "DEFAULT_RETRY_EXCEPTIONS",
    "DEFAULT_RETRY_AFTER_MAX",
    "IncompleteDownloadError",
    "DEFAULT_STREAM_CHUNK_SIZE",
    "DEFAULT_TIMEOUT",
    "DEFAULT_USER_AGENT",
    "HostPolicy",
    "HttpClient",
    "HttpStatusError",
    "MaintenancePageError",
    "ProgressCallback",
    "RETRY_STATUS_CODES",
    "RateLimiter",
    "RetryableHttpStatusError",
    "TooManyRedirects",
    "VerifyOption",
    "ZipMember",
    "is_remote_more_recent",
    "remote_zip_members",
    "resolve_verify_from_env",
]


class HttpClient(_HostTraffic, _HttpReads, _HttpDownloads):
    """Small synchronous HTTP client wrapper around ``httpx2``."""

    def __init__(
        self,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        headers: Mapping[str, str] | None = None,
        follow_redirects: bool = True,
        attempts: int = 3,
        retry_base_delay: float = 1.0,
        max_resumes: int = DEFAULT_MAX_RESUMES,
        retry_after_max: float | None = DEFAULT_RETRY_AFTER_MAX,
        verify: VerifyOption = True,
        transport: httpx2.BaseTransport | None = None,
        logger: logging.Logger | None = None,
        cookies: httpx2.Cookies | None = None,
        limits: httpx2.Limits | None = None,
        emulate_browser: bool = False,
        min_interval: float = 0.0,
        host_policies: Mapping[str, HostPolicy] | None = None,
        jitter: float = 0.5,
        http2: bool = False,
    ) -> None:
        if emulate_browser:
            default_headers: dict[str, str] = dict(BROWSER_HEADERS)
            # Accept-Encoding seguro: nunca anunciar br/zstd (BCB retorna 406).
            default_headers.setdefault("Accept-Encoding", "gzip, deflate")
            if headers:
                default_headers.update(headers)
            # Garante que Accept-Encoding não seja sobrescrito com br/zstd.
            if "Accept-Encoding" in (headers or {}):
                ae = (headers or {}).get("Accept-Encoding", "")
                if "br" in ae or "zstd" in ae:
                    default_headers["Accept-Encoding"] = "gzip, deflate"
        else:
            default_headers = {"User-Agent": DEFAULT_USER_AGENT}
            if headers:
                default_headers.update(headers)
        self.timeout = timeout
        self.headers = default_headers
        self.follow_redirects = follow_redirects
        self.attempts = attempts
        self.retry_base_delay = retry_base_delay
        self.max_resumes = max_resumes
        self.retry_after_max = retry_after_max
        self.verify = verify
        self.transport = transport
        self.logger = logger or get_logger(__name__)
        self.cookies = cookies or httpx2.Cookies()
        self.limits = limits or DEFAULT_LIMITS
        self.emulate_browser = emulate_browser
        self.host_policies = {
            host.lower(): policy for host, policy in (host_policies or {}).items()
        }
        self.jitter = float(jitter)
        self.http2 = http2
        self._rate_limiter = _RateLimiter(max(0.0, float(min_interval)))
        self._host_guards: dict[str, HostGuard] = {}
        self._sleep: Callable[[float], None] = time.sleep
        self._clock: Callable[[], float] = time.monotonic
        self._host_semaphores: dict[str, threading.BoundedSemaphore] = {}
        self._host_slots_held = threading.local()
        self._lock = threading.Lock()
        self._client: httpx2.Client | None = None
        self._limit_clients: dict[int, httpx2.Client] = {}

    @contextlib.contextmanager
    def _host_slot(self, url: str):
        """Hold one of the ``max_concurrency`` slots of the host of ``url``.

        A no-op for hosts without policy (or ``max_concurrency <= 0``). It is
        taken *before* the pacing token, so the spacing between requests is
        counted from the moment a request is really allowed to start, and it
        is released on any exit of the block (exception, abandoned stream).

        Re-entrant per thread: a thread that already holds the slot of a host
        (a ``stream()`` body that calls ``get()`` on the same host) does not
        take a second one, which would deadlock with ``max_concurrency=1``.
        The slot is released when the *last* block of the thread on that host
        ends, in whatever order the blocks close.

        A wait for the slot longer than :data:`HOST_SLOT_WARN_AFTER` seconds
        logs one warning (host and thread) and keeps waiting: it never raises.
        """
        policy = self._policy_for(url)
        if policy is None or policy.max_concurrency <= 0:
            yield
            return
        host = self._extract_host(url)
        held: dict[str, list[Any]] | None = getattr(
            self._host_slots_held, "hosts", None
        )
        if held is None:
            held = self._host_slots_held.hosts = {}
        entry = held.get(host)
        if entry is None:
            with self._lock:
                semaphore = self._host_semaphores.get(host)
                if semaphore is None:
                    semaphore = self._host_semaphores[host] = (
                        threading.BoundedSemaphore(policy.max_concurrency)
                    )
            if not semaphore.acquire(timeout=HOST_SLOT_WARN_AFTER):
                self.logger.warning(
                    f"Waiting more than {HOST_SLOT_WARN_AFTER:g}s for a free "
                    f"slot of {host} (max_concurrency={policy.max_concurrency}, "
                    f"thread {threading.current_thread().name}); a stream() "
                    f"body must not call another host that has a policy"
                )
                semaphore.acquire()
            entry = held[host] = [0, semaphore]
        entry[0] += 1
        try:
            yield
        finally:
            entry[0] -= 1
            if entry[0] == 0:
                held.pop(host, None)
                entry[1].release()

    @property
    def min_interval(self) -> float:
        """Minimum spacing in seconds between consecutive requests."""
        return self._rate_limiter.min_interval

    @min_interval.setter
    def min_interval(self, value: float) -> None:
        self._rate_limiter.min_interval = max(0.0, float(value))

    def _redirect_limit(self, url: str) -> int:
        """Redirects one request to ``url`` may follow (its host policy's, or 20)."""
        policy = self._policy_for(url)
        return _DEFAULT_MAX_REDIRECTS if policy is None else policy.max_redirects

    def _build_client(
        self,
        max_redirects: int = _DEFAULT_MAX_REDIRECTS,
        *,
        cookies: httpx2.Cookies | CookieJar | None = None,
    ) -> httpx2.Client:
        return httpx2.Client(
            timeout=self.timeout,
            follow_redirects=self.follow_redirects,
            max_redirects=max_redirects,
            headers=self.headers,
            verify=self.verify,
            transport=self.transport,
            cookies=self.cookies if cookies is None else cookies,
            limits=self.limits,
            http2=self.http2,
        )

    def _persistent_client(self, url: str) -> httpx2.Client:
        """The persistent client, or a sibling with the redirect limit of ``url``.

        ``httpx2`` fixes the redirect limit per client, so a host whose policy
        asks for another limit gets its own client (built once, same limits and
        TLS settings), closed with the persistent one. The sibling uses the
        *same cookie jar* as the persistent client (``httpx2.Cookies`` copies a
        ``Cookies`` it is given but adopts a bare ``CookieJar``), so a cookie set
        by a host with a policy reaches the hosts without one and vice versa,
        redirect hops included.
        """
        client = self._client
        assert client is not None
        limit = self._redirect_limit(url)
        if limit == client.max_redirects:
            return client
        with self._lock:
            sibling = self._limit_clients.get(limit)
            if sibling is None:
                sibling = self._limit_clients[limit] = self._build_client(
                    limit, cookies=client.cookies.jar
                )
        return sibling

    def _get_client(self, url: str | None = None) -> tuple[httpx2.Client, bool]:
        """Retorna (client, is_persistent)."""  # noqa: E501
        if self._client is not None:
            if url is None:
                return self._client, True
            return self._persistent_client(url), True
        if url is None:
            return self._build_client(), False
        return self._build_client(self._redirect_limit(url)), False

    def __enter__(self) -> HttpClient:
        if self._client is None:
            self._client = self._build_client()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            siblings, self._limit_clients = list(self._limit_clients.values()), {}
        try:
            for sibling in siblings:
                sibling.close()
        finally:
            if self._client is not None:
                try:
                    self._client.close()
                finally:
                    self._client = None

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        data: Any | None = None,
        content: bytes | None = None,
        json: Any | None = None,  # noqa: F811
    ) -> httpx2.Response:
        """Perform an HTTP request with retries.

        Args:
            method: The HTTP method to use.
            url: The URL to request.
            params: Optional query parameters.
            headers: Optional headers.
            data: Optional form data.
            content: Optional byte content.
            json: Optional JSON data.

        Returns:
            httpx2.Response: The HTTP response.

        Raises:
            RetryableHttpStatusError: If a retryable status is received and
                attempts are exhausted.
            HttpStatusError: If a non-retryable error status is received.
            DeadlineExceededError: The host policy's ``deadline`` passed
                since the call began (retries and waits included); never
                retried.
        """
        call = _LogicalCall(self._clock())

        def attempt(ticket: int | None) -> httpx2.Response:
            start = time.perf_counter()
            client, is_persistent = self._get_client(url)

            def _send(c: httpx2.Client) -> httpx2.Response:
                try:
                    return c.request(
                        method,
                        url,
                        params=params,
                        headers=headers,
                        data=data,
                        content=content,
                        json=json,
                    )
                except httpx2.TooManyRedirects as exc:
                    limit = self._redirect_limit(url)
                    raise TooManyRedirects(
                        f"Too many redirects for {url} (limit: {limit})"
                    ) from exc

            if is_persistent:
                response = _send(client)
                self.cookies.update(response.cookies)
            else:
                with client as c:
                    response = _send(c)
                    self.cookies.update(response.cookies)

            elapsed = time.perf_counter() - start
            self.logger.debug(
                bind_context(
                    "HTTP Request",
                    method=method,
                    url=str(response.url),
                    status=response.status_code,
                    elapsed=f"{elapsed:.3f}s",
                )
            )
            backoff = self._note_response(
                method, url, response, inspect_body=True, ticket=ticket, call=call
            )
            # After booking: a late answer is discarded, but what it says about
            # the host (a 429 pause, a 405) is still true.
            self._enforce_deadline(url, call)
            if response.status_code in RETRY_STATUS_CODES:
                retry_after = (
                    backoff
                    if backoff is not None
                    else _parse_retry_after(response.headers.get("Retry-After"))
                )
                raise RetryableHttpStatusError(
                    str(response.url), response.status_code, retry_after=retry_after
                )
            try:
                response.raise_for_status()
            except httpx2.HTTPStatusError as exc:
                raise HttpStatusError(str(response.url), response.status_code) from exc
            return response

        def do_request() -> httpx2.Response:
            with self._host_slot(url):
                self._enforce_deadline(url, call)
                ticket = self._acquire_rate_limits(url)
                try:
                    return attempt(ticket)
                except DeadlineExceededError:
                    # A slow answer says nothing about the host being down.
                    self._release_probe(url, ticket)
                    raise
                finally:
                    # A half-open probe that ended in 5xx, 429 or a network
                    # error never reported: count it as a failure, free the
                    # slot.
                    self._settle_probe(url, ticket)

        return retry_call(
            do_request,
            attempts=self.attempts,
            base_delay=self.retry_base_delay,
            jitter=self.jitter,
            retry_exceptions=DEFAULT_RETRY_EXCEPTIONS,
            max_retry_after=self.retry_after_max,
            sleep=lambda seconds: self._sleep_within_deadline(url, call, seconds),
        )

    @contextlib.contextmanager
    def stream(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        data: Any | None = None,
        _call: _LogicalCall | None = None,
    ):
        """Open a streaming HTTP request.

        Args:
            method: The HTTP method to use.
            url: The URL to request.
            params: Optional query parameters.
            headers: Optional headers.
            data: Optional form data.
            _call: Private. The logical call (``get_bytes``, a download) this
                stream is one attempt of, so that its retries count at most one
                failure for the circuit breaker.

        Yields:
            httpx2.Response: The HTTP response stream.

        Raises:
            HttpStatusError: If a non-retryable error status is received.

        Note:
            The body is not read here, so ``stream()`` feeds the host guard
            with the status only (``429``, ``breaker_statuses``) and never
            runs the HTML maintenance-page detection.

            For a host with a :class:`HostPolicy`, the ``max_concurrency``
            slot is held until the ``with`` block ends (the whole body), and
            is released even if the block raises. A context manager that is
            opened and never closed releases the slot when its generator is
            finalized, which is immediate in CPython unless the object sits
            in a reference cycle (then only when the garbage collector runs).

            The body must not call another host that also has a policy: two
            threads that each hold a slot of one host while waiting for the
            other's (``max_concurrency=1``) deadlock. Same-host calls from
            the body are safe (the thread reuses its slot). A wait longer
            than :data:`HOST_SLOT_WARN_AFTER` logs a warning.
        """
        with self._host_slot(url):
            ticket = self._acquire_rate_limits(url)
            try:
                with self._stream_response(
                    method,
                    url,
                    params=params,
                    headers=headers,
                    data=data,
                    ticket=ticket,
                    call=_call,
                ) as response:
                    yield response
            finally:
                self._settle_probe(url, ticket)

    @contextlib.contextmanager
    def _stream_response(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None,
        headers: Mapping[str, str] | None,
        data: Any | None,
        ticket: int | None,
        call: _LogicalCall | None = None,
    ):
        if self._client is not None:
            # Sessão persistente — reusa o pool.
            with self._persistent_client(url).stream(
                method, url, params=params, headers=headers, data=data
            ) as response:  # noqa: E501
                self.cookies.update(response.cookies)
                backoff = self._note_response(
                    method, url, response, ticket=ticket, call=call
                )
                if response.status_code in RETRY_STATUS_CODES:
                    raw_ra = response.headers.get("Retry-After")
                    retry_after = (
                        backoff if backoff is not None else _parse_retry_after(raw_ra)
                    )
                    raise RetryableHttpStatusError(
                        str(response.url),
                        response.status_code,
                        retry_after=retry_after,
                    )
                try:
                    response.raise_for_status()
                except httpx2.HTTPStatusError as exc:
                    url_str = str(response.url)
                    raise HttpStatusError(url_str, response.status_code) from exc
                yield response
        else:
            request_headers = dict(self.headers)
            if headers:
                request_headers.update(headers)
            with httpx2.Client(
                timeout=self.timeout,
                follow_redirects=self.follow_redirects,
                max_redirects=self._redirect_limit(url),
                headers=request_headers,
                verify=self.verify,
                transport=self.transport,
                cookies=self.cookies,
                limits=self.limits,
            ) as client:
                with client.stream(method, url, params=params, data=data) as response:
                    self.cookies.update(response.cookies)
                    backoff = self._note_response(
                        method, url, response, ticket=ticket, call=call
                    )
                    if response.status_code in RETRY_STATUS_CODES:
                        retry_after = (
                            backoff
                            if backoff is not None
                            else _parse_retry_after(response.headers.get("Retry-After"))
                        )
                        raise RetryableHttpStatusError(
                            str(response.url),
                            response.status_code,
                            retry_after=retry_after,
                        )
                    try:
                        response.raise_for_status()
                    except httpx2.HTTPStatusError as exc:
                        url_str = str(response.url)
                        raise HttpStatusError(url_str, response.status_code) from exc
                    yield response


def _mark_verified(target: Path, logger: logging.Logger) -> None:
    """CAS hit: record that this download confirmed the kept version is current.

    No new version exists, so the sidecar's ``fetched_at`` stays; ``verified_at``
    is what tells a later planner the URL was observed now. Never fails the
    download.
    """
    try:
        mark_sidecar_verified(target)
    except Exception as exc:
        logger.warning(f"Could not record the verification of {target.name}: {exc}")


def _mark_verified_sibling_for_url(
    kept: Path, sha256: str, url: str, logger: logging.Logger
) -> None:
    """CAS hit: the confirmation also reaches the sibling that describes ``url``.

    The kept version may have been fetched from another address (the source
    renamed the file and now redirects the old name): its sidecar keeps the URL of
    that capture, while a planner looks the confirmation up in the sidecar whose
    ``url`` (or ``source_meta.requested_url``) is the one it sees now, the final
    one. When the kept sidecar does not describe ``url``, the newest sibling that
    does, with the same ``sha256`` as the content just downloaded, gets
    ``verified_at`` too. Only that one (the others would be writes nobody reads),
    and never one with other content.

    When no sidecar of the file names ``url`` (the source published the same bytes
    under a new address and no capture ever came from it), the sidecar of the kept
    version gets ``url`` in ``confirmed_urls``, with the time of this confirmation
    (:func:`~quantilica.core.manifests.mark_sidecar_url_confirmed`). Its ``url`` and
    ``source_meta`` stay: they record which address captured the version. That
    happens only when the kept sidecar records the content just downloaded
    (``sha256``): a sidecar never claims bytes it does not describe. Never fails
    the download.
    """
    sibling: Path | None = None
    try:
        kept_payload = _read_sidecar(manifest_sidecar_path(kept))
        if _sidecar_describes(kept_payload, sha256, url):
            return
        sibling = _newest_sibling_describing(kept, sha256, url)
        if sibling is None:
            # No capture of this file ever named the address: keep the history of
            # the kept sidecar as it is and add the address to its confirmed ones.
            if kept_payload.get("sha256") == sha256 and mark_sidecar_url_confirmed(
                kept, url
            ):
                logger.debug(
                    f"Recorded {url} as a confirmed address of {kept.name}, "
                    "whose sidecar and siblings do not name it"
                )
            else:
                logger.info(
                    f"Neither {kept.name} nor its siblings record this content for "
                    f"{url}, and {kept.name} could not take it as a confirmed "
                    "address: a planner that looks the confirmation up by that "
                    "address will not find it"
                )
        elif mark_sidecar_verified(sibling):
            logger.debug(
                f"Recorded the verification in {sibling.name}, the sibling of "
                f"{kept.name} that describes {url}"
            )
    except Exception as exc:
        what = sibling.name if sibling is not None else f"a sibling of {kept.name}"
        logger.warning(f"Could not record the verification of {what}: {exc}")
