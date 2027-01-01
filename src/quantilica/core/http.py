"""HTTP helpers for data clients and ingestion jobs."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import email.utils
import json
import logging
import math
import os
import re
import ssl
import struct
import tempfile
import threading
import time
import warnings
from collections.abc import AsyncGenerator, Callable, Mapping
from dataclasses import dataclass
from http.cookiejar import CookieJar
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx2

from .dates import isoformat_utc
from .exceptions import DeadlineExceededError as DeadlineExceededError
from .exceptions import (
    FetchError,
    StorageError,
    TooManyRedirects,
)
from .files import (
    DEFAULT_MIN_FREE_MARGIN,  # noqa: F401 - segue exposto em quantilica.core.http
    check_free_space,  # noqa: F401 - idem
    ensure_parent,
    remove_stale_atomic_temps,
    write_bytes_atomic,
)
from .logging import bind_context, get_logger
from .manifests import (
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
from .ratelimit import HostGuard, looks_like_maintenance_html
from .retry import (
    DEFAULT_RETRY_AFTER_MAX,
    async_retry_call,
    retry_call,
)
from .sidecar import (
    _newest_sibling_describing,
    _read_sidecar,
    _sidecar_describes,
)
from .storage import ExpectedFormat

_DEFAULT_MAX_REDIRECTS = 20
"""``httpx2``'s own limit, kept for hosts without a :class:`HostPolicy`."""

ProgressCallback = Callable[[int, int], None]
"""Callback invoked as ``(downloaded_bytes, total_bytes)`` during a stream.

``total_bytes`` is ``0`` when the remote does not advertise ``Content-Length``.
"""

DEFAULT_STREAM_CHUNK_SIZE = 64 * 1024

HOST_SLOT_WARN_AFTER = 60.0
"""Seconds a request waits for a ``max_concurrency`` slot before logging a warning."""

DEFAULT_USER_AGENT = "quantilica-core"
DEFAULT_TIMEOUT = 60.0
DEFAULT_MAX_RESUMES = 1000
RETRY_STATUS_CODES = {408, 429, 500, 502, 503, 504}

DEFAULT_LIMITS = httpx2.Limits(
    max_connections=50, max_keepalive_connections=20, keepalive_expiry=30.0
)

# Realistic browser headers for sites that reject non-browser User-Agents
# (e.g. some Brazilian government portals served behind WAFs).
BROWSER_HEADERS: dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36 Edg/131.0.0.0"
    ),
    "Accept": (
        "text/html,application/xhtml+xml,application/xml;q=0.9,"
        "image/avif,image/webp,*/*;q=0.8"
    ),
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
}


class HttpStatusError(FetchError):
    """Raised when an HTTP response has an unexpected status code."""

    def __init__(self, url: str, status_code: int) -> None:
        """Initialize the HttpStatusError.

        Args:
            url: The URL that caused the error.
            status_code: The HTTP status code received.
        """
        super().__init__(f"HTTP {status_code} while fetching {url}")
        self.url = url
        self.status_code = status_code


_RETRY_AFTER_CEILING = 30 * 24 * 3600.0
"""Longest ``Retry-After`` (seconds) taken at face value: 30 days.

Above it the header is nonsense (``1e308``, a date in year 9999), not a wait,
and is treated as absent."""


def _parse_retry_after(raw: str | None) -> float | None:
    """Seconds asked by a ``Retry-After`` header (delta or HTTP date).

    Returns ``None`` when there is no usable value: a missing or unparseable
    header, a non-finite number (``inf``, ``nan``) or one above
    :data:`_RETRY_AFTER_CEILING` (a ``1e308`` would otherwise overflow
    ``sleep`` or block a host for ever when ``retry_after_max`` is ``None``).
    A negative value or a date in the past is ``0.0``.
    """
    if not raw:
        return None
    raw = raw.strip()
    try:
        seconds = float(raw)
    except ValueError:
        try:
            parsed_dt = email.utils.parsedate_to_datetime(raw)
            now = dt.datetime.now(dt.UTC)
            seconds = (parsed_dt - now).total_seconds()
        except Exception:
            return None
    if not math.isfinite(seconds) or seconds > _RETRY_AFTER_CEILING:
        return None
    return max(0.0, seconds)


_HTML_SUFFIXES = frozenset({".html", ".htm", ".xhtml", ".php", ".asp", ".aspx", ".jsp"})


def _expects_html(url: str) -> bool:
    """Whether the URL looks like a page (so a ``2xx`` HTML body is normal).

    A path ending in ``/`` or with a page-like suffix is expected to return
    HTML; a data-like extension (``.csv``, ``.json``, ``.zip``...) or an
    extensionless API path says the caller wants data, not a page.
    """
    path = urlsplit(url).path
    if path.endswith("/"):
        return True
    _, dot, ext = path.rsplit("/", 1)[-1].rpartition(".")
    return bool(dot) and f".{ext.lower()}" in _HTML_SUFFIXES


class RetryableHttpStatusError(HttpStatusError):
    """Raised for HTTP status codes that are safe to retry."""

    def __init__(
        self,
        url: str,
        status_code: int,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(url, status_code)
        self.retry_after = retry_after


@dataclass(frozen=True)
class HostPolicy:
    """Per-host rate limiting, concurrency, and reliability policy.

    Pacing is a token bucket: one token refills every ``min_interval``
    seconds and the bucket holds ``burst`` tokens, so ``burst=1`` (default)
    is the classic fixed spacing.

    ``429`` handling is opt-in. By default (``backoff_base=None``) a ``429``
    behaves as it always did: only the failing request waits, for the
    server's ``Retry-After`` or, without it, the client's own
    ``retry_base_delay`` exponential delay. A ``Retry-After`` longer than the
    client's ``retry_after_max`` (15 min by default) is not waited: the
    request fails with a :class:`~quantilica.core.retry.RetryError` that says
    so (``retry_after_max=None`` restores the unbounded wait; an explicit
    ``backoff_max`` above ``retry_after_max`` needs the latter raised too).

    Setting ``backoff_base`` pauses
    the *whole host* instead (every thread waits, not only the one refused)
    for ``Retry-After`` when present, else ``backoff_base`` doubling per
    consecutive ``429`` (an HTML ``429`` body usually has no header). Several
    ``429`` of the same burst count once. The doubling backoff is capped at
    300 s unless ``backoff_max`` says otherwise; only an explicit
    ``backoff_max`` also caps a server ``Retry-After``.

    The optional circuit breaker (``breaker_threshold > 0``) opens after that
    many consecutive "host is down" signals (a status in ``breaker_statuses``
    on a non-``HEAD`` request, or, with ``detect_maintenance_html``, an HTML
    maintenance/WAF page in a fully-read response) and rejects requests with
    :class:`~quantilica.core.ratelimit.CircuitOpenError` for
    ``breaker_cooldown`` seconds. A ``429`` that is in ``breaker_statuses``
    also counts (besides pausing the host when ``backoff_base`` is set).
    A ``HEAD`` answered with one of those statuses (or ``403``) is neutral:
    servers often refuse ``HEAD`` while serving ``GET``.
    ``detect_maintenance_html=False`` keeps only the status-based signal.
    ``stream()`` never reads the body: it cannot confirm a maintenance page,
    but a ``2xx`` ``text/html`` where the URL does not look like a page counts
    as neither success nor failure.

    What each answer does to the breaker. A *logical call* counts at most one
    failure per host, however many attempts it makes: ``request()`` (and the
    ``HEAD``/``GET`` pair of ``head_or_get``), ``get_bytes(progress=...)`` and
    ``download_with_manifest`` (all their attempts and resumes). Each direct
    ``stream()`` call is a logical call of its own:

    - ``2xx``/``3xx``: success; clears the count and, from the half-open
      probe, closes the circuit.
    - a status in ``breaker_statuses`` (default ``405``) or an HTML
      maintenance page: failure. **A ``5xx`` outside** ``breaker_statuses``
      **without such a page does not open the circuit** (it is retried like
      always); list ``502``/``503`` in ``breaker_statuses`` to count them.
    - any other ``4xx`` (``404``, ``400``, ``403`` without a block page...)
      while the circuit is closed: neutral. The host answered, so it is not
      rate-limiting, but this says nothing about "down": the count is neither
      raised nor cleared. **The half-open probe that gets one closes the
      circuit**: the server is answering normally (a ``403`` that ``request()``
      recognises as a block page is a failure; a ``stream()`` cannot tell, so
      its ``403`` leaves the probe without a verdict).
    - a ``stream()`` ``2xx`` ``text/html`` for a URL that does not look like a
      page: neutral, also for the probe (it may be a maintenance page and the
      body is not read). While the circuit is half-open and only such answers
      come back it stays half-open, letting one request at a time through
      (the others get ``CircuitOpenError``) until a conclusive answer.
    - the probe that ends in a network error, ``429`` or other ``5xx``: failure,
      the circuit re-opens. A probe that hits the ``deadline`` has no verdict
      of its own: if its answer arrived late the answer still counts, if it
      did not the probe is freed (neutral, not a failure).

    Only the probe closes or re-opens an open circuit; the late answer of a
    request that was already in flight when it opened changes nothing (it
    cannot stretch the cooldown either). A request that waited for the
    ``429`` pause or the bucket is checked against the breaker again before
    it is sent.

    The host that was *asked* (when it has a policy) always receives the
    outcome, with its own probe ticket: its breaker and its ``429`` pause are
    what hold the traffic back, so a portal that redirects to a CDN that
    answers ``405`` or ``429`` opens and pauses the portal. If the host that
    *answered* is another one and also has a policy, it receives the same
    outcome as well (no ticket: it did not hand out the probe). The host that
    answered is the only receiver when the host asked has no policy. Declare
    the policy on the host you actually request, and on the one you are
    redirected to if its traffic must be guarded too. Keys of ``host_policies``
    are host names (lower-cased by the client's constructor; a key set afterwards in
    ``client.host_policies`` must already be lower case); the port and the
    scheme are not part of the key: ``http://h:8080`` and ``https://h`` share
    one policy and one state.

    ``max_redirects`` is the most redirects one request to the host follows
    (default 20, ``httpx2``'s own limit, which a host without a policy also
    gets); one more raises
    :class:`~quantilica.core.exceptions.TooManyRedirects` from ``request()``
    (``stream()`` lets ``httpx2.TooManyRedirects`` through). The synchronous
    :class:`HttpClient` applies it. :class:`AsyncHttpClient` has no host
    policies at all: it raises ``ValueError`` when given ``host_policies`` (or
    a ``min_interval`` above zero) instead of ignoring them.

    ``deadline`` is the total time, in seconds, of one request or download,
    counted from the start of the call and across all its attempts and
    waits. One that exceeds it raises
    :class:`~quantilica.core.exceptions.DeadlineExceededError` (not retried:
    the deadline covers all the attempts; a response that arrives after it is
    discarded for the caller, but still booked on the host guard: a late ``429``
    still pauses the host). A wait between attempts that would not fit in the
    time left is not slept: the call ends at once. A half-open probe cut by the
    deadline is not a failure of the host (see above).

    ``max_concurrency`` caps the simultaneous requests to the host, for
    ``request()`` and ``stream()`` alike (a stream holds its slot until the
    ``with`` block ends). It applies to any host that has a policy, so the
    default of ``4`` also limits a policy that only sets ``min_interval``:
    at most 4 simultaneous downloads per host (``0`` disables the cap). The
    cap exists only in the synchronous :class:`HttpClient`. A ``stream()`` body
    must not call another host with a policy (two threads holding one slot each and
    waiting for the other's deadlock with ``max_concurrency=1``). Clients
    that must obey one shared policy (the per-thread clients of a parallel
    download) adopt each other's state with :meth:`HttpClient.share_host_state`.
    """

    min_interval: float = 1.0
    max_concurrency: int = 4
    deadline: float | None = None
    max_redirects: int = _DEFAULT_MAX_REDIRECTS
    retry_on_tls_eof: bool = True
    burst: int = 1
    backoff_base: float | None = None
    backoff_max: float | None = None
    breaker_threshold: int = 0
    breaker_cooldown: float = 300.0
    breaker_statuses: frozenset[int] = frozenset({405})
    detect_maintenance_html: bool = True


class MaintenancePageError(HttpStatusError):
    """A host answered with an HTML maintenance/WAF page instead of data.

    Only raised for hosts whose :class:`HostPolicy` enables the circuit
    breaker (``breaker_threshold > 0``) and ``detect_maintenance_html``; each
    occurrence counts toward it. Never raised by ``stream()``, which does not
    read the body.
    """

    def __init__(self, url: str, status_code: int) -> None:
        FetchError.__init__(
            self, f"HTML maintenance page (HTTP {status_code}) while fetching {url}"
        )
        self.url = url
        self.status_code = status_code


class IncompleteDownloadError(StorageError):
    """A body without ``Content-Length`` ended short of the size the server implied.

    Raised (after retries/resumes are exhausted) when the downloaded size is
    smaller than the total advertised by ``Content-Range``, by an ``ETag`` of
    the form ``"<mtime>-<size>"`` or by the caller (``expected_size``, e.g. the
    size a catalog lists for the resource). The temporary file is never
    promoted and no manifest is written.

    ``source`` says where the expected size came from: ``"content-range"``,
    ``"etag"`` or ``"catalog"`` (the caller's ``expected_size``).
    """

    source: str | None = None


_CONTENT_RANGE_TOTAL_RE = re.compile(r"^\s*bytes\s+(?:\d+-\d+|\*)/(\d+)\s*$", re.I)


def _is_content_encoded(headers: Mapping[str, str]) -> bool:
    """Whether the body is content-encoded (``gzip``, ``br``...): not ``identity``."""
    encoding = (headers.get("Content-Encoding") or "").strip().lower()
    return bool(encoding) and encoding != "identity"


def _implied_total(
    headers: Mapping[str, str], expected_size: int | None = None
) -> tuple[int, str] | None:
    """Return ``(total_bytes, source)`` implied by headers lacking Content-Length.

    ``source`` is ``"content-range"`` (authoritative: any difference is an
    error), ``"etag"`` or ``"catalog"`` (heuristics: only a smaller download is
    an error). ``"catalog"`` is the caller's ``expected_size``, used only when
    the response itself implies nothing, which includes the content-encoded
    case: the size the caller knows is the decoded one, the one that is
    compared with the bytes written.
    Returns ``None`` when ``Content-Length`` is present, or when nothing
    usable is advertised; a content-encoded body (decoded size differs from
    the wire size) implies nothing by itself, and its ``Content-Length`` (the
    wire size) is no size to compare, so it does not hide ``expected_size``.
    """
    encoded = _is_content_encoded(headers)
    if headers.get("Content-Length") and not encoded:
        return None
    if not encoded:
        match = _CONTENT_RANGE_TOTAL_RE.match(headers.get("Content-Range") or "")
        if match:
            return int(match.group(1)), "content-range"
        etag_total = etag_implied_size(headers.get("ETag"))
        if etag_total is not None:
            return etag_total, "etag"
    if expected_size is not None and expected_size > 0:
        return int(expected_size), "catalog"
    return None


def _is_incomplete(
    implied: tuple[int, str], downloaded: int, logger: logging.Logger
) -> bool:
    total, source = implied
    if downloaded == total:
        return False
    if source in ("etag", "catalog") and downloaded > total:
        logger.debug(
            f"Downloaded {downloaded} bytes, more than the {total} implied by the "
            f"{source}; ignoring ({source} may be stale)"
        )
        return False
    return True


_CONTENT_RANGE_RE = re.compile(r"^\s*bytes\s+(\d+)-(\d+)/(\d+|\*)\s*$", re.I)


def _resume_mismatch(
    headers: Mapping[str, str],
    *,
    offset: int,
    etag: str | None,
    last_modified: str | None,
    total: int | None,
) -> str | None:
    """Why a resumed (206) response cannot be appended to the partial file, or ``None``.

    Checked: the ``Content-Range`` must be present, well formed and start at
    ``offset`` (the bytes already on disk), and its total, when it states one,
    must be the one of the response that began the file (``total``, when
    known); the ``ETag`` (else ``Last-Modified``) must be the original's when
    both are stated. A server that ignores ``If-Range`` (RFC 9110 requires
    evaluating it) would otherwise serve the new file's tail to be glued to the
    old file's head, and one that ignores the offset would duplicate bytes.
    """
    match = _CONTENT_RANGE_RE.match(headers.get("Content-Range") or "")
    if match is None:
        return "the 206 response has no valid Content-Range"
    if int(match.group(1)) != offset:
        return f"the 206 starts at byte {match.group(1)}, expected {offset}"
    stated_total = match.group(3)
    if total is not None and stated_total != "*" and int(stated_total) != total:
        return f"the 206 states a total of {stated_total}, expected {total}"
    new_etag = headers.get("ETag")
    if etag and new_etag:
        if new_etag.strip() != etag.strip():
            return "the ETag changed"
        return None
    new_lm = headers.get("Last-Modified")
    if last_modified and new_lm and new_lm.strip() != last_modified.strip():
        return "the Last-Modified changed"
    return None


def _if_range_validator(headers: Mapping[str, str]) -> str | None:
    """Validator for ``If-Range``: a strong ``ETag``, else ``Last-Modified``."""
    etag = (headers.get("ETag") or "").strip()
    if etag and not etag.startswith("W/"):
        return etag
    return (headers.get("Last-Modified") or "").strip() or None


DEFAULT_RETRY_EXCEPTIONS = (
    httpx2.TimeoutException,
    httpx2.ConnectError,
    httpx2.NetworkError,
    httpx2.RemoteProtocolError,
    RetryableHttpStatusError,
    ConnectionError,
    TimeoutError,
    ssl.SSLEOFError,
)

VerifyOption = bool | str | ssl.SSLContext
"""TLS verification setting accepted by :class:`HttpClient`.

``True`` (default) verifies with the system/httpx2 trust store, a ``str``
path points at a custom CA bundle file or directory, an ``SSLContext``
is used as-is, and ``False`` disables verification (ops escape hatch
only — never ship it as a default).
"""

_FALSE_VALUES = frozenset({"0", "false", "no", "off", "disable", "disabled"})
_TRUE_VALUES = frozenset({"1", "true", "yes", "on", "enable", "enabled"})


def resolve_verify_from_env() -> bool | str:
    """Resolve TLS verification from the environment.

    Precedence:

    1. ``QUANTILICA_CA_BUNDLE`` pointing at an existing file/dir.
    2. ``QUANTILICA_SSL_VERIFY``: falsy value (``0``/``false``/``no``/
       ``off``) disables; truthy value enables; an existing path is
       used as the CA bundle.
    3. Default ``True``.

    Disabling verification is an explicit operator decision for hosts
    with broken chains (e.g. missing intermediates) — it must never be
    a code default.
    """
    bundle = (os.environ.get("QUANTILICA_CA_BUNDLE") or "").strip()
    if bundle and Path(bundle).exists():
        return bundle
    raw = (os.environ.get("QUANTILICA_SSL_VERIFY") or "").strip()
    if not raw:
        return True
    lowered = raw.lower()
    if lowered in _FALSE_VALUES:
        return False
    if lowered in _TRUE_VALUES:
        return True
    if Path(raw).exists():
        return raw
    return True


class RateLimiter:
    """Thread-safe minimal rate limiter (fixed spacing between slots).

    A fast lock is held only to reserve the next available slot; the actual
    wait (if any) happens outside the lock, so concurrent threads never block
    each other while sleeping.
    """

    def __init__(self, min_interval: float) -> None:
        """Initialize the rate limiter.

        Args:
            min_interval: Minimum spacing in seconds between consecutive
                slots. A value of ``0`` disables waiting entirely.
        """
        self.min_interval = min_interval
        self._lock = threading.Lock()
        self._next_slot = 0.0

    def acquire(self) -> None:
        """Reserve the next rate-limited slot, sleeping if needed.

        Returns:
            None
        """
        if self.min_interval <= 0:
            return
        clock = time.monotonic
        with self._lock:
            now = clock()
            slot = self._next_slot if self._next_slot > now else now
            delay = slot - now
            self._next_slot = slot + self.min_interval
        if delay > 0:
            time.sleep(delay)


_RateLimiter = RateLimiter
"""Backward-compatible alias for the pre-0.9 private name."""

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


class _LogicalCall:
    """What one call of ``request()`` shares across its retry attempts."""

    __slots__ = ("failed_on", "started")

    def __init__(self, started: float) -> None:
        self.started = started
        """Clock reading at the start of the call (the ``deadline`` origin)."""
        self.failed_on: set[int] = set()
        """Ids of the host guards the call already fed with a failure."""


def _html_where_data_expected(response: httpx2.Response, url: str) -> bool:
    """A ``text/html`` answer for a URL that does not look like a page."""
    content_type = response.headers.get("Content-Type") or ""
    return "html" in content_type.lower() and not _expects_html(url)


class HttpClient:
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

    def _extract_host(self, url: str) -> str:
        try:
            parts = urlsplit(url)
            return (parts.hostname or parts.netloc.split(":")[0]).lower()
        except Exception:
            return ""

    def _policy_for(self, url: str) -> HostPolicy | None:
        host = self._extract_host(url)
        return self.host_policies.get(host)

    def _guard_for(self, url: str) -> HostGuard | None:
        policy = self._policy_for(url)
        if policy is None:
            return None
        host = self._extract_host(url)
        with self._lock:
            guard = self._host_guards.get(host)
            if guard is None:
                guard = HostGuard(
                    policy.min_interval,
                    burst=policy.burst,
                    backoff_base=policy.backoff_base,
                    backoff_max=policy.backoff_max,
                    retry_after_max=self.retry_after_max,
                    breaker_threshold=policy.breaker_threshold,
                    breaker_cooldown=policy.breaker_cooldown,
                    clock=lambda: self._clock(),
                    sleep=lambda seconds: self._sleep(seconds),
                )
                self._host_guards[host] = guard
        return guard

    def share_host_state(self, other: HttpClient) -> HttpClient:
        """Share the per-host traffic state of ``other`` with this client.

        After the call both clients answer to the *same* host policies,
        pacing, ``429`` backoff, circuit breaker and ``max_concurrency``
        semaphore, so the rhythm is the host's, not each client's. Use it for
        the per-thread clients of a parallel download, which keep their own
        connection pool but must not multiply the traffic the host sees.

        Only the traffic state is shared (``host_policies``, the minimum
        interval limiter, the host guards and semaphores); timeouts, headers,
        cookies and the connection pool stay independent.

        Args:
            other: The client whose traffic state is adopted.

        Returns:
            HttpClient: ``self``, for chaining.
        """
        self.host_policies = other.host_policies
        self._rate_limiter = other._rate_limiter
        self._host_guards = other._host_guards
        self._host_semaphores = other._host_semaphores
        self._host_slots_held = other._host_slots_held
        self._lock = other._lock
        return self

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

    def _enforce_deadline(self, url: str, call: _LogicalCall) -> None:
        """Raise :class:`DeadlineExceededError` once the host's deadline passed.

        The time counts from the start of the logical call, retries, waits
        and rate-limit sleeps included. The error is not retryable.
        """
        policy = self._policy_for(url)
        if policy is None or policy.deadline is None:
            return
        if (self._clock() - call.started) > policy.deadline:
            raise DeadlineExceededError(
                f"Request deadline of {policy.deadline}s exceeded for {url}"
            )

    def _sleep_within_deadline(
        self, url: str, call: _LogicalCall, seconds: float
    ) -> None:
        """Sleep between attempts, unless the deadline would pass first.

        A wait longer than the time left raises :class:`DeadlineExceededError`
        at once, instead of sleeping and failing afterwards.
        """
        policy = self._policy_for(url)
        if policy is not None and policy.deadline is not None:
            left = policy.deadline - (self._clock() - call.started)
            if seconds > left:
                raise DeadlineExceededError(
                    f"Request deadline of {policy.deadline}s exceeded for {url} "
                    f"(next attempt in {seconds:g}s, {max(left, 0.0):g}s left)"
                )
        self._sleep(seconds)

    def _acquire_rate_limits(self, url: str) -> int | None:
        """Pace the request; return the half-open probe ticket, if it is one."""
        self._rate_limiter.acquire()
        guard = self._guard_for(url)
        if guard is not None:
            return guard.acquire(self._extract_host(url))
        return None

    def _settle_probe(self, url: str, ticket: int | None) -> None:
        """A half-open probe that ended without a verdict counts as a failure."""
        if ticket is None:
            return
        guard = self._guard_for(url)
        if guard is not None:
            guard.settle(ticket)

    def _release_probe(self, url: str, ticket: int | None) -> None:
        """A half-open probe with no verdict on the host (e.g. cut by the deadline)."""
        if ticket is None:
            return
        guard = self._guard_for(url)
        if guard is not None:
            guard.register_neutral(ticket)

    @staticmethod
    def _feed_down(
        guard: HostGuard, ticket: int | None, call: _LogicalCall | None
    ) -> None:
        """Feed the breaker with a failure, once per logical call and host.

        The retry attempts of one call (``attempts=5``, say) are one failure of
        the host, not five. The probe always reports: its verdict is what
        re-opens the circuit.
        """
        if call is not None and ticket is None:
            if id(guard) in call.failed_on:
                return
            call.failed_on.add(id(guard))
        guard.register_down(ticket)

    def _destinations(
        self, url: str, response: httpx2.Response, ticket: int | None
    ) -> list[tuple[HostGuard, HostPolicy, str, int | None]]:
        """The ``(guard, policy, url, ticket)`` that must hear about ``response``.

        The host that was asked, when it has a policy, always hears it, with
        the probe ``ticket`` it handed out: it is the one whose breaker and
        pause hold the traffic back. When another host answered (a redirect)
        and also has a policy, it hears the same outcome too, without a ticket
        (it did not hand out the probe). A host that answered is the only
        destination when the host asked has no policy.
        """
        found: list[tuple[HostGuard, HostPolicy, str, int | None]] = []
        guard = self._guard_for(url)
        policy = self._policy_for(url)
        if guard is not None and policy is not None:
            found.append((guard, policy, url, ticket))
        answered = str(response.url)
        if self._extract_host(answered) != self._extract_host(url):
            other_guard = self._guard_for(answered)
            other_policy = self._policy_for(answered)
            if other_guard is not None and other_policy is not None:
                found.append((other_guard, other_policy, answered, None))
        return found

    def _note_response(
        self,
        method: str,
        url: str,
        response: httpx2.Response,
        *,
        inspect_body: bool = False,
        ticket: int | None = None,
        call: _LogicalCall | None = None,
    ) -> float | None:
        """Feed the host guards with a response; return the ``429`` backoff.

        The host that was asked (when it has a policy) always hears the
        outcome, with its own probe ticket. If a different host answered (a
        redirect) and has a policy of its own, it hears the same outcome too,
        without a ticket. See :meth:`_destinations`.

        Args:
            method: HTTP method of the request.
            url: Requested URL (selects the host policy).
            response: The response just received.
            inspect_body: The body is already loaded, so the HTML maintenance
                detection may read its first bytes (never true for streams).
            ticket: The half-open probe ticket of this request, if any.
            call: The logical call (its retries) the response belongs to, to
                count at most one failure for it.

        Returns:
            float | None: Seconds to wait before retrying when the response
            was a ``429`` of a host with a policy (the longest of the hosts
            that heard it; ``None`` when the policy leaves the delay to the
            client, or for any other status).

        Raises:
            MaintenancePageError: A 2xx HTML maintenance page from a host with
                the circuit breaker enabled.
        """
        backoff: float | None = None
        page = False
        for guard, policy, target, tkt in self._destinations(url, response, ticket):
            delay, is_page = self._book(
                guard, policy, target, tkt, method, response, inspect_body, call
            )
            if delay is not None:
                backoff = delay if backoff is None else max(backoff, delay)
            page = page or is_page
        if page:
            raise MaintenancePageError(str(response.url), response.status_code)
        return backoff

    def _book(
        self,
        guard: HostGuard,
        policy: HostPolicy,
        target: str,
        ticket: int | None,
        method: str,
        response: httpx2.Response,
        inspect_body: bool,
        call: _LogicalCall | None,
    ) -> tuple[float | None, bool]:
        """Book ``response`` on one host; ``(429 backoff, is a 2xx block page)``."""
        status = response.status_code
        breaker_on = policy.breaker_threshold > 0
        if status == 429:
            raw = response.headers.get("Retry-After")
            backoff = guard.register_429(_parse_retry_after(raw))
            if breaker_on and 429 in policy.breaker_statuses:
                self._feed_down(guard, ticket, call)
            return backoff, False
        if not breaker_on:
            if status < 500:
                guard.register_ok()
            return None, False
        if method.upper() == "HEAD" and (
            status in policy.breaker_statuses or status in (403, 405)
        ):
            # HEAD is often refused where GET works: says nothing.
            guard.register_neutral(ticket)
            return None, False
        down = status in policy.breaker_statuses
        maintenance = (
            not down
            and inspect_body
            and policy.detect_maintenance_html
            and (status >= 500 or status == 403 or status < 300)
            and looks_like_maintenance_html(
                response.headers.get("Content-Type"),
                response.content[:8192],
                status=status,
                expect_html=_expects_html(target),
            )
        )
        if down or maintenance:
            self._feed_down(guard, ticket, call)
            return None, bool(maintenance and status < 300)
        self._book_answer(guard, policy, target, ticket, response, inspect_body)
        return None, False

    @staticmethod
    def _book_answer(
        guard: HostGuard,
        policy: HostPolicy,
        target: str,
        ticket: int | None,
        response: httpx2.Response,
        inspect_body: bool,
    ) -> None:
        """An answer that is no failure: a success, or neutral (see ``HostPolicy``)."""
        status = response.status_code
        if (
            not inspect_body
            and policy.detect_maintenance_html
            and status < 300
            and _html_where_data_expected(response, target)
        ):
            # A stream's body is not read, so a maintenance page cannot be
            # confirmed; HTML where data was asked is no sign of health, not
            # even for the probe.
            guard.register_neutral(ticket)
        elif status < 400:
            guard.register_ok(ticket)
        elif status < 500:
            if ticket is not None and (inspect_body or status != 403):
                # The half-open probe got a normal HTTP answer (no block page
                # in it): the server is responding, the circuit closes.
                guard.register_ok(ticket)
            else:
                guard.register_reply(ticket)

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
        json: Any | None = None,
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

    def get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx2.Response:
        """Fetch a URL and return the response.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            httpx2.Response: The HTTP response.
        """
        return self.request("GET", url, params=params, headers=headers)

    def head(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx2.Response:
        """Perform a HEAD request and return the response.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            httpx2.Response: The HTTP response.
        """
        return self.request("HEAD", url, params=params, headers=headers)

    def head_or_get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx2.Response:
        """Perform a HEAD request, falling back to GET with streaming if unsupported.

        Some servers don't support HEAD requests (e.g. return 405 Method Not
        Allowed). This method tries HEAD first, and if it fails with 403, 405 or
        501, opens a GET with streaming, reads only headers, and closes the
        connection without downloading the body.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            httpx2.Response: The HTTP response.
        """
        try:
            return self.head(url, params=params, headers=headers)
        except HttpStatusError as e:
            if e.status_code not in (403, 405, 501):
                raise
        request_headers = dict(self.headers)
        if headers:
            request_headers.update(headers)

        call = _LogicalCall(self._clock())

        def _stream_fallback() -> httpx2.Response:
            # Through the host guard: the GET that follows a refused HEAD is
            # what tells whether the host is really down.
            with self._host_slot(url):
                ticket = self._acquire_rate_limits(url)
                try:
                    with httpx2.Client(
                        timeout=self.timeout,
                        follow_redirects=self.follow_redirects,
                        max_redirects=self._redirect_limit(url),
                        headers=request_headers,
                        verify=self.verify,
                        transport=self.transport,
                        cookies=self.cookies,
                    ) as client:
                        with client.stream("GET", url, params=params) as response:
                            self.cookies.update(response.cookies)
                            self._note_response(
                                "GET", url, response, ticket=ticket, call=call
                            )
                            try:
                                response.raise_for_status()
                            except httpx2.HTTPStatusError as exc:
                                raise HttpStatusError(
                                    str(response.url), response.status_code
                                ) from exc
                            return response
                finally:
                    self._settle_probe(url, ticket)

        return retry_call(
            _stream_fallback,
            attempts=self.attempts,
            base_delay=self.retry_base_delay,
            retry_exceptions=DEFAULT_RETRY_EXCEPTIONS,
            max_retry_after=self.retry_after_max,
            sleep=lambda seconds: self._sleep(seconds),
        )

    def head_metadata(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Perform a HEAD request and return parsed file metadata.

        Returns ``{"size": int, "last_modified": datetime | None}``.
        ``last_modified`` is timezone-aware (UTC) or ``None`` when the header
        is absent or unparseable.  Propagates ``FetchError`` on HTTP failure.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            dict[str, Any]: A dictionary containing 'size' and 'last_modified'.
        """
        resp = self.head(url, params=params, headers=headers)
        size = int(resp.headers.get("Content-Length", 0))
        lm_str = resp.headers.get("Last-Modified")
        last_modified: dt.datetime | None = None
        if lm_str:
            try:
                last_modified = email.utils.parsedate_to_datetime(lm_str)
            except Exception:
                pass
        return {"size": size, "last_modified": last_modified}

    def head_metadata_or_get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Perform a HEAD request for metadata, falling back to GET if unsupported.

        Returns ``{"size": int, "last_modified": datetime | None}``.
        Uses :meth:`head_or_get` internally.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            dict[str, Any]: A dictionary containing 'size' and 'last_modified'.
        """
        resp = self.head_or_get(url, params=params, headers=headers)
        size = int(resp.headers.get("Content-Length", 0))
        lm_str = resp.headers.get("Last-Modified")
        last_modified: dt.datetime | None = None
        if lm_str:
            try:
                last_modified = email.utils.parsedate_to_datetime(lm_str)
            except Exception:
                pass
        return {"size": size, "last_modified": last_modified}

    def head_last_modified_date(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> dt.date | None:
        """Return the ``Last-Modified`` date from a HEAD request, or ``None``.

        Never raises: any fetch/parse failure is logged as a warning and
        returns ``None`` (handy for building stamped filenames).

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            dt.date | None: The parsed date, or None if unavailable or on error.
        """
        try:
            meta = self.head_metadata_or_get(url, params=params, headers=headers)
        except Exception as exc:
            self.logger.warning(f"Could not fetch metadata for {url}: {exc}")
            return None
        last_modified = meta.get("last_modified")
        return last_modified.date() if last_modified else None

    def get_bytes(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        progress: ProgressCallback | None = None,
    ) -> bytes:
        """Fetch a URL and return response bytes.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.
            progress: Optional progress callback.

        Returns:
            bytes: The response content.
        """
        if progress is None:
            return self.get(url, params=params, headers=headers).content

        call = _LogicalCall(self._clock())

        def _stream_attempt() -> bytes:
            if progress is not None:
                progress(0, 0)
            downloaded = 0
            chunks = []
            with self.stream(
                "GET", url, params=params, headers=headers, _call=call
            ) as response:
                total = int(response.headers.get("Content-Length", 0) or 0)
                for chunk in response.iter_bytes(chunk_size=DEFAULT_STREAM_CHUNK_SIZE):
                    chunks.append(chunk)
                    downloaded += len(chunk)
                    if progress is not None:
                        progress(downloaded, total)
            return b"".join(chunks)

        return retry_call(
            _stream_attempt,
            attempts=self.attempts,
            base_delay=self.retry_base_delay,
            retry_exceptions=DEFAULT_RETRY_EXCEPTIONS,
            max_retry_after=self.retry_after_max,
            sleep=lambda seconds: self._sleep(seconds),
        )

    def get_text(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        encoding: str | None = None,
        progress: ProgressCallback | None = None,
    ) -> str:
        """Fetch a URL and return response text.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.
            encoding: Optional encoding to override the response encoding.
            progress: Optional progress callback.

        Returns:
            str: The response text.
        """
        if progress is None:
            response = self.get(url, params=params, headers=headers)
            if encoding:
                response.encoding = encoding
            return response.text

        raw_bytes = self.get_bytes(
            url, params=params, headers=headers, progress=progress
        )
        return raw_bytes.decode(encoding or "utf-8")

    def get_json(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        progress: ProgressCallback | None = None,
    ) -> Any:
        """Fetch a URL and parse JSON.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.
            progress: Optional progress callback.

        Returns:
            Any: The parsed JSON data.

        Raises:
            FetchError: If the JSON is invalid.
        """
        if progress is None:
            response = self.get(url, params=params, headers=headers)
            try:
                return response.json()
            except ValueError as exc:
                raise FetchError(f"Invalid JSON while fetching {response.url}") from exc

        import json

        raw_bytes = self.get_bytes(
            url, params=params, headers=headers, progress=progress
        )
        try:
            return json.loads(raw_bytes)
        except ValueError as exc:
            raise FetchError(f"Invalid JSON while fetching {url}") from exc

    def download(
        self,
        url: str,
        target_path: str | Path,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Path:
        """Download a URL to a file using atomic write.

        Args:
            url: The URL to download.
            target_path: The local path to save the file.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            Path: The path to the downloaded file.
        """
        content = self.get_bytes(url, params=params, headers=headers)
        return write_bytes_atomic(target_path, content)

    def download_with_manifest(
        self,
        url: str,
        target_path: str | Path,
        *,
        source_id: str,
        dataset_id: str,
        producer: str,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        force: bool = False,
        check_size: bool = True,
        progress: ProgressCallback | None = None,
        chunk_size: int = DEFAULT_STREAM_CHUNK_SIZE,
        max_bytes: int | None = None,
        expect_header: Callable[[bytes], bool] | None = None,
        allow_header_only: bool = True,
        expected_format: ExpectedFormat | None = None,
        deduplicate_by_sha256: bool = False,
        source_modified: dt.datetime | None = None,
        modified_source: str | None = None,
        expected_size: int | None = None,
        target_for_last_modified: Callable[[dt.datetime], Path] | None = None,
    ) -> Path:
        """Stream a URL to disk with freshness check, atomic write, and manifest.

        If the file exists and is up to date according to ``Last-Modified``
        (and optionally ``Content-Length``), it is not downloaded.

        **Ephemeral mode contract:** when the raw file is absent but its
        ``<target>.manifest.json`` sidecar survives, freshness is judged
        from the sidecar metadata instead of the file stat — a matching
        remote ``ETag``, or ``Content-Length`` + non-newer ``Last-Modified``,
        skips the download entirely and the file is *not* re-created
        (sidecar-only retention). If the sidecar exists but is corrupted
        (e.g. not a JSON object), the check fails safe: the file is simply
        (re)downloaded.

        **CAS-by-SHA256 deduplication (remote_only policy):** when
        ``deduplicate_by_sha256=True``, after downloading the content the
        function checks for existing files in the same directory with the
        same logical base name (slug + partition, different @YYYYMMDD
        timestamp) and compares their manifest SHA-256. If a match is found,
        the new download is discarded and the existing file is returned,
        preventing creation of a new timestamped version when content is
        unchanged. This implements the "remote_only + CAS sha256" policy
        for A7 sources (dynamic exports without reliable HTTP metadata).
        The kept version's sidecar records that the download confirmed it
        (``verified_at``). When that sidecar describes another address than the
        one the server finally answered from (the source renamed the file and
        redirects the old name), the newest sibling sidecar that does (same
        logical key and extension, same ``sha256``) records it too, because a
        planner looks the confirmation up by the final address. Only that one
        sibling is written, and failing to write it never fails the download.

        The provenance sidecar written after a successful GET always records
        the headers captured from the GET stream itself (``ETag`` /
        ``Last-Modified``), so a failed freshness HEAD (e.g. HTTP 404/5xx
        before the GET) never aborts the download and never leaks a
        partially-bound ``head`` variable into the manifest. The one
        exception is a source that is down: when *every* attempt of that
        HEAD failed to connect (``httpx2.ConnectError`` or
        ``httpx2.ConnectTimeout``), or the host's circuit breaker is open,
        the GET is not even tried (see ``Raises``). A ``ReadTimeout``, a
        protocol error after connecting, 5xx and 4xx still leave the GET to
        decide.

        Interrupted streams are resumed with ``Range`` requests across
        attempts (when the server honors them); servers that ignore
        ``Range`` fall back to restart-from-zero.

        The retry budget is progress-aware: an attempt that fails after
        advancing the partial file (with the server honoring ``Range``)
        does not consume ``attempts``; such resumes are capped
        independently by ``max_resumes`` (a :class:`RetryError` is raised
        when exceeded) and wait only ``retry_base_delay`` between them.
        Attempts without progress, or where the server ignores ``Range``
        and restarts from zero, still consume ``attempts``.

        ``progress`` is invoked as ``(downloaded_bytes, total_bytes)`` after
        each chunk is written. ``total_bytes`` is ``0`` when the remote does
        not advertise ``Content-Length``.

        **Source metadata.** The sidecar's ``source_meta`` records what the
        server said: ``etag``, ``last_modified`` (ISO 8601 UTC, with
        ``modified_source="header"``), ``content_type``, ``content_length``,
        ``server_date`` (the ``Date`` header) and ``requested_url`` (the URL
        asked for; the manifest ``url`` is the final one after redirects).
        When the download is skipped because the file is fresh, or because the
        CAS match kept an existing version, the existing sidecar is enriched
        in place: absent ``source_meta`` fields are filled and nothing else
        (``sha256``, ``size_bytes``...) changes; recorded values are never
        overwritten.

        ``source_modified`` / ``modified_source`` let the caller supply a
        source date it already knows (a catalog or API date) for servers that
        send no ``Last-Modified``. **The server's header wins when both
        exist**; the caller's date is used only when the server gives none.
        ``modified_source`` (see :class:`~quantilica.core.manifests.ModifiedSource`)
        is recorded with it, and may be given without a date to state why
        there is none (e.g. ``"coleta"``).

        **Stamping by the downloaded file (``target_for_last_modified``).** The
        stamp of a raw name (``@AAAAMMDD``) is meant to be the modification date
        of the file that was downloaded, but a caller that built ``target_path``
        from an earlier query (a HEAD) names the file after the edition it saw
        then; a source that rewrites the file in between gets the new content
        under the old name (and, if that name existed, over the old edition).
        With ``target_for_last_modified`` (a callable that receives the
        ``Last-Modified`` of the GET response, as an aware ``datetime``, and
        returns the final path), after the body is downloaded and validated in
        the temporary file and before it is moved into place:

        * the destination is recomputed from the response (no ``Last-Modified``
          in the response: ``target_path`` stays, and the time that names a
          sibling comes from the freshness HEAD, then from a ``"header"`` date the
          caller gave as ``source_modified``; with no date at all, an existing
          version of the same file with the same content is returned and nothing
          is written). The callable's directory must be on the same filesystem
          as ``target_path``;
        * the *top* version of the day (the one ``select_current`` would pick; no
          time counts as midnight) decides. Same content: nothing is rewritten, it
          behaves as "already exists" and that path is returned (its manifest is
          kept and only completed and marked verified; if it is missing or
          describes other content it is rewritten, and the mtime only moves
          forward). Other content whose own ``Last-Modified`` (the manifest's
          ``source_meta``; the mtime only when there is none and it falls on the
          day of the name) is NEWER than the
          response's: an old edition served by a lagging mirror; nothing is
          written, the top version is kept (logged as a WARNING with both names,
          dates and sizes) and returned, and the
          freshness check does not ask again for an edition older than the one on
          disk. This is the one case in which a real republication of an older
          edition on the same day is not kept. Otherwise the new edition goes to a
          sibling named with the time of
          the response's own ``Last-Modified`` (``@AAAAMMDDTHHMMSS``, see
          :func:`quantilica.core.lake.timed_version_path`), even when its content
          equals an earlier version of the day (the source went back to the
          previous edition with a new date, and the current version must be the
          one it serves);
        * if the sibling also holds other content (a third content with the same
          ``Last-Modified``), :class:`StorageError` is raised naming both files
          and what to do; nothing is removed. This case is an error on purpose:
          there is no honest name for it;
        * an existing file is never overwritten with different content, except one
          PROVEN corrupt, and only the format validation (``expected_format``)
          proves it (a truncated ZIP has no central directory). Without
          ``expected_format`` nothing is proof and no file is replaced; a manifest
          that merely disagrees with the data (another ``sha256``, a larger size)
          proves nothing, and an I/O error while reading is raised, not taken as
          corruption. A manifest left without its file (sidecar-only retention)
          with another ``sha256`` also holds the name, and its own
          ``Last-Modified`` counts when deciding that what arrived is an old
          edition;
        * the file is put in place with ``os.link`` (fails if the destination
          exists), so two processes never overwrite each other: on
          ``FileExistsError`` the occupant is evaluated again; on a filesystem
          without hard links it falls back to ``os.replace`` after checking that
          the destination does not exist, which leaves a short race window;
        * the manifest (``path``, ``sha256``, ``source_meta``) describes the file
          at its final name, and the final path is returned. A crash between the
          data and the manifest leaves the data without it (or with the previous
          one) until a later download of that day rewrites it;
        * the freshness check also looks at the name the HEAD's
          ``Last-Modified`` gives, at its time-stamped sibling and at the top
          version of the day, so the edition already downloaded is not
          downloaded again.

        ``deduplicate_by_sha256`` applies to the final name. Resume, ``skip``
        (fresh), ``expected_format`` and the size checks work as without it.
        Without the callable (the default) nothing changes. The asynchronous
        client does not take it.

        Args:
            url: The URL to download.
            target_path: The local path to save the file.
            source_id: The source identifier.
            dataset_id: The dataset identifier.
            producer: The producer name.
            params: Optional query parameters.
            headers: Optional headers.
            force: Whether to force download even if fresh.
            check_size: Whether to check file size for freshness.
            progress: Optional progress callback.
            chunk_size: The chunk size for streaming.
            max_bytes: Maximum allowed bytes to download before raising StorageError.
            expect_header: Optional validator callable for first non-empty header line.
            allow_header_only: Whether files containing only a header line are ok.
            expected_format: Optional payload format (e.g. ``"zip"``, ``"parquet"``,
                ``"csv"``). When provided, the streamed ``.tmp`` is validated via
                :func:`quantilica.core.storage.validate_payload_signature` before
                the atomic commit — rejecting Soft-200 HTML/WAF pages, wrong magic
                bytes and truncated archives. ``None`` skips the check (backward
                compatible).
            deduplicate_by_sha256: Keep an existing version with the same
                content instead of creating a new timestamped one (see above).
            source_modified: A source date known to the caller (aware; naive
                is taken as UTC), used only when the server sends no
                ``Last-Modified``.
            modified_source: Provenance of ``source_modified``.
            target_for_last_modified: Recomputes the destination from the
                ``Last-Modified`` of the GET response and turns on the rule
                "never overwrite different content" (see above). ``None``
                (default) keeps the previous behavior.
            expected_size: The size in bytes the caller knows the resource has
                (e.g. the ``size`` a catalog lists), for servers that state no
                size in the response (chunked, no ``Content-Length``). Used
                only when the response implies none by itself (no
                ``Content-Length``, ``Content-Range`` total or size-bearing
                ``ETag``; a content-encoded body implies none either). Then:
                a local file smaller than ``expected_size`` (or a sidecar whose
                ``size_bytes`` is) is not fresh, and a download that ends
                with fewer bytes than ``expected_size`` is restarted from zero
                (a resume only goes through ``If-Range``) and, once the
                attempts run out, raises :class:`IncompleteDownloadError`
                without promoting the file or writing the manifest. Larger is
                accepted both ways: the catalog may be stale, and holding it
                against the file would download the same bytes at every run.
                A ``size`` wrong in the catalog, larger than the real file, is
                therefore an error at every run until the catalog is fixed.
                ``None`` (default) or a non-positive value leaves the behavior
                as before.

        Returns:
            Path: The path to the downloaded file.

        Raises:
            StorageError: If there is insufficient disk space or the file cannot
                be written (a network error while reading the body is retried
                like any other, resuming with ``Range`` when possible).
            IncompleteDownloadError: If the body ended short of the size the
                server or ``expected_size`` implied.
            RetryError: The attempts ran out; also raised, with no GET sent and
                nothing written (an existing file and manifest stay intact),
                when no attempt of the freshness HEAD could connect to the
                source (its message says so; ``errors`` holds each attempt's
                exception).
            CircuitOpenError: The circuit breaker of the host is open (at the
                freshness HEAD or at the GET); no request is sent.
        """
        from .http_download import DownloadParams, run_download

        return run_download(
            self,
            DownloadParams(
                url=url,
                target=Path(target_path),
                source_id=source_id,
                dataset_id=dataset_id,
                producer=producer,
                params=params,
                headers=headers,
                force=force,
                check_size=check_size,
                progress=progress,
                chunk_size=chunk_size,
                max_bytes=max_bytes,
                expect_header=expect_header,
                allow_header_only=allow_header_only,
                expected_format=expected_format,
                deduplicate_by_sha256=deduplicate_by_sha256,
                source_modified=source_modified,
                modified_source=modified_source,
                expected_size=expected_size,
                target_for_last_modified=target_for_last_modified,
            ),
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


@dataclass(frozen=True)
class ZipMember:
    """Metadata of an individual member inside a remote or local ZIP file.

    .. deprecated::
        Só existe como retorno de :func:`remote_zip_members` e sai com ela na
        próxima versão MAJOR.
    """

    name: str
    size: int
    compressed_size: int
    crc: int
    offset: int


def remote_zip_members(
    client: HttpClient,
    url: str,
    *,
    chunk_tail_size: int = 65536,
) -> list[ZipMember]:
    """Inspect a remote ZIP file via Range requests and list its members.

    Reads the End of Central Directory (EOCD) record from the tail of the
    remote file, fetches the Central Directory record table (if not already
    within the fetched tail), and returns a list of :class:`ZipMember` objects
    without downloading the member bodies.

    .. deprecated::
        Sem uso no ecossistema e sem substituto. Sai na próxima versão MAJOR.
    """
    warnings.warn(
        "remote_zip_members está obsoleto e sai na próxima versão MAJOR; "
        "não há substituto",
        DeprecationWarning,
        stacklevel=2,
    )
    head = client.head_or_get(url)
    raw_len = head.headers.get("Content-Length")
    if not raw_len:
        raise FetchError(
            f"Server did not return Content-Length for {url}; cannot inspect tail"
        )
    total_size = int(raw_len)
    if total_size < 22:
        raise FetchError(
            f"Remote file at {url} is too small to be a valid ZIP ({total_size} bytes)"
        )

    tail_size = min(total_size, max(chunk_tail_size, 22))
    tail_start = total_size - tail_size
    tail_bytes = client.get_bytes(
        url, headers={"Range": f"bytes={tail_start}-{total_size - 1}"}
    )

    eocd_pos = tail_bytes.rfind(b"PK\x05\x06")
    if eocd_pos == -1:
        raise FetchError(f"End of Central Directory (EOCD) not found in {url}")

    if len(tail_bytes) - eocd_pos < 22:
        raise FetchError(f"Corrupt EOCD record in {url}")

    (
        _magic,
        _disk_no,
        _cd_disk,
        _num_entries_disk,
        _total_entries,
        cd_size,
        cd_offset,
        _comment_len,
    ) = struct.unpack("<4sHHHHIIH", tail_bytes[eocd_pos : eocd_pos + 22])

    buffer_offset = cd_offset - tail_start
    if buffer_offset >= 0 and buffer_offset + cd_size <= len(tail_bytes):
        cd_data = tail_bytes[buffer_offset : buffer_offset + cd_size]
    else:
        cd_end = cd_offset + cd_size - 1
        cd_data = client.get_bytes(
            url, headers={"Range": f"bytes={cd_offset}-{cd_end}"}
        )

    members: list[ZipMember] = []
    pos = 0
    cd_len = len(cd_data)
    while pos + 46 <= cd_len:
        if cd_data[pos : pos + 4] != b"PK\x01\x02":
            break
        header = cd_data[pos : pos + 46]
        (
            _sig,
            _ver_made,
            _ver_need,
            flag,
            _method,
            _time,
            _date,
            crc,
            comp_size,
            uncomp_size,
            name_len,
            extra_len,
            comment_len,
            _disk_start,
            _int_attr,
            _ext_attr,
            local_offset,
        ) = struct.unpack("<4sHHHHHHIIIHHHHHII", header)
        name_bytes = cd_data[pos + 46 : pos + 46 + name_len]
        encoding = "utf-8" if (flag & 0x800) else "cp437"
        try:
            member_name = name_bytes.decode(encoding)
        except UnicodeDecodeError:
            member_name = name_bytes.decode("latin-1", errors="replace")

        members.append(
            ZipMember(
                name=member_name,
                size=uncomp_size,
                compressed_size=comp_size,
                crc=crc,
                offset=local_offset,
            )
        )
        pos += 46 + name_len + extra_len + comment_len

    return members


class AsyncHttpClient:
    """Small asynchronous HTTP client wrapper around ``httpx2``.

    Unlike :class:`HttpClient` it has **no per-host traffic control**: no
    :class:`HostPolicy` (pacing, ``429`` pause, circuit breaker,
    ``max_concurrency``, ``max_redirects``, ``deadline``) and no
    ``min_interval`` spacing. Passing ``host_policies`` or a ``min_interval``
    above zero raises ``ValueError`` rather than being ignored without a
    word; use :class:`HttpClient` (in a thread) when the host needs a policy.
    Only the retry loop (``attempts``, ``retry_base_delay`` and the server's
    ``Retry-After``) applies.
    """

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
        transport: httpx2.AsyncBaseTransport | None = None,
        logger: logging.Logger | None = None,
        cookies: httpx2.Cookies | None = None,
        limits: httpx2.Limits | None = None,
        emulate_browser: bool = False,
        min_interval: float = 0.0,
        host_policies: Mapping[str, HostPolicy] | None = None,
    ) -> None:
        if emulate_browser:
            default_headers: dict[str, str] = dict(BROWSER_HEADERS)
            default_headers.setdefault("Accept-Encoding", "gzip, deflate")
            if headers:
                default_headers.update(headers)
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
        if host_policies:
            raise ValueError(
                "AsyncHttpClient does not apply host_policies (no pacing, 429 "
                "pause or circuit breaker); use HttpClient for hosts that need "
                "a HostPolicy"
            )
        if min_interval > 0:
            raise ValueError(
                "AsyncHttpClient does not apply min_interval; use HttpClient "
                "(or space the calls yourself)"
            )
        self.host_policies: dict[str, HostPolicy] = {}
        """Always empty: the async client reads no host policy."""
        self._min_interval = 0.0
        self._async_client: httpx2.AsyncClient | None = None

    @property
    def min_interval(self) -> float:
        """Always ``0.0``: the async client does not space requests."""
        return self._min_interval

    @min_interval.setter
    def min_interval(self, value: float) -> None:
        if float(value) > 0:
            raise ValueError(
                "AsyncHttpClient does not apply min_interval; use HttpClient "
                "(or space the calls yourself)"
            )

    def _build_async_client(self) -> httpx2.AsyncClient:
        return httpx2.AsyncClient(
            timeout=self.timeout,
            follow_redirects=self.follow_redirects,
            headers=self.headers,
            verify=self.verify,
            transport=self.transport,
            cookies=self.cookies,
            limits=self.limits,
        )

    def _get_async_client(self) -> tuple[httpx2.AsyncClient, bool]:
        if self._async_client is not None:
            return self._async_client, True
        return self._build_async_client(), False

    async def __aenter__(self) -> AsyncHttpClient:
        if self._async_client is None:
            self._async_client = self._build_async_client()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._async_client is not None:
            try:
                await self._async_client.aclose()
            finally:
                self._async_client = None

    async def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        data: Any | None = None,
        content: bytes | None = None,
        json: Any | None = None,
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
        """

        async def do_request() -> httpx2.Response:
            start = time.perf_counter()
            client, is_persistent = self._get_async_client()
            if is_persistent:
                response = await client.request(
                    method,
                    url,
                    params=params,
                    headers=headers,
                    data=data,
                    content=content,
                    json=json,  # noqa: E501
                )
                self.cookies.update(response.cookies)
            else:
                async with client as c:
                    response = await c.request(
                        method,
                        url,
                        params=params,
                        headers=headers,
                        data=data,
                        content=content,
                        json=json,  # noqa: E501
                    )
                    self.cookies.update(response.cookies)
            elapsed = time.perf_counter() - start
            self.logger.debug(
                bind_context(
                    "HTTP Request (Async)",
                    method=method,
                    url=str(response.url),
                    status=response.status_code,
                    elapsed=f"{elapsed:.3f}s",
                )
            )
            if response.status_code in RETRY_STATUS_CODES:
                raise RetryableHttpStatusError(
                    str(response.url),
                    response.status_code,
                    retry_after=_parse_retry_after(response.headers.get("Retry-After")),
                )
            try:
                response.raise_for_status()
            except httpx2.HTTPStatusError as exc:
                raise HttpStatusError(str(response.url), response.status_code) from exc
            return response

        return await async_retry_call(
            do_request,
            attempts=self.attempts,
            base_delay=self.retry_base_delay,
            retry_exceptions=DEFAULT_RETRY_EXCEPTIONS,
            max_retry_after=self.retry_after_max,
        )

    async def get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx2.Response:
        """Fetch a URL and return the response.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            httpx2.Response: The HTTP response.
        """
        return await self.request("GET", url, params=params, headers=headers)

    async def head(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx2.Response:
        """Perform a HEAD request and return the response.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            httpx2.Response: The HTTP response.
        """
        return await self.request("HEAD", url, params=params, headers=headers)

    async def head_or_get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx2.Response:
        """Perform a HEAD request, falling back to GET with streaming if unsupported.

        Some servers don't support HEAD requests. This method tries HEAD first,
        and if it fails with 403, 405 or 501, opens a GET with streaming, reads only
        headers, and closes the connection without downloading the body.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            httpx2.Response: The HTTP response.
        """
        try:
            return await self.head(url, params=params, headers=headers)
        except HttpStatusError as e:
            if e.status_code not in (403, 405, 501):
                raise
        request_headers = dict(self.headers)
        if headers:
            request_headers.update(headers)

        async def _stream_fallback() -> httpx2.Response:
            async with httpx2.AsyncClient(
                timeout=self.timeout,
                follow_redirects=self.follow_redirects,
                headers=request_headers,
                verify=self.verify,
                transport=self.transport,
                cookies=self.cookies,
            ) as client:
                async with client.stream("GET", url, params=params) as response:
                    self.cookies.update(response.cookies)
                    try:
                        response.raise_for_status()
                    except httpx2.HTTPStatusError as exc:
                        raise HttpStatusError(
                            str(response.url), response.status_code
                        ) from exc
                    return response

        return await async_retry_call(
            _stream_fallback,
            attempts=self.attempts,
            base_delay=self.retry_base_delay,
            retry_exceptions=DEFAULT_RETRY_EXCEPTIONS,
            max_retry_after=self.retry_after_max,
        )

    async def head_metadata(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Async version of head_metadata.

        Returns ``{"size": int, "last_modified": datetime | None}``.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            dict[str, Any]: A dictionary containing 'size' and 'last_modified'.
        """
        resp = await self.head(url, params=params, headers=headers)
        size = int(resp.headers.get("Content-Length", 0))
        lm_str = resp.headers.get("Last-Modified")
        last_modified: dt.datetime | None = None
        if lm_str:
            try:
                last_modified = email.utils.parsedate_to_datetime(lm_str)
            except Exception:
                pass
        return {"size": size, "last_modified": last_modified}

    async def head_metadata_or_get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        """Async version of head_metadata with fallback.

        Returns ``{"size": int, "last_modified": datetime | None}``.
        Uses :meth:`head_or_get` internally.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            dict[str, Any]: A dictionary containing 'size' and 'last_modified'.
        """
        resp = await self.head_or_get(url, params=params, headers=headers)
        size = int(resp.headers.get("Content-Length", 0))
        lm_str = resp.headers.get("Last-Modified")
        last_modified: dt.datetime | None = None
        if lm_str:
            try:
                last_modified = email.utils.parsedate_to_datetime(lm_str)
            except Exception:
                pass
        return {"size": size, "last_modified": last_modified}

    async def head_last_modified_date(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> dt.date | None:
        """Async version of :meth:`HttpClient.head_last_modified_date`.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            dt.date | None: The parsed date, or None if unavailable or on error.
        """
        try:
            meta = await self.head_metadata_or_get(url, params=params, headers=headers)
        except Exception as exc:
            self.logger.warning(f"Could not fetch metadata for {url}: {exc}")
            return None
        last_modified = meta.get("last_modified")
        return last_modified.date() if last_modified else None

    async def get_bytes(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> bytes:
        """Fetch a URL and return response bytes.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            bytes: The response content.
        """
        response = await self.get(url, params=params, headers=headers)
        return response.content

    async def get_text(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        encoding: str | None = None,
    ) -> str:
        """Fetch a URL and return response text.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.
            encoding: Optional encoding to override the response encoding.

        Returns:
            str: The response text.
        """
        response = await self.get(url, params=params, headers=headers)
        if encoding:
            response.encoding = encoding
        return response.text

    async def get_json(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Any:
        """Fetch a URL and parse JSON.

        Args:
            url: The URL to fetch.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            Any: The parsed JSON data.

        Raises:
            FetchError: If the JSON is invalid.
        """
        response = await self.get(url, params=params, headers=headers)
        try:
            return response.json()
        except ValueError as exc:
            raise FetchError(f"Invalid JSON while fetching {response.url}") from exc

    async def download(
        self,
        url: str,
        target_path: str | Path,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Path:
        """Download a URL to a file using atomic write.

        Args:
            url: The URL to download.
            target_path: The local path to save the file.
            params: Optional query parameters.
            headers: Optional headers.

        Returns:
            Path: The path to the downloaded file.
        """
        content = await self.get_bytes(url, params=params, headers=headers)
        return write_bytes_atomic(target_path, content)

    async def download_with_manifest(
        self,
        url: str,
        target_path: str | Path,
        *,
        source_id: str,
        dataset_id: str,
        producer: str,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        force: bool = False,
        check_size: bool = True,
        progress: ProgressCallback | None = None,
        chunk_size: int = DEFAULT_STREAM_CHUNK_SIZE,
        expected_format: ExpectedFormat | None = None,
        source_modified: dt.datetime | None = None,
        modified_source: str | None = None,
        expected_size: int | None = None,
    ) -> Path:
        """Stream a URL to disk asynchronously with freshness check and manifest.

        See :meth:`HttpClient.download_with_manifest` for parameter semantics
        and the progress-aware retry budget (``attempts`` / ``max_resumes``).
        As there, a freshness HEAD whose every attempt failed to connect ends
        the download with :class:`RetryError` before any GET.

        Args:
            url: The URL to download.
            target_path: The local path to save the file.
            source_id: The source identifier.
            dataset_id: The dataset identifier.
            producer: The producer name.
            params: Optional query parameters.
            headers: Optional headers.
            force: Whether to force download even if fresh.
            check_size: Whether to check file size for freshness.
            progress: Optional progress callback.
            chunk_size: The chunk size for streaming.
            expected_format: Optional payload format validated before the atomic
                commit (see the sync :meth:`download_with_manifest`).
            source_modified: A source date known to the caller, used only when
                the server sends no ``Last-Modified``.
            modified_source: Provenance of ``source_modified``.
            expected_size: The size the caller knows the resource has, for
                servers that state none (see the sync
                :meth:`download_with_manifest`).

        Returns:
            Path: The path to the downloaded file.
        """
        from .http_download import DownloadParams
        from .http_download_async import run_download_async

        return await run_download_async(
            self,
            DownloadParams(
                url=url,
                target=Path(target_path),
                source_id=source_id,
                dataset_id=dataset_id,
                producer=producer,
                params=params,
                headers=headers,
                force=force,
                check_size=check_size,
                progress=progress,
                chunk_size=chunk_size,
                max_bytes=None,
                expect_header=None,
                allow_header_only=False,
                expected_format=expected_format,
                deduplicate_by_sha256=False,
                source_modified=source_modified,
                modified_source=modified_source,
                expected_size=expected_size,
            ),
        )

    @contextlib.asynccontextmanager
    async def stream(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        data: Any | None = None,
    ) -> AsyncGenerator[httpx2.Response, None]:
        """Open a streaming HTTP request asynchronously.

        Args:
            method: The HTTP method to use.
            url: The URL to request.
            params: Optional query parameters.
            headers: Optional headers.
            data: Optional form data.

        Yields:
            httpx2.Response: The HTTP response stream.

        Raises:
            HttpStatusError: If a non-retryable error status is received.
        """
        if self._async_client is not None:
            async with self._async_client.stream(
                method, url, params=params, headers=headers, data=data
            ) as response:  # noqa: E501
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
            async with httpx2.AsyncClient(
                timeout=self.timeout,
                follow_redirects=self.follow_redirects,
                headers=request_headers,
                verify=self.verify,
                transport=self.transport,
                cookies=self.cookies,
                limits=self.limits,
            ) as client:
                async with client.stream(method, url, params=params) as response:
                    try:
                        response.raise_for_status()
                    except httpx2.HTTPStatusError as exc:
                        url_str = str(response.url)
                        raise HttpStatusError(url_str, response.status_code) from exc
                    yield response


def _open_atomic_temp(target: Path) -> tuple[int, Path]:
    """Create a temp file alongside ``target`` for atomic write."""
    ensure_parent(target)
    remove_stale_atomic_temps(target)
    fd, raw_temp_path = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=target.parent,
    )
    return fd, Path(raw_temp_path)


def _sync_mtime_from_last_modified(target: Path, header_value: str | None) -> None:
    """Set ``target``'s mtime from an HTTP ``Last-Modified`` header."""
    if not header_value:
        return
    try:
        dt = email.utils.parsedate_to_datetime(header_value)
        os.utime(target, (time.time(), dt.timestamp()))
    except (ValueError, TypeError, OSError):
        pass


def _write_manifest(
    target: Path,
    *,
    source_id: str,
    dataset_id: str,
    url: str,
    sha256: str,
    size_bytes: int,
    producer: str | None,
    etag: str | None = None,
    last_modified: str | None = None,
    source_meta: SourceMetadata | None = None,
) -> None:
    """Write the sidecar for a fresh download.

    ``source_meta`` is recorded whenever any of its fields is known, not only
    when the server sent a validator. The legacy ``etag`` / ``last_modified``
    arguments are used only when no ``source_meta`` is given.
    """
    manifest = DownloadManifest.from_digest(
        source_id=source_id,
        dataset_id=dataset_id,
        url=url,
        sha256=sha256,
        size_bytes=size_bytes,
        path=str(target.absolute()),
        producer=producer,
    )
    if source_meta is None and (etag or last_modified):
        source_meta = SourceMetadata(etag=etag, last_modified=last_modified)
    if has_source_metadata(source_meta):
        manifest = dataclasses.replace(manifest, source_meta=source_meta)
    write_manifest_sidecar(target, manifest)


def _requested_url(url: str, params: Mapping[str, Any] | None) -> str:
    """The URL the caller asked for, with ``params`` merged into its query."""
    if not params:
        return url
    try:
        return str(httpx2.URL(url).copy_merge_params(params))
    except Exception:
        return url


def _iso_utc_or_none(value: str | None) -> str | None:
    """An HTTP-date / ISO date header as ISO 8601 UTC (``None`` if unparseable)."""
    parsed = parse_remote_datetime(value)
    return isoformat_utc(parsed) if parsed is not None else None


def _resolve_modified(
    header_value: str | None,
    source_modified: dt.datetime | None,
    modified_source: str | None,
) -> tuple[str | None, str | None]:
    """Pick ``(last_modified, modified_source)``: the server's header wins."""
    from_header = _iso_utc_or_none(header_value)
    if from_header is not None:
        return from_header, ModifiedSource.HEADER.value
    if source_modified is not None:
        if source_modified.tzinfo is None:
            source_modified = source_modified.replace(tzinfo=dt.UTC)
        return isoformat_utc(source_modified), modified_source
    return None, modified_source


def _clean(value: str | None) -> str | None:
    value = (value or "").strip()
    return value or None


def _source_meta_from_outcome(
    outcome: Mapping[str, Any],
    *,
    requested_url: str,
    source_modified: dt.datetime | None,
    modified_source: str | None,
) -> SourceMetadata:
    """``SourceMetadata`` for a GET whose headers were captured in ``outcome``."""
    last_modified, origin = _resolve_modified(
        outcome.get("last_modified"), source_modified, modified_source
    )
    return SourceMetadata(
        etag=_clean(outcome.get("etag")),
        last_modified=last_modified,
        content_type=_clean(outcome.get("content_type")),
        content_length=outcome.get("content_length") or None,
        requested_url=requested_url,
        server_date=_iso_utc_or_none(outcome.get("date")),
        modified_source=origin,
    )


def _source_meta_from_head(
    response: httpx2.Response,
    *,
    requested_url: str,
    source_modified: dt.datetime | None,
    modified_source: str | None,
) -> SourceMetadata:
    """``SourceMetadata`` for the headers of a freshness ``HEAD``."""
    headers = response.headers
    length: int | None = None
    with contextlib.suppress(ValueError, TypeError):
        length = int(headers.get("Content-Length") or 0) or None
    return _source_meta_from_outcome(
        {
            "etag": headers.get("ETag"),
            "last_modified": headers.get("Last-Modified"),
            "content_type": headers.get("Content-Type"),
            "content_length": length,
            "date": headers.get("Date"),
        },
        requested_url=requested_url,
        source_modified=source_modified,
        modified_source=modified_source,
    )


def _enrich_sidecar(
    target: Path,
    source_meta: SourceMetadata,
    logger: logging.Logger,
) -> None:
    """Fill the sidecar's absent ``source_meta`` fields; never fails the download."""
    try:
        if enrich_sidecar_source_meta(target, source_meta):
            logger.debug(f"Enriched source metadata of {target.name}")
    except Exception as exc:
        # The atomic write raises StorageError (not OSError) on a read-only disk
        # or ENOSPC; a hit that returns early must never become fatal for it.
        logger.warning(f"Could not enrich the sidecar of {target.name}: {exc}")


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


def _enrich_sidecar_from_head(
    target: Path,
    head: httpx2.Response,
    *,
    ephemeral: bool,
    requested_url: str,
    source_modified: dt.datetime | None,
    modified_source: str | None,
    logger: logging.Logger,
) -> None:
    """Freshness hit: add what the ``HEAD`` taught to the existing sidecar.

    With the raw file present the verdict can be weak (no ``Last-Modified``:
    same size, or ``check_size=False``), and the disk may hold an older
    version than the one the server describes now. Then only descriptive
    fields are added (``content_type``, ``server_date``, ``requested_url``, and
    ``content_length`` when it equals the recorded ``size_bytes``); validators
    (``etag``, ``last_modified`` and the caller's date) are added only when
    ``Last-Modified`` was compared. In the sidecar-only case the verdict is the
    manifest's own, so everything is enriched.
    """
    meta = _source_meta_from_head(
        head,
        requested_url=requested_url,
        source_modified=source_modified,
        modified_source=modified_source,
    )
    if not ephemeral and _iso_utc_or_none(head.headers.get("Last-Modified")) is None:
        recorded_size = _recorded_size(target)
        meta = dataclasses.replace(
            meta,
            etag=None,
            last_modified=None,
            modified_source=None if meta.last_modified else meta.modified_source,
            content_length=(
                meta.content_length if meta.content_length == recorded_size else None
            ),
        )
    _enrich_sidecar(target, meta, logger)


def _recorded_size(target: Path) -> int | None:
    """``size_bytes`` of the sidecar next to ``target`` (``None`` if unreadable)."""
    try:
        payload = json.loads(manifest_sidecar_path(target).read_text(encoding="utf-8"))
        return int(payload["size_bytes"])
    except (OSError, ValueError, TypeError, KeyError):
        return None


def _enrich_sidecar_from_outcome(
    target: Path,
    outcome: Mapping[str, Any],
    *,
    requested_url: str,
    source_modified: dt.datetime | None,
    modified_source: str | None,
    logger: logging.Logger,
) -> None:
    """CAS hit: add what the discarded GET taught to the kept version's sidecar."""
    _enrich_sidecar(
        target,
        _source_meta_from_outcome(
            outcome,
            requested_url=requested_url,
            source_modified=source_modified,
            modified_source=modified_source,
        ),
        logger,
    )


def _parse_http_datetime(value: str | None) -> dt.datetime | None:
    """Parse an RFC 1123/ISO-8601 date string into an aware datetime."""
    return parse_remote_datetime(value)


def _is_up_to_date_via_manifest(
    response: httpx2.Response,
    manifest: DownloadManifest,
    *,
    check_size: bool = True,
    expected_size: int | None = None,
) -> bool:
    """Check up-to-date status using a sidecar manifest instead of file stat.

    Used when the raw file was deleted (ephemeral retention) but its
    ``<file>.manifest.json`` sidecar survives. A match on either remote
    ``ETag`` or (size + Last-Modified) means the remote content is
    unchanged since the manifest was written. The rule itself lives in
    :func:`quantilica.core.manifests.manifest_matches_remote`, shared with
    the FTP client.
    """
    content_length = response.headers.get("Content-Length")
    remote_size: int | None = None
    if content_length:
        with contextlib.suppress(ValueError, TypeError):
            remote_size = int(content_length)
    return manifest_matches_remote(
        manifest,
        remote_size=remote_size,
        remote_modified=_parse_http_datetime(response.headers.get("Last-Modified")),
        remote_etag=response.headers.get("ETag"),
        check_size=check_size,
        # What the server says about the size (``Content-Length``, then a sized
        # ``ETag``) wins over what the caller knows.
        expected_size=(
            _catalog_size_if_unstated(response.headers, expected_size)
            if remote_size is None
            else None
        ),
    )


def _head_fresh(
    response: httpx2.Response,
    target: Path,
    *,
    check_size: bool = True,
    expected_size: int | None = None,
) -> tuple[bool, bool]:
    """Return ``(up_to_date, ephemeral)`` for the download freshness check.

    ``ephemeral`` is ``True`` when the raw local file is missing but the
    manifest sidecar attests the remote content is still current — the
    download is then skipped without re-creating the file.
    """
    if target.exists():
        return (
            not _is_remote_more_recent(
                response, target, check_size=check_size, expected_size=expected_size
            ),
            False,
        )
    sidecar = manifest_sidecar_path(target)
    if not sidecar.exists():
        return (False, False)
    try:
        manifest = DownloadManifest.read_json(sidecar)
    except (AttributeError, OSError, TypeError, ValueError):
        # Corrupted/unexpected sidecar payload -> fail-safe: redownload.
        return (False, False)
    fresh = _is_up_to_date_via_manifest(
        response, manifest, check_size=check_size, expected_size=expected_size
    )
    return (bool(fresh), bool(fresh))


def is_remote_more_recent(
    response: httpx2.Response,
    local_path: Path,
    *,
    check_size: bool = True,
    expected_size: int | None = None,
) -> bool:
    """Check if the remote resource is more recent than the local file.

    Shared freshness predicate used by both ``download`` (sync) and
    ``check`` (verification-only) flows so they always agree.

    With ``check_size`` the size of the local file is compared with the
    remote one, taken from the first source that has it: ``Content-Length``
    (any difference means stale), an ``ETag`` of the form
    ``"<mtime>-<size>"`` (a smaller local file means stale: it is a truncated
    or outdated copy) and, when the response states no size at all (a chunked
    or content-encoded body), ``expected_size`` (the size the caller knows,
    e.g. from a catalog: a smaller local file means stale). A larger local
    file is never stale by an ``ETag`` or catalog size, which may be outdated.
    Without any of them only ``Last-Modified`` decides, as before.

    When the local file was deleted (ephemeral retention) but the
    ``<file>.manifest.json`` sidecar survives, freshness is judged against
    the manifest metadata instead of the missing file stat.
    """
    if not local_path.exists():
        sidecar = manifest_sidecar_path(local_path)
        if not sidecar.exists():
            return True
        try:
            manifest = DownloadManifest.read_json(sidecar)
        except (AttributeError, OSError, TypeError, ValueError):
            # Corrupted/unexpected sidecar payload -> fail-safe: refetch.
            return True
        if not _is_up_to_date_via_manifest(
            response, manifest, check_size=check_size, expected_size=expected_size
        ):
            return True
        return False

    # 1. Check size if requested
    if check_size:
        content_length = response.headers.get("Content-Length")
        content_length_ok = False
        if content_length:
            try:
                remote_size = int(content_length)
                content_length_ok = True
                if local_path.stat().st_size != remote_size:
                    return True
            except (ValueError, TypeError):
                content_length_ok = False
        if not content_length_ok:
            with contextlib.suppress(OSError):
                if _size_says_stale(
                    response.headers, local_path.stat().st_size, expected_size
                ):
                    return True

    # 2. Check Last-Modified
    last_modified = response.headers.get("Last-Modified")
    if not last_modified:
        # If we can't check modification date and size was OK (or not checked),
        # we assume it's NOT more recent (up to date).
        return False

    try:
        dt = email.utils.parsedate_to_datetime(last_modified)
        remote_mtime = dt.timestamp()
        # 1s buffer for precision
        return local_path.stat().st_mtime < (remote_mtime - 1)
    except (ValueError, TypeError, OSError):
        return True


def _etag_size_for_freshness(headers: Mapping[str, str]) -> int | None:
    """Size a sized ``ETag`` states, unless the body is content-encoded.

    ``Content-Range`` is deliberately not read: a freshness probe is not a
    ranged request, and a ``Content-Range`` on it must not hide the ``ETag``.
    """
    if _is_content_encoded(headers):
        return None
    return etag_implied_size(headers.get("ETag"))


def _catalog_size_if_unstated(
    headers: Mapping[str, str], expected_size: int | None
) -> int | None:
    """``expected_size`` if the response states no size of its own, else ``None``.

    Same precedence as :func:`_implied_total`: ``Content-Length``, then a sized
    ``ETag``, then the caller's size.
    """
    if expected_size is None or expected_size <= 0 or headers.get("Content-Length"):
        return None
    return None if _etag_size_for_freshness(headers) is not None else expected_size


def _size_says_stale(
    headers: Mapping[str, str], local_size: int, expected_size: int | None
) -> bool:
    """Whether a size the response (or the caller) states says the local file is stale.

    Only used when ``Content-Length`` is absent. A local file is stale when it is
    **smaller** than the size a sized ``ETag`` states or, when the response
    states none, than ``expected_size``: exactly the files the download check
    would reject as incomplete. A larger local file is never stale by size: the
    ``ETag`` or the catalog may be outdated, and treating it as stale would
    download the same bytes at every run.
    """
    total = _etag_size_for_freshness(headers)
    if total is None:
        total = _catalog_size_if_unstated(headers, expected_size)
    return total is not None and local_size < total


_is_remote_more_recent = is_remote_more_recent
"""Backward-compatible alias for the pre-1.0 private name."""
