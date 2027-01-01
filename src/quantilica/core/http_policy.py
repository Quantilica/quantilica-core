"""Política de host e espaçamento entre requisições."""

from __future__ import annotations

import datetime as dt
import email.utils
import math
import threading
import time
from dataclasses import dataclass

from .http_base import _DEFAULT_MAX_REDIRECTS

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


class _LogicalCall:
    """What one call of ``request()`` shares across its retry attempts."""

    __slots__ = ("failed_on", "started")

    def __init__(self, started: float) -> None:
        self.started = started
        """Clock reading at the start of the call (the ``deadline`` origin)."""
        self.failed_on: set[int] = set()
        """Ids of the host guards the call already fed with a failure."""
