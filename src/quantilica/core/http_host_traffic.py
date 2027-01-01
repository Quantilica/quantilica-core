"""Controle de tráfego por host do ``HttpClient``."""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import httpx2

from .exceptions import DeadlineExceededError
from .http_base import MaintenancePageError, _expects_html, _html_where_data_expected
from .http_policy import HostPolicy, RateLimiter, _LogicalCall, _parse_retry_after
from .ratelimit import HostGuard, looks_like_maintenance_html

if TYPE_CHECKING:
    from .http import HttpClient


class _HostTraffic:
    """Controle por host do cliente: política, disjuntor e leitura das respostas."""

    # Só para o verificador de tipos: o estado e os métodos vêm de ``HttpClient``.
    if TYPE_CHECKING:
        host_policies: dict[str, HostPolicy]
        retry_after_max: float | None
        _rate_limiter: RateLimiter
        _host_guards: dict[str, HostGuard]
        _host_semaphores: dict[str, threading.BoundedSemaphore]
        _host_slots_held: threading.local
        _lock: threading.Lock
        _clock: Callable[[], float]
        _sleep: Callable[[float], None]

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
        return self  # pyright: ignore[reportReturnType]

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
