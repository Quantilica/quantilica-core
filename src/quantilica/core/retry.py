"""Small retry helpers with exponential backoff."""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from functools import wraps
from typing import ParamSpec, TypeVar

from .exceptions import QuantilicaError

P = ParamSpec("P")
T = TypeVar("T")

DEFAULT_RETRY_AFTER_MAX = 900.0
"""Longest server ``Retry-After`` (seconds) the retry helpers will sleep for."""


class RetryError(QuantilicaError):
    """Raised when a retry policy exhausts all attempts."""

    def __init__(
        self,
        message: str,
        *,
        attempts: int,
        errors: tuple[BaseException, ...] = (),
    ) -> None:
        """Initialize the RetryError.

        Args:
            message: The error message.
            attempts: The number of attempts made before failing.
            errors: The exception of each failed attempt, in order (empty when
                the error does not come from an exhausted attempt loop). The
                last one is also the ``__cause__``.
        """
        super().__init__(message)
        self.attempts = attempts
        self.errors = errors


def exponential_delay(
    attempt: int,
    *,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: float = 0.0,
) -> float:
    """Return the delay for a one-based retry attempt number.

    Args:
        attempt: The current attempt number (1-based).
        base_delay: The base delay in seconds.
        max_delay: The maximum delay in seconds.
        jitter: The maximum jitter to add to the delay.

    Returns:
        float: The calculated delay in seconds.

    Raises:
        ValueError: If attempt is less than 1.
    """
    if attempt < 1:
        raise ValueError("attempt must be >= 1")
    delay = min(base_delay * (2 ** (attempt - 1)), max_delay)
    if jitter > 0:
        delay += random.uniform(0, jitter)
    return delay


def _check_retry_after(
    retry_after: float,
    max_retry_after: float | None,
    attempt: int,
    exc: BaseException,
) -> None:
    """Refuse a server-imposed wait above ``max_retry_after``."""
    if max_retry_after is not None and retry_after > max_retry_after:
        raise RetryError(
            f"Server asked to wait {retry_after:.0f}s (Retry-After), more than "
            f"the {max_retry_after:.0f}s limit; not waiting",
            attempts=attempt,
        ) from exc


def retry_call[T](
    func: Callable[[], T],
    *,
    attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: float = 0.0,
    retry_exceptions: tuple[type[BaseException], ...] = (Exception,),
    sleep: Callable[[float], None] = time.sleep,
    max_retry_after: float | None = DEFAULT_RETRY_AFTER_MAX,
) -> T:
    """Call a function using retry with exponential backoff.

    Args:
        func: The function to call.
        attempts: Maximum number of attempts.
        base_delay: Base delay between attempts.
        max_delay: Maximum delay between attempts.
        jitter: Maximum jitter to add.
        retry_exceptions: Tuple of exceptions to catch and retry.
        sleep: Function to use for sleeping.
        max_retry_after: Longest ``retry_after`` (seconds) the error may ask
            for. A longer one is not waited: the call fails at once with a
            :class:`RetryError` that says so. ``None`` waits for any value.

    Returns:
        T: The return value of the function.

    Raises:
        ValueError: If attempts is less than 1.
        RetryError: If all attempts fail, or the server asks to wait longer
            than ``max_retry_after``.
    """
    if attempts < 1:
        raise ValueError("attempts must be >= 1")

    last_error: BaseException | None = None
    errors: list[BaseException] = []
    for attempt in range(1, attempts + 1):
        try:
            return func()
        except retry_exceptions as exc:
            last_error = exc
            errors.append(exc)
            if attempt == attempts:
                break
            retry_after = getattr(exc, "retry_after", None)
            if retry_after is not None and retry_after > 0:
                _check_retry_after(retry_after, max_retry_after, attempt, exc)
                delay = float(retry_after)
            else:
                delay = exponential_delay(
                    attempt,
                    base_delay=base_delay,
                    max_delay=max_delay,
                    jitter=jitter,
                )
            sleep(delay)

    message = f"Operation failed after {attempts} attempt(s)"
    raise RetryError(message, attempts=attempts, errors=tuple(errors)) from last_error


async def async_retry_call[T](
    func: Callable[[], Awaitable[T]],
    *,
    attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: float = 0.0,
    retry_exceptions: tuple[type[BaseException], ...] = (Exception,),
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    max_retry_after: float | None = DEFAULT_RETRY_AFTER_MAX,
) -> T:
    """Call an async function using retry with exponential backoff.

    Args:
        func: The async function to call.
        attempts: Maximum number of attempts.
        base_delay: Base delay between attempts.
        max_delay: Maximum delay between attempts.
        jitter: Maximum jitter to add.
        retry_exceptions: Tuple of exceptions to catch and retry.
        sleep: Async function to use for sleeping.
        max_retry_after: Longest ``retry_after`` (seconds) the error may ask
            for; a longer one fails at once with a :class:`RetryError`.
            ``None`` waits for any value.

    Returns:
        T: The return value of the function.

    Raises:
        ValueError: If attempts is less than 1.
        RetryError: If all attempts fail.
    """
    if attempts < 1:
        raise ValueError("attempts must be >= 1")

    last_error: BaseException | None = None
    errors: list[BaseException] = []
    for attempt in range(1, attempts + 1):
        try:
            return await func()
        except retry_exceptions as exc:
            last_error = exc
            errors.append(exc)
            if attempt == attempts:
                break
            retry_after = getattr(exc, "retry_after", None)
            if retry_after is not None and retry_after > 0:
                _check_retry_after(retry_after, max_retry_after, attempt, exc)
                delay = float(retry_after)
            else:
                delay = exponential_delay(
                    attempt,
                    base_delay=base_delay,
                    max_delay=max_delay,
                    jitter=jitter,
                )
            await sleep(delay)

    message = f"Async operation failed after {attempts} attempt(s)"
    raise RetryError(message, attempts=attempts, errors=tuple(errors)) from last_error


def with_retry(
    *,
    attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: float = 0.0,
    retry_exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> Callable[[Callable[P, T]], Callable[P, T]]:
    """Decorate a function with retry behavior.

    Args:
        attempts: Maximum number of attempts.
        base_delay: Base delay between attempts.
        max_delay: Maximum delay between attempts.
        jitter: Maximum jitter to add.
        retry_exceptions: Tuple of exceptions to catch and retry.

    Returns:
        Callable[[Callable[P, T]], Callable[P, T]]: The decorator function.
    """

    def decorator(func: Callable[P, T]) -> Callable[P, T]:
        @wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            return retry_call(
                lambda: func(*args, **kwargs),
                attempts=attempts,
                base_delay=base_delay,
                max_delay=max_delay,
                jitter=jitter,
                retry_exceptions=retry_exceptions,
            )

        return wrapper

    return decorator


def with_async_retry(
    *,
    attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: float = 0.0,
    retry_exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]:
    """Decorate an async function with retry behavior.

    Args:
        attempts: Maximum number of attempts.
        base_delay: Base delay between attempts.
        max_delay: Maximum delay between attempts.
        jitter: Maximum jitter to add.
        retry_exceptions: Tuple of exceptions to catch and retry.

    Returns:
        Callable[[Callable[P, Awaitable[T]]], Callable[P, Awaitable[T]]]: The decorator.
    """

    def decorator(func: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
        @wraps(func)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            return await async_retry_call(
                lambda: func(*args, **kwargs),
                attempts=attempts,
                base_delay=base_delay,
                max_delay=max_delay,
                jitter=jitter,
                retry_exceptions=retry_exceptions,
            )

        return wrapper

    return decorator
