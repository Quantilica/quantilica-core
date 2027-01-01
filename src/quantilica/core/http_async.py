"""Cliente HTTP assíncrono."""

from __future__ import annotations

import contextlib
import datetime as dt
import email.utils
import logging
import time
import warnings
from collections.abc import AsyncGenerator, Mapping
from pathlib import Path
from typing import Any

import httpx2

from .exceptions import FetchError
from .files import write_bytes_atomic
from .http_base import (
    BROWSER_HEADERS,
    DEFAULT_LIMITS,
    DEFAULT_MAX_RESUMES,
    DEFAULT_RETRY_EXCEPTIONS,
    DEFAULT_STREAM_CHUNK_SIZE,
    DEFAULT_TIMEOUT,
    DEFAULT_USER_AGENT,
    RETRY_STATUS_CODES,
    HttpStatusError,
    ProgressCallback,
    RetryableHttpStatusError,
    VerifyOption,
)
from .http_policy import HostPolicy, _parse_retry_after
from .logging import bind_context, get_logger
from .retry import DEFAULT_RETRY_AFTER_MAX, async_retry_call
from .storage import ExpectedFormat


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
        self.logger = logger or get_logger("quantilica.core.http")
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

        .. warning::
           Deprecated, removed in the next MAJOR. Use
           :meth:`HttpClient.download_with_manifest` (from async code, through
           :func:`asyncio.to_thread`), which also documents the parameters and
           the retry budget accepted here.

        Returns:
            Path: The path to the downloaded file.
        """
        warnings.warn(
            "AsyncHttpClient.download_with_manifest está obsoleto e sai na próxima "
            "versão MAJOR; use HttpClient.download_with_manifest "
            "(em código assíncrono, via asyncio.to_thread)",
            DeprecationWarning,
            stacklevel=2,
        )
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
