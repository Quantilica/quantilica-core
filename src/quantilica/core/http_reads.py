"""Leituras ``GET``/``HEAD`` do ``HttpClient``."""

from __future__ import annotations

import datetime as dt
import email.utils
import logging
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any

import httpx2

from .exceptions import FetchError
from .http_base import (
    DEFAULT_RETRY_EXCEPTIONS,
    DEFAULT_STREAM_CHUNK_SIZE,
    HttpStatusError,
    ProgressCallback,
    VerifyOption,
)
from .http_policy import _LogicalCall
from .retry import retry_call


class _HttpReads:
    """Atalhos de leitura (``GET``/``HEAD``) do cliente."""

    # Só para o verificador de tipos: o estado e os métodos vêm de ``HttpClient``.
    if TYPE_CHECKING:
        timeout: float
        headers: dict[str, str]
        follow_redirects: bool
        attempts: int
        retry_base_delay: float
        retry_after_max: float | None
        verify: VerifyOption
        transport: httpx2.BaseTransport | None
        cookies: httpx2.Cookies
        logger: logging.Logger
        _clock: Callable[[], float]
        _sleep: Callable[[float], None]
        request: Callable[..., httpx2.Response]
        stream: Callable[..., AbstractContextManager[httpx2.Response]]
        _host_slot: Callable[..., AbstractContextManager[None]]
        _note_response: Callable[..., float | None]
        _redirect_limit: Callable[[str], int]
        _acquire_rate_limits: Callable[[str], int | None]
        _settle_probe: Callable[[str, int | None], None]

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
