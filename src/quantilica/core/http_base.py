"""Constantes, exceções e helpers de protocolo, sem dependência do cliente."""

from __future__ import annotations

import logging
import os
import re
import ssl
from collections.abc import Callable, Mapping
from pathlib import Path
from urllib.parse import urlsplit

import httpx2

from .exceptions import FetchError, StorageError
from .manifests import etag_implied_size

_DEFAULT_MAX_REDIRECTS = 20
"""``httpx2``'s own limit, kept for hosts without a :class:`HostPolicy`."""

ProgressCallback = Callable[[int, int], None]
"""Callback invoked as ``(downloaded_bytes, total_bytes)`` during a stream.

``total_bytes`` is ``0`` when the remote does not advertise ``Content-Length``.
"""

DEFAULT_STREAM_CHUNK_SIZE = 64 * 1024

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


def _html_where_data_expected(response: httpx2.Response, url: str) -> bool:
    """A ``text/html`` answer for a URL that does not look like a page."""
    content_type = response.headers.get("Content-Type") or ""
    return "html" in content_type.lower() and not _expects_html(url)
