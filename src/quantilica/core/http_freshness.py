"""Comparação de frescor entre o remoto e o arquivo ou manifesto local."""

from __future__ import annotations

import contextlib
import datetime as dt
import email.utils
from collections.abc import Mapping
from pathlib import Path

import httpx2

from .http_base import _is_content_encoded
from .manifests import (
    DownloadManifest,
    etag_implied_size,
    manifest_matches_remote,
    manifest_sidecar_path,
    parse_remote_datetime,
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
