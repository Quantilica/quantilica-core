"""Arquivo temporário e manifesto (sidecar) dos downloads."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import email.utils
import json
import logging
import os
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import httpx2

from .dates import isoformat_utc
from .files import ensure_parent, remove_stale_atomic_temps
from .manifests import (
    DownloadManifest,
    ModifiedSource,
    SourceMetadata,
    enrich_sidecar_source_meta,
    has_source_metadata,
    manifest_sidecar_path,
    parse_remote_datetime,
    write_manifest_sidecar,
)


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
