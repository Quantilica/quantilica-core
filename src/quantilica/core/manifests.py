"""Provenance manifests for downloaded and generated data artifacts."""

from __future__ import annotations

import contextlib
import datetime as dt
import email.utils
import json
import logging
import os
import re
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, fields, replace
from enum import StrEnum
from pathlib import Path
from typing import Any

from .dates import isoformat_utc
from .files import sha256_bytes, sha256_file, write_text_atomic

# Current DownloadManifest schema version. Readers treat a missing
# ``manifest_version`` field as version 1.
MANIFEST_VERSION = 2

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ContentFingerprint:
    """Structural fingerprint of a downloaded artifact's content.

    Goes beyond the byte-level ``sha256`` to describe the shape of the
    data, so a structural change can be detected without a full diff.
    """

    content_type: str | None = None
    schema_hash: str | None = None
    row_count: int | None = None
    column_count: int | None = None
    # Smallest and largest period covered, e.g. ["2020-01", "2025-04"].
    temporal_extent: list[str] | None = None
    geographic_extent: list[str] | None = None


class ModifiedSource(StrEnum):
    """Where ``SourceMetadata.last_modified`` came from (its provenance).

    The field is stored as a plain string, so a value outside this set (from a
    newer writer) is read back untouched.
    """

    HEADER = "header"
    """HTTP ``Last-Modified`` response header."""
    MDTM = "mdtm"
    """FTP ``MDTM`` reply (RFC 3659, UTC, second precision)."""
    LIST = "list"
    """FTP ``LIST`` line: minute or day precision, the server's wall clock with
    an unknown timezone (recorded as if it were UTC)."""
    API = "api"
    """A date the source's API or metadata endpoint reports for the resource."""
    CATALOGO = "catalogo"
    """A date taken from the source's catalog (e.g. a dataset index)."""
    NOME = "nome"
    """A date carried by the file name (e.g. an ``@YYYYMMDD`` stamp)."""
    COLETA = "coleta"
    """The source reports nothing: the collection time stands in for it."""


@dataclass(frozen=True)
class SourceMetadata:
    """Metadata reported by the upstream source about the resource.

    Every field is optional; ``None`` means "not known / not reported".
    ``last_modified`` and ``server_date`` are ISO 8601 UTC strings
    (``2026-12-06T09:30:00Z``). Sidecars written by older versions may hold
    an HTTP-date (RFC 1123) in ``last_modified``; readers accept both, see
    :func:`~quantilica.core.manifests.parse_remote_datetime`.
    """

    etag: str | None = None
    # When the source says the content last changed (see ``modified_source``).
    last_modified: str | None = None
    published_at: str | None = None
    # Expected update cadence: daily, weekly, monthly, quarterly, yearly...
    expected_cadence: str | None = None
    # ``Content-Type`` reported by the server (HTTP).
    content_type: str | None = None
    # Size in bytes as the server reported it (``Content-Length`` / FTP ``SIZE``).
    content_length: int | None = None
    # The URL the caller asked for; ``DownloadManifest.url`` is the final one
    # (after redirects).
    requested_url: str | None = None
    # The server's own clock at response time (HTTP ``Date`` header).
    server_date: str | None = None
    # Provenance of ``last_modified``: a :class:`ModifiedSource` value. With
    # ``last_modified`` empty it states why there is no date (e.g. ``coleta``).
    modified_source: str | None = None

    @property
    def last_modified_at(self) -> dt.datetime | None:
        """``last_modified`` as an aware UTC datetime (``None`` if unknown)."""
        return parse_remote_datetime(self.last_modified)


def source_metadata_from_dict(raw: Any) -> SourceMetadata | None:
    """Rebuild a :class:`SourceMetadata` from its JSON object, leniently.

    Unknown keys are ignored and malformed values become ``None``, so a
    sidecar from an older or newer writer always loads. Returns ``None`` when
    ``raw`` is not an object.
    """
    if not isinstance(raw, dict):
        return None
    values: dict[str, Any] = {}
    for spec in fields(SourceMetadata):
        value = raw.get(spec.name)
        if value is None:
            continue
        if spec.name == "content_length":
            try:
                value = int(value)
            except (TypeError, ValueError):
                continue
        elif not isinstance(value, str):
            continue
        values[spec.name] = value
    return SourceMetadata(**values)


def has_source_metadata(source_meta: SourceMetadata | None) -> bool:
    """Whether ``source_meta`` carries at least one known field."""
    return source_meta is not None and any(
        getattr(source_meta, spec.name) is not None for spec in fields(SourceMetadata)
    )


@dataclass(frozen=True)
class Lineage:
    """Provenance links from this artifact to the inputs it derives from."""

    # SHA-256 digests of the input artifacts (e.g. transform inputs).
    derived_from: list[str] = field(default_factory=list)
    pipeline_id: str | None = None


@dataclass(frozen=True)
class QualitySignals:
    """Data quality signals computed during ingestion."""

    validation_status: str | None = None
    null_ratio: float | None = None
    # Difference from the previous version: rows added/removed, cells changed.
    diff_from_previous: dict[str, Any] | None = None


@dataclass(frozen=True)
class ExecutionInfo:
    """Execution and environment details supporting reproducibility."""

    duration_ms: int | None = None
    retry_count: int | None = None
    environment: dict[str, Any] | None = None
    data_license: str | None = None


@dataclass(frozen=True)
class DownloadManifest:
    """Provenance for a downloaded resource.

    The optional ``fingerprint``, ``source_meta``, ``lineage``, ``quality``
    and ``execution`` groups are usually populated after the base manifest is
    built (e.g. once the data is parsed or validated). Since the manifest is
    frozen, enrich it with :func:`dataclasses.replace`::

        manifest = replace(manifest, quality=QualitySignals(...))
    """

    source_id: str
    dataset_id: str
    url: str
    fetched_at: str
    sha256: str
    size_bytes: int
    resource_id: str | None = None
    path: str | None = None
    producer: str | None = None
    producer_version: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)
    manifest_version: int = MANIFEST_VERSION
    fingerprint: ContentFingerprint | None = None
    source_meta: SourceMetadata | None = None
    lineage: Lineage | None = None
    quality: QualitySignals | None = None
    execution: ExecutionInfo | None = None
    content_sha256: str | None = None
    normalizer: str | None = None

    @classmethod
    def from_content(
        cls,
        *,
        source_id: str,
        dataset_id: str,
        url: str,
        content: bytes,
        resource_id: str | None = None,
        path: str | None = None,
        producer: str | None = None,
        producer_version: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DownloadManifest:
        """Build a download manifest from bytes.

        Args:
            source_id: Source ID.
            dataset_id: Dataset ID.
            url: Original URL.
            content: Content bytes.
            resource_id: Resource ID.
            path: Original file path.
            producer: Producer name.
            producer_version: Producer version.
            metadata: Extra metadata.

        Returns:
            DownloadManifest: The created manifest.
        """
        return cls(
            source_id=source_id,
            dataset_id=dataset_id,
            resource_id=resource_id,
            url=url,
            path=path,
            fetched_at=isoformat_utc(),
            sha256=sha256_bytes(content),
            size_bytes=len(content),
            producer=producer,
            producer_version=producer_version,
            metadata=dict(metadata or {}),
        )

    @classmethod
    def from_digest(
        cls,
        *,
        source_id: str,
        dataset_id: str,
        url: str,
        sha256: str,
        size_bytes: int,
        resource_id: str | None = None,
        path: str | None = None,
        producer: str | None = None,
        producer_version: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DownloadManifest:
        """Build a download manifest from a precomputed digest and size.

        Useful when the digest was computed incrementally during a streaming
        download, so the file does not need to be re-read.

        Args:
            source_id: Source ID.
            dataset_id: Dataset ID.
            url: Original URL.
            sha256: SHA-256 hex digest.
            size_bytes: Size in bytes.
            resource_id: Resource ID.
            path: Original file path.
            producer: Producer name.
            producer_version: Producer version.
            metadata: Extra metadata.

        Returns:
            DownloadManifest: The created manifest.
        """
        return cls(
            source_id=source_id,
            dataset_id=dataset_id,
            resource_id=resource_id,
            url=url,
            path=path,
            fetched_at=isoformat_utc(),
            sha256=sha256,
            size_bytes=size_bytes,
            producer=producer,
            producer_version=producer_version,
            metadata=dict(metadata or {}),
        )

    @classmethod
    def from_file(
        cls,
        *,
        source_id: str,
        dataset_id: str,
        url: str,
        file_path: str | Path,
        resource_id: str | None = None,
        path: str | None = None,
        producer: str | None = None,
        producer_version: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DownloadManifest:
        """Build a download manifest from a file.

        Args:
            source_id: Source ID.
            dataset_id: Dataset ID.
            url: Original URL.
            file_path: Path to the local file.
            resource_id: Resource ID.
            path: Original file path.
            producer: Producer name.
            producer_version: Producer version.
            metadata: Extra metadata.

        Returns:
            DownloadManifest: The created manifest.
        """
        target = Path(file_path)
        return cls(
            source_id=source_id,
            dataset_id=dataset_id,
            resource_id=resource_id,
            url=url,
            path=path or str(target),
            fetched_at=isoformat_utc(),
            sha256=sha256_file(target),
            size_bytes=target.stat().st_size,
            producer=producer,
            producer_version=producer_version,
            metadata=dict(metadata or {}),
        )

    @classmethod
    def read_json(cls, path: str | Path) -> DownloadManifest:
        """Rebuild a manifest from a JSON file written by :meth:`write_json`.

        Only the core provenance fields and ``source_meta`` (every field of
        :class:`SourceMetadata`) are restored; optional enrichment groups
        (``fingerprint``, ``lineage``...) are ignored on read. Sidecars
        written before a field existed load with that field ``None``.

        Raises:
            FileNotFoundError: If the manifest file does not exist.
            ValueError: If the JSON payload is not an object.
        """
        with open(path, encoding="utf-8") as stream:
            data = json.load(stream)
        if not isinstance(data, dict):
            raise ValueError(
                f"Manifest JSON must be an object, got {type(data).__name__}"
            )
        payload: dict[str, Any] = data
        source_meta = source_metadata_from_dict(payload.get("source_meta"))
        return cls(
            source_id=str(payload.get("source_id") or ""),
            dataset_id=str(payload.get("dataset_id") or ""),
            resource_id=payload.get("resource_id"),
            url=str(payload.get("url") or ""),
            fetched_at=str(payload.get("fetched_at") or ""),
            sha256=str(payload.get("sha256") or ""),
            size_bytes=int(payload.get("size_bytes") or 0),
            path=payload.get("path"),
            producer=payload.get("producer"),
            producer_version=payload.get("producer_version"),
            metadata=dict(payload.get("metadata") or {}),
            source_meta=source_meta,
            content_sha256=payload.get("content_sha256"),
            normalizer=payload.get("normalizer"),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return this manifest as a dictionary.

        Returns:
            dict[str, Any]: The manifest dict.
        """
        return asdict(self)

    def to_json(self, *, indent: int = 2) -> str:
        """Serialize this manifest as JSON.

        Args:
            indent: Indentation level.

        Returns:
            str: The JSON string.
        """
        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            indent=indent,
            sort_keys=True,
        )

    def write_json(self, path: str | Path) -> Path:
        """Write this manifest to a JSON file.

        Args:
            path: The path to write to.

        Returns:
            Path: The written file path.
        """
        return write_text_atomic(path, self.to_json())


MANIFEST_SIDECAR_SUFFIX = ".manifest.json"
"""Suffix appended to a target path to build its manifest sidecar name."""


def parse_remote_datetime(value: str | None) -> dt.datetime | None:
    """Parse an RFC 1123 or ISO-8601 date string into an aware datetime.

    Returns ``None`` for empty or unparseable input. A naive result is
    taken as UTC.
    """
    if not value:
        return None
    try:
        parsed = email.utils.parsedate_to_datetime(value)
    except (ValueError, TypeError):
        parsed = None
    if parsed is None:
        try:
            parsed = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.UTC)
    return parsed


# Strict ``"<mtime>-<size>"`` ETag with a fractional mtime
# (``"1793725707.93-55520058"``). Heuristic: any other shape is ignored, notably
# the hex ``"<size>-<mtime>"`` of Apache and ``"<mtime>-<size>"`` of nginx (both
# hexadecimal, no fractional part), which
# would read a timestamp as a size.
_ETAG_SIZE_RE = re.compile(r'^(W/)?"?\d+\.\d+-(\d+)"?$')


def etag_implied_size(etag: str | None) -> int | None:
    """Size in bytes carried by an ``ETag`` of the form ``"<mtime>-<size>"``.

    Heuristic: only that strict shape (``"1793725707.93-55520058"``, optionally
    weak) counts; opaque hashes and multi-part tokens answer ``None``, and so
    does a zero size.
    """
    match = _ETAG_SIZE_RE.match((etag or "").strip())
    if match and int(match.group(2)) > 0:
        return int(match.group(2))
    return None


def manifest_matches_remote(
    manifest: DownloadManifest,
    *,
    remote_size: int | None,
    remote_modified: dt.datetime | None,
    remote_etag: str | None = None,
    check_size: bool = True,
    expected_size: int | None = None,
) -> bool:
    """Tell whether the remote resource is unchanged since ``manifest`` was written.

    Protocol-agnostic freshness rule used when the raw file is gone and only
    its ``<file>.manifest.json`` sidecar survives (sidecar-only retention).
    Shared by the HTTP and FTP clients so both agree. Conservative: any
    missing piece of evidence answers ``False`` (the caller downloads).

    - A recorded download that is smaller than the size its own ``ETag``
      carries (``"<mtime>-<size>"``), or smaller than ``expected_size`` (the
      size the caller knows the remote has), was incomplete or is outdated:
      never a match, whatever the ``ETag`` or the dates say. A larger one is
      not held against it: the caller's size may be stale, and doing so would
      download the same bytes at every run.
    - A remote ``ETag`` equal to the recorded one is a strong match.
    - Otherwise the remote modification date is required, and it must not be
      newer than the recorded one (``source_meta.last_modified``, falling
      back to ``fetched_at`` for manifests that did not record it). With
      ``check_size`` the remote size must also be known and equal to
      ``size_bytes``.

    Args:
        manifest: The surviving sidecar manifest.
        remote_size: Size advertised by the remote, or ``None`` if unknown.
        remote_modified: Remote modification instant (aware), or ``None``.
        remote_etag: Remote ``ETag``, when the protocol has one.
        check_size: Whether the size must match (``remote_size`` known).
        expected_size: Size the caller knows the remote resource has (e.g. from
            a catalog), when the remote does not state it. A recorded
            ``size_bytes`` smaller than it is not a match.
    """
    source_meta = manifest.source_meta

    if expected_size is not None and expected_size > 0:
        if manifest.size_bytes < expected_size:
            return False
    if source_meta is not None:
        recorded_total = etag_implied_size(source_meta.etag)
        if recorded_total is not None and manifest.size_bytes < recorded_total:
            return False

    if (
        remote_etag
        and source_meta is not None
        and source_meta.etag
        and remote_etag == source_meta.etag
    ):
        return True

    if remote_modified is None:
        return False
    local_lm: dt.datetime | None = None
    if source_meta is not None and source_meta.last_modified:
        local_lm = parse_remote_datetime(source_meta.last_modified)
    if local_lm is None and manifest.fetched_at:
        local_lm = parse_remote_datetime(manifest.fetched_at)
    if local_lm is None:
        return False
    if remote_modified > local_lm:
        return False
    if check_size:
        return remote_size is not None and remote_size == manifest.size_bytes
    return True


def manifest_sidecar_path(target: str | Path) -> Path:
    """Return the sidecar path ``<target>.manifest.json`` for ``target``.

    Args:
        target: Path of the downloaded artifact.

    Returns:
        Path: The sidecar manifest path (e.g. ``data.bin.manifest.json``).
    """
    target_path = Path(target)
    return target_path.with_suffix(target_path.suffix + MANIFEST_SIDECAR_SUFFIX)


REHASH_ENV = "QUANTILICA_LAKE_REHASH"
"""Environment variable that disables :func:`trusted_sha256`'s sidecar shortcut."""

_SHA256_HEX = re.compile(r"[0-9a-f]{64}")
_MTIME_TOLERANCE_S = 2.0


def _rehash_forced() -> bool:
    value = os.environ.get(REHASH_ENV, "").strip().lower()
    return value not in ("", "0", "false", "no", "off")


def trusted_sha256(path: str | os.PathLike[str]) -> str:
    """Return the SHA-256 of ``path``, reading the file only when it must.

    The digest recorded in the sidecar ``<path>.manifest.json`` is returned
    without reading the file when the sidecar can be trusted: it is valid JSON
    with a 64-hex ``sha256``, its ``size_bytes`` equals the current size of the
    file, and the file was not modified after the sidecar was written
    (``mtime`` of the file at most 2 s newer than the sidecar's, for
    coarse-grained filesystems). Otherwise, or when ``QUANTILICA_LAKE_REHASH``
    is set to a true value (anything but empty, ``0``, ``false``, ``no`` or
    ``off``), the file is read and hashed with :func:`sha256_file`.

    The sidecar is looked up next to ``path`` itself, not next to its target
    when ``path`` is a symlink; the size and ``mtime`` of the file are those of
    the link target (``stat`` follows the link). This lets a view of symlinks
    carry its own sidecars while the bytes stay on a slow mount that must not be
    read on every run.

    **What the shortcut guarantees.** In practice, the check that protects is the
    size. The ``mtime`` rule only catches a file rewritten *after* its sidecar was
    made on the same machine; the ``mtime`` of a downloaded raw file is usually
    the server's ``Last-Modified``, almost always older than the sidecar, so a file
    replaced by different bytes of the same size (and an old ``mtime``) is not
    noticed. To detect swapped content of the same size, set
    ``QUANTILICA_LAKE_REHASH=1`` or run an audit that reads the files.

    Args:
        path: Path of the file.

    Returns:
        str: The lowercase SHA-256 hex digest.

    Raises:
        StorageError: If the digest is not trusted and the file cannot be read.
    """
    target = Path(path).expanduser()
    if not _rehash_forced():
        recorded = _sidecar_sha256(target)
        if recorded is not None:
            return recorded
    return sha256_file(target)


def _sidecar_sha256(target: Path) -> str | None:
    """The sidecar's sha256 for ``target`` if it passes the trust rules, else None."""
    sidecar = manifest_sidecar_path(target)
    try:
        payload = json.loads(sidecar.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            return None
        size = int(payload.get("size_bytes") or 0)
        sha = str(payload.get("sha256") or "").lower()
        stat, sidecar_stat = target.stat(), sidecar.stat()
    except (OSError, ValueError, TypeError):
        return None
    if not size or not _SHA256_HEX.fullmatch(sha):
        return None
    if size != stat.st_size:
        return None
    if stat.st_mtime > sidecar_stat.st_mtime + _MTIME_TOLERANCE_S:
        return None
    return sha


def write_manifest_sidecar(
    target: str | Path,
    manifest: DownloadManifest,
) -> Path:
    """Write a download manifest sidecar next to the target file.

    The sidecar is written atomically as ``<target>.manifest.json``
    (e.g. ``data.bin`` gets ``data.bin.manifest.json``).

    Args:
        target: Path of the downloaded artifact.
        manifest: The manifest describing the artifact.

    Returns:
        Path: The sidecar path that was written.
    """
    return manifest.write_json(manifest_sidecar_path(target))


def read_manifest_sidecar(target: str | Path) -> DownloadManifest | None:
    """Read the manifest sidecar of ``target``, tolerating absence or damage.

    Args:
        target: Path of the downloaded artifact.

    Returns:
        DownloadManifest | None: The manifest, or None when the sidecar does
            not exist or is invalid (a warning is logged in the latter case).
            A missing or zero ``size_bytes`` is filled from the size of
            ``target`` when it exists, else 0.
    """
    target_path = Path(target)
    sidecar = manifest_sidecar_path(target_path)
    if not sidecar.exists():
        return None
    try:
        manifest = DownloadManifest.read_json(sidecar)
    except (json.JSONDecodeError, ValueError, TypeError, OSError) as exc:
        logger.warning("Invalid manifest %s: %s", sidecar, exc)
        return None
    if not manifest.size_bytes:
        try:
            size_bytes = target_path.stat().st_size
        except OSError:
            size_bytes = 0
        manifest = replace(manifest, size_bytes=size_bytes)
    return manifest


@dataclass(frozen=True)
class DatasetManifest:
    """Generic manifest for a dataset snapshot."""

    source_id: str
    dataset_id: str
    generated_at: str
    resources: list[DownloadManifest] = field(default_factory=list)
    title: str | None = None
    description: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def create(
        cls,
        *,
        source_id: str,
        dataset_id: str,
        resources: list[DownloadManifest] | None = None,
        title: str | None = None,
        description: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> DatasetManifest:
        """Create a dataset manifest using the current UTC timestamp.

        Args:
            source_id: Source ID.
            dataset_id: Dataset ID.
            resources: List of download manifests.
            title: Dataset title.
            description: Dataset description.
            metadata: Extra metadata.

        Returns:
            DatasetManifest: The created dataset manifest.
        """
        return cls(
            source_id=source_id,
            dataset_id=dataset_id,
            generated_at=isoformat_utc(),
            resources=list(resources or []),
            title=title,
            description=description,
            metadata=dict(metadata or {}),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return this manifest as a dictionary.

        Returns:
            dict[str, Any]: The manifest dict.
        """
        payload = asdict(self)
        payload["resources"] = [resource.to_dict() for resource in self.resources]
        return payload

    def to_json(self, *, indent: int = 2) -> str:
        """Serialize this manifest as JSON.

        Args:
            indent: Indentation level.

        Returns:
            str: The JSON string.
        """
        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            indent=indent,
            sort_keys=True,
        )

    def write_json(self, path: str | Path) -> Path:
        """Write this manifest to a JSON file.

        Args:
            path: The path to write to.

        Returns:
            Path: The written file path.
        """
        return write_text_atomic(path, self.to_json())


@dataclass(frozen=True)
class RunManifest:
    """Manifest describing one ingestion or processing run."""

    run_id: str
    started_at: str
    finished_at: str | None = None
    status: str = "running"
    source_id: str | None = None
    dataset_id: str | None = None
    producer: str | None = None
    producer_version: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def start(
        cls,
        *,
        run_id: str,
        source_id: str | None = None,
        dataset_id: str | None = None,
        producer: str | None = None,
        producer_version: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> RunManifest:
        """Create a running manifest.

        Args:
            run_id: Run ID.
            source_id: Source ID.
            dataset_id: Dataset ID.
            producer: Producer name.
            producer_version: Producer version.
            metadata: Extra metadata.

        Returns:
            RunManifest: The created run manifest.
        """
        return cls(
            run_id=run_id,
            started_at=isoformat_utc(),
            source_id=source_id,
            dataset_id=dataset_id,
            producer=producer,
            producer_version=producer_version,
            metadata=dict(metadata or {}),
        )

    def finish(self, *, status: str = "success") -> RunManifest:
        """Return a finished copy of this run manifest.

        Args:
            status: The final status.

        Returns:
            RunManifest: A new manifest marked as finished.
        """
        return RunManifest(
            run_id=self.run_id,
            started_at=self.started_at,
            finished_at=isoformat_utc(),
            status=status,
            source_id=self.source_id,
            dataset_id=self.dataset_id,
            producer=self.producer,
            producer_version=self.producer_version,
            metadata=dict(self.metadata),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return this manifest as a dictionary.

        Returns:
            dict[str, Any]: The manifest dict.
        """
        return asdict(self)

    def to_json(self, *, indent: int = 2) -> str:
        """Serialize this manifest as JSON.

        Args:
            indent: Indentation level.

        Returns:
            str: The JSON string.
        """
        return json.dumps(
            self.to_dict(),
            ensure_ascii=False,
            indent=indent,
            sort_keys=True,
        )

    def write_json(self, path: str | Path) -> Path:
        """Write this manifest to a JSON file.

        Args:
            path: The path to write to.

        Returns:
            Path: The written file path.
        """
        return write_text_atomic(path, self.to_json())


ExecutionManifest = RunManifest
"""Alias kept for backwards compatibility with older imports."""


def read_sidecar_source_meta(target: str | Path) -> SourceMetadata | None:
    """Read just ``source_meta`` from ``<target>.manifest.json``.

    Returns ``None`` when the sidecar is missing, unreadable, not a JSON
    object, or has no ``source_meta``.
    """
    try:
        payload = json.loads(manifest_sidecar_path(target).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    return source_metadata_from_dict(payload.get("source_meta"))


def enrich_sidecar_source_meta(
    target: str | Path,
    source_meta: SourceMetadata,
) -> bool:
    """Fill the ``source_meta`` of an existing sidecar without touching the rest.

    Used when a download is skipped (the file is fresh, the content is
    already stored, ...) but the exchange taught something about the source.
    The sidecar's payload is edited as raw JSON, so every other key
    (``sha256``, ``size_bytes``, ``fetched_at``, ``lineage``...) and every
    unknown ``source_meta`` key stays exactly as it was; the file is rewritten
    atomically (temp file + rename) and only when something changed.

    **Only absent fields are filled; a recorded value is never overwritten**
    (an ``etag`` or ``last_modified`` already on file describes the bytes that
    are on disk, a newer one from the server might not). ``modified_source`` is
    filled only together with the date it describes: when the sidecar has no
    ``last_modified``, or its unlabelled ``last_modified`` is the very instant
    of the incoming one and the incoming label is ``header`` or ``mdtm`` (a
    lower-precision label such as ``list`` never relabels a recorded date).
    The one recorded label that yields is ``coleta`` ("there is no date, the
    collection time stands in"): when this call fills a ``last_modified`` that
    was absent, the incoming label replaces ``coleta`` (an incoming ``coleta``
    never does, and a ``coleta`` that stays without a date stays as it is).
    The sidecar's mtime and permissions are kept as they were.

    Args:
        target: Path of the artifact (the sidecar is ``<target>.manifest.json``).
        source_meta: What was learned. ``None`` fields are ignored.

    Returns:
        bool: ``True`` when the sidecar was rewritten; ``False`` when there
        was nothing to add or no usable sidecar (missing, corrupt, not an
        object).
    """
    sidecar = manifest_sidecar_path(target)
    try:
        payload = json.loads(sidecar.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(payload, dict):
        return False
    current = payload.get("source_meta")
    merged: dict[str, Any] = dict(current) if isinstance(current, dict) else {}
    changed = False
    # The date as it was before this call: a ``last_modified`` filled in this very
    # loop is the incoming one, and its label always applies.
    original_lm = merged.get("last_modified")

    for spec in fields(SourceMetadata):
        name = spec.name
        new_value = getattr(source_meta, name)
        if new_value is None:
            continue
        if merged.get(name) is not None:
            # ``coleta`` says "no date": a date that arrives now makes it stale.
            if not (
                name == "modified_source"
                and merged[name] == ModifiedSource.COLETA.value
                and original_lm is None
                and merged.get("last_modified") is not None
                and new_value != ModifiedSource.COLETA.value
            ):
                continue
        elif name == "modified_source" and not _modified_source_applies(
            original_lm, source_meta.last_modified, new_value
        ):
            continue
        merged[name] = new_value
        changed = True

    if not changed:
        return False
    payload["source_meta"] = merged
    try:
        original = sidecar.stat()
    except OSError:
        original = None
    write_text_atomic(
        sidecar,
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
    )
    if original is not None:
        # The sidecar's age is evidence ("the file is newer than its sidecar":
        # see ``trusted_sha256``); an enrichment is not a new capture, so the
        # mtime (and the permissions the atomic rewrite would reset) stay.
        with contextlib.suppress(OSError):
            os.utime(sidecar, ns=(original.st_atime_ns, original.st_mtime_ns))
        with contextlib.suppress(OSError):
            os.chmod(sidecar, original.st_mode & 0o7777)
    return True


VERIFIED_AT_KEY = "verified_at"
"""Sidecar key: when a download last confirmed the recorded content is current."""


def read_sidecar_verified_at(target: str | Path) -> dt.datetime | None:
    """Read the ``verified_at`` of ``<target>.manifest.json`` (aware, UTC).

    Returns ``None`` when the sidecar is missing, unreadable, not a JSON object,
    or has no valid ``verified_at``.
    """
    try:
        payload = json.loads(manifest_sidecar_path(target).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    raw = payload.get(VERIFIED_AT_KEY)
    return parse_remote_datetime(raw) if isinstance(raw, str) else None


_VERIFIED_AT_MAX_SKEW = dt.timedelta(days=1)


def mark_sidecar_verified(
    target: str | Path,
    *,
    verified_at: dt.datetime | None = None,
) -> bool:
    """Record in the sidecar that a download just confirmed the content is current.

    When a download brings the same bytes the sidecar already describes, no new
    version is created and nothing about the recorded capture changes
    (``fetched_at``, ``sha256``, ``size_bytes``, ``source_meta``...). Without a
    trace of that confirmation, whoever plans the next run (see
    ``workers.ingest.plan``) cannot tell "checked now" from "not checked for
    weeks" and downloads the same bytes again. This writes ``verified_at``
    (ISO 8601 UTC), the time of the last confirmation.

    The payload is edited as raw JSON (every other key, known or not, stays as
    it was), rewritten atomically, and the sidecar keeps its mtime and
    permissions (its age is evidence: see :func:`trusted_sha256`). The value only
    moves forward: an older ``verified_at`` never replaces a newer one, unless the
    recorded one is more than a day ahead of the clock (then it is invalid and is
    overwritten).

    Args:
        target: Path of the artifact (the sidecar is ``<target>.manifest.json``).
        verified_at: When the content was confirmed (default: now). Naive is UTC.

    Returns:
        bool: ``True`` when the sidecar was rewritten; ``False`` when there was
        no usable sidecar (missing, corrupt, not an object) or nothing to move.
    """
    sidecar = manifest_sidecar_path(target)
    try:
        payload = json.loads(sidecar.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(payload, dict):
        return False
    moment = verified_at or dt.datetime.now(dt.UTC)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.UTC)
    recorded = payload.get(VERIFIED_AT_KEY)
    recorded_dt = parse_remote_datetime(recorded) if isinstance(recorded, str) else None
    # Um valor gravado muito à frente do relógio (relógio adiantado numa rodada
    # anterior) é inválido: sobrescreve, senão o campo ficaria congelado.
    if (
        recorded_dt is not None
        and recorded_dt >= moment
        and recorded_dt - moment <= _VERIFIED_AT_MAX_SKEW
    ):
        return False
    payload[VERIFIED_AT_KEY] = isoformat_utc(moment)
    _rewrite_sidecar_keeping_stat(sidecar, payload)
    return True


def _rewrite_sidecar_keeping_stat(sidecar: Path, payload: dict[str, Any]) -> None:
    """Rewrite ``sidecar`` atomically with ``payload``, keeping mtime and mode.

    The sidecar's age is evidence (see :func:`trusted_sha256`) and its
    permissions are the owner's choice, so neither moves with the rewrite.
    """
    try:
        original = sidecar.stat()
    except OSError:
        original = None
    write_text_atomic(
        sidecar,
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True),
    )
    if original is not None:
        with contextlib.suppress(OSError):
            os.utime(sidecar, ns=(original.st_atime_ns, original.st_mtime_ns))
        with contextlib.suppress(OSError):
            os.chmod(sidecar, original.st_mode & 0o7777)


CONFIRMED_URLS_KEY = "confirmed_urls"
"""Sidecar key: other addresses that served the recorded content, with the time of
the last confirmation of each (``{url: ISO 8601 UTC}``)."""

MAX_CONFIRMED_URLS = 16
"""Cap of the ``confirmed_urls`` map: the most recently confirmed addresses stay."""


def read_sidecar_confirmed_urls(target: str | Path) -> dict[str, dt.datetime]:
    """Read the ``confirmed_urls`` of ``<target>.manifest.json`` (aware, UTC).

    Returns an empty dict when the sidecar is missing, unreadable, not a JSON
    object, or has no usable map. Entries with a non-string address or an
    unparseable time are left out.
    """
    try:
        payload = json.loads(manifest_sidecar_path(target).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return confirmed_urls_of(payload) if isinstance(payload, dict) else {}


def confirmed_urls_of(payload: Mapping[str, Any]) -> dict[str, dt.datetime]:
    """The usable ``confirmed_urls`` entries of a sidecar payload (aware, UTC)."""
    raw = payload.get(CONFIRMED_URLS_KEY)
    if not isinstance(raw, dict):
        return {}
    found: dict[str, dt.datetime] = {}
    for url, when in raw.items():
        moment = parse_remote_datetime(when) if isinstance(when, str) else None
        if isinstance(url, str) and url and moment is not None:
            found[url] = moment
    return found


def mark_sidecar_url_confirmed(
    target: str | Path,
    url: str,
    *,
    confirmed_at: dt.datetime | None = None,
) -> bool:
    """Record in the sidecar that ``url`` served the content it describes.

    A source may rename a file: the new address answers with bytes the sidecar
    already holds (found by the content hash), no version is created, and no
    sidecar of that file names the new address. The capture's own ``url`` and
    ``source_meta.requested_url`` are history (who captured what, from where)
    and stay as they are; this adds ``url`` to ``confirmed_urls``
    (``{url: ISO 8601 UTC}``, the time of the last confirmation through that
    address), so whoever plans the next run (see ``workers.ingest.plan``) can
    find the confirmation under the address it sees now instead of downloading
    the same bytes again.

    Nothing is written when the sidecar already describes ``url`` (in ``url`` or
    ``source_meta.requested_url``). Like :func:`mark_sidecar_verified`, the
    payload is edited as raw JSON, rewritten atomically, keeps its mtime and
    permissions, and a time only moves forward (one more than a day ahead of
    the clock is invalid and replaced). The map keeps at most
    :data:`MAX_CONFIRMED_URLS` addresses, the most recently confirmed. A
    ``confirmed_urls`` that is not an object is replaced.

    Args:
        target: Path of the artifact (the sidecar is ``<target>.manifest.json``).
        url: The address that served the content (the final one of the request).
        confirmed_at: When it was confirmed (default: now). Naive is UTC.

    Returns:
        bool: ``True`` when the sidecar was rewritten; ``False`` when there was
        no usable sidecar, it already describes ``url``, or there was nothing to
        move.
    """
    sidecar = manifest_sidecar_path(target)
    try:
        payload = json.loads(sidecar.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(payload, dict) or not url:
        return False
    source_meta = payload.get("source_meta")
    requested = (
        source_meta.get("requested_url") if isinstance(source_meta, dict) else None
    )
    if url in (payload.get("url"), requested):
        return False
    moment = confirmed_at or dt.datetime.now(dt.UTC)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.UTC)
    known = confirmed_urls_of(payload)
    recorded = known.get(url)
    if (
        recorded is not None
        and recorded >= moment
        and recorded - moment <= _VERIFIED_AT_MAX_SKEW
    ):
        return False
    known[url] = moment
    newest = sorted(known.items(), key=lambda kv: (kv[1], kv[0]), reverse=True)
    payload[CONFIRMED_URLS_KEY] = {
        key: isoformat_utc(value) for key, value in newest[:MAX_CONFIRMED_URLS]
    }
    _rewrite_sidecar_keeping_stat(sidecar, payload)
    return True


# Sources whose date a legacy (unlabelled) sidecar can be assumed to hold: it was
# written from a server header or an MDTM. A lower-precision source (``list``,
# ``nome``...) with the same instant must not relabel it.
_LEGACY_LABELS = frozenset({ModifiedSource.HEADER.value, ModifiedSource.MDTM.value})


def _modified_source_applies(
    recorded: Any, incoming_date: str | None, label: Any = None
) -> bool:
    """Whether a new ``modified_source`` describes the date on file."""
    if recorded is None:
        return True
    if incoming_date is None or label not in _LEGACY_LABELS:
        return False
    old = parse_remote_datetime(recorded) if isinstance(recorded, str) else None
    new = parse_remote_datetime(incoming_date)
    return old is not None and new is not None and old == new
