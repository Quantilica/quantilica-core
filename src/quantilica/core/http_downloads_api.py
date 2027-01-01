"""Métodos públicos de download do ``HttpClient``."""

from __future__ import annotations

import datetime as dt
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .files import write_bytes_atomic
from .http_base import DEFAULT_STREAM_CHUNK_SIZE, ProgressCallback
from .storage import ExpectedFormat


class _HttpDownloads:
    """Downloads para arquivo do cliente."""

    # Só para o verificador de tipos: o estado e os métodos vêm de ``HttpClient``.
    if TYPE_CHECKING:
        get_bytes: Callable[..., bytes]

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
            self,  # pyright: ignore[reportArgumentType]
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
