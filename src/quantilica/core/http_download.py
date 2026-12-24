"""Etapas do download com manifesto de :class:`~quantilica.core.http.HttpClient`.

Implementa :meth:`quantilica.core.http.HttpClient.download_with_manifest` (o
contrato está no docstring dele). O método público só reúne os argumentos num
:class:`DownloadParams` e chama :func:`run_download`. Depende de
:mod:`quantilica.core.http`, que só importa este módulo dentro do método.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .exceptions import DeadlineExceededError, FetchError, StorageError
from .files import DEFAULT_MIN_FREE_MARGIN, check_free_space, check_payload
from .http import (
    DEFAULT_RETRY_EXCEPTIONS,
    RETRY_STATUS_CODES,
    HttpClient,
    HttpStatusError,
    IncompleteDownloadError,
    ProgressCallback,
    _enrich_sidecar_from_head,
    _enrich_sidecar_from_outcome,
    _find_existing_by_sha256,
    _head_fresh,
    _if_range_validator,
    _implied_total,
    _is_incomplete,
    _mark_verified,
    _mark_verified_sibling_for_url,
    _open_atomic_temp,
    _requested_url,
    _resume_mismatch,
    _source_meta_from_outcome,
    _sync_mtime_from_last_modified,
    _write_manifest,
)
from .logging import log_step
from .retry import RetryError, exponential_delay
from .storage import ExpectedFormat, validate_payload_signature

__all__ = ["DownloadParams", "run_download"]


@dataclass(frozen=True)
class DownloadParams:
    """Os argumentos de ``download_with_manifest``, congelados e na mesma ordem."""

    url: str
    target: Path
    source_id: str
    dataset_id: str
    producer: str
    params: Mapping[str, Any] | None
    headers: Mapping[str, str] | None
    force: bool
    check_size: bool
    progress: ProgressCallback | None
    chunk_size: int
    max_bytes: int | None
    expect_header: Callable[[bytes], bool] | None
    allow_header_only: bool
    expected_format: ExpectedFormat | None
    deduplicate_by_sha256: bool
    source_modified: dt.datetime | None
    modified_source: str | None
    expected_size: int | None


def run_download(  # noqa: C901, PLR0912, PLR0915
    client: HttpClient, p: DownloadParams
) -> Path:
    """Baixa ``p.url`` para ``p.target`` com verificação, deduplicação e manifesto."""
    self = client
    url, target = p.url, p.target
    params, headers, progress = p.params, p.headers, p.progress
    chunk_size, max_bytes, expected_size = p.chunk_size, p.max_bytes, p.expected_size
    policy = self._policy_for(url)
    start_monotonic = time.monotonic()
    with log_step(
        self.logger,
        "download-with-manifest",
        url=url,
        target=target.name,
        expected_exceptions=(HttpStatusError,),
    ):
        fresh = _skip_if_fresh(client, p)
        if fresh is not None:
            return fresh

        outcome: dict[str, Any] = {}

        # Stream with resume: a partial temp file survives across
        # attempts and the next attempt sends ``Range`` so flaky
        # hosts don't force a restart from zero on every reset.
        fd, temp_path = _open_atomic_temp(target)
        os.close(fd)
        downloaded = 0
        digest = hashlib.sha256()
        last_error: BaseException | None = None
        succeeded = False
        failures = 0
        resumes = 0
        total = 0
        size_verified = False
        # ETag / Last-Modified of the response that began the partial file.
        # Every resume carries them as ``If-Range`` (and a 206 whose own
        # validators differ is discarded); without any, the transfer starts
        # over: a file replaced meanwhile is never glued to the old bytes.
        partial_etag: str | None = None
        partial_lm: str | None = None
        partial_validator: str | None = None
        partial_total: int | None = None
        try:
            while True:
                start_downloaded = downloaded
                restarted = False
                req_headers = dict(headers or {})
                if downloaded:
                    req_headers["Range"] = f"bytes={downloaded}-"
                    if partial_validator is not None:
                        req_headers["If-Range"] = partial_validator
                if progress is not None:
                    progress(downloaded, downloaded)
                try:
                    with self.stream(
                        "GET", url, params=params, headers=req_headers
                    ) as response:
                        if downloaded and response.status_code == 200:
                            # Server ignored Range — restart from zero.
                            self.logger.debug(
                                f"Range ignored for {target.name}; restarting"
                            )
                            downloaded = 0
                            restarted = True
                            digest = hashlib.sha256()
                        resumed = downloaded > 0
                        if resumed and response.status_code == 206:
                            bad_resume = _resume_mismatch(
                                response.headers,
                                offset=downloaded,
                                etag=partial_etag,
                                last_modified=partial_lm,
                                total=partial_total,
                            )
                            if bad_resume is not None:
                                changed = IncompleteDownloadError(
                                    f"Cannot resume {target.name}: "
                                    f"{bad_resume}; discarding the partial file"
                                )
                                changed.source = "changed"
                                raise changed
                        expected_len = int(
                            response.headers.get("Content-Length", 0) or 0
                        )
                        total = downloaded + expected_len
                        implied = _implied_total(response.headers, expected_size)
                        size_verified = expected_len > 0 or implied is not None
                        needed_bytes = (
                            (total - downloaded)
                            if expected_len > 0
                            else (
                                max_bytes
                                if max_bytes is not None
                                else DEFAULT_MIN_FREE_MARGIN
                            )
                        )
                        if not check_free_space(target, required_bytes=needed_bytes):
                            req_mb = needed_bytes / (1024 * 1024)
                            raise StorageError(
                                f"Insufficient disk space to download "
                                f"{target.name} to {target.parent} "
                                f"(required: {req_mb:.1f} MB)"
                            )

                        # A 206 that does not repeat the validators leaves the
                        # ones of the response that began the file.
                        outcome["etag"] = response.headers.get("ETag") or (
                            partial_etag if resumed else None
                        )
                        outcome["last_modified"] = response.headers.get(
                            "Last-Modified"
                        ) or (partial_lm if resumed else None)
                        outcome["final_url"] = str(response.url)
                        outcome["content_type"] = response.headers.get("Content-Type")
                        outcome["content_length"] = total if expected_len > 0 else None
                        outcome["date"] = response.headers.get("Date")

                        mode = "ab" if downloaded else "wb"
                        if mode == "ab" and (
                            not temp_path.exists()
                            or temp_path.stat().st_size != downloaded
                        ):
                            # Partial file vanished or changed underneath
                            # us — restart cleanly instead of corrupting.
                            mode = "wb"
                            downloaded = 0
                            restarted = True
                            digest = hashlib.sha256()
                        if mode == "wb":
                            partial_etag = response.headers.get("ETag")
                            partial_lm = response.headers.get("Last-Modified")
                            # The size the file is known to have: its
                            # Content-Length or, failing that, the one its
                            # own sized ETag states.
                            partial_total = (
                                expected_len
                                if expected_len > 0
                                else (
                                    implied[0]
                                    if implied is not None and implied[1] == "etag"
                                    else None
                                )
                            )
                            partial_validator = _if_range_validator(response.headers)
                        try:
                            with open(temp_path, mode) as stream:
                                for chunk in response.iter_bytes(chunk_size=chunk_size):
                                    if not chunk:
                                        continue
                                    stream.write(chunk)
                                    digest.update(chunk)
                                    downloaded += len(chunk)
                                    if max_bytes is not None and downloaded > max_bytes:
                                        raise StorageError(
                                            f"Download of {target.name} exceeded "
                                            f"max_bytes limit ({max_bytes} bytes)"
                                        )
                                    if (
                                        policy is not None
                                        and policy.deadline is not None
                                    ):
                                        if (
                                            time.monotonic() - start_monotonic
                                        ) > policy.deadline:
                                            msg = (
                                                f"Download deadline of "
                                                f"{policy.deadline}s exceeded "
                                                f"for {url}"
                                            )
                                            raise DeadlineExceededError(msg)
                                    if progress is not None:
                                        progress(downloaded, total)
                                stream.flush()
                                os.fsync(stream.fileno())

                            if expected_len > 0 and downloaded != total:
                                raise StorageError(
                                    f"Incomplete download for {target.name}: "
                                    f"received {downloaded} bytes, expected {total}"
                                )
                            if implied is not None and _is_incomplete(
                                implied, downloaded, self.logger
                            ):
                                incomplete = IncompleteDownloadError(
                                    f"Incomplete download for {target.name}: "
                                    f"received {downloaded} bytes, "
                                    f"{implied[1]} implies {implied[0]}"
                                )
                                incomplete.source = implied[1]
                                raise incomplete
                            if implied is not None and downloaded != implied[0]:
                                # Accepted only because a heuristic (ETag or
                                # catalog) was smaller than the body: the size
                                # check proves nothing, keep the final-newline
                                # guard.
                                size_verified = False
                        except OSError as exc:
                            raise StorageError(
                                f"Could not stream download to {target}"
                            ) from exc
                except HttpStatusError as exc:
                    if exc.status_code == 416 and downloaded:
                        # Offset beyond EOF (remote shrank?) — restart.
                        self.logger.debug(
                            f"Range unsatisfiable for {target.name}; restarting"
                        )
                        downloaded = 0
                        digest = hashlib.sha256()
                        if not isinstance(last_error, IncompleteDownloadError):
                            # Keep the more telling error (received x expected).
                            last_error = exc
                        failures += 1
                        if failures >= self.attempts:
                            break
                        continue
                    if exc.status_code not in RETRY_STATUS_CODES:
                        raise
                    last_error = exc
                except (*DEFAULT_RETRY_EXCEPTIONS, IncompleteDownloadError) as exc:
                    last_error = exc
                    if (
                        isinstance(exc, IncompleteDownloadError)
                        and exc.source == "changed"
                    ):
                        downloaded = 0
                        restarted = True
                        digest = hashlib.sha256()
                else:
                    succeeded = True
                    break
                if downloaded and partial_validator is None and not restarted:
                    # Nothing proves the next bytes belong to the same file:
                    # start over rather than gluing two versions.
                    self.logger.debug(
                        f"No validator to resume {target.name}; restarting"
                    )
                    downloaded = 0
                    restarted = True
                    digest = hashlib.sha256()
                if downloaded > start_downloaded and not restarted:
                    # Progress made (and the server honored ``Range``
                    # when one was sent): this failure does not consume
                    # the normal attempt budget, only ``max_resumes``.
                    resumes += 1
                    if resumes > self.max_resumes:
                        raise RetryError(
                            f"Operation exceeded {self.max_resumes} resume(s) "
                            f"({downloaded} bytes downloaded)",
                            attempts=failures + resumes,
                        ) from last_error
                    self.logger.info(
                        f"Resuming {target.name} after interruption: "
                        f"{downloaded}/{total} bytes "
                        f"(resume {resumes}/{self.max_resumes})"
                    )
                    time.sleep(self.retry_base_delay)
                    continue
                failures += 1
                if failures >= self.attempts:
                    break
                time.sleep(
                    exponential_delay(failures, base_delay=self.retry_base_delay)
                )
            if not succeeded:
                if isinstance(last_error, IncompleteDownloadError):
                    raise last_error
                raise RetryError(
                    f"Operation failed after {self.attempts} attempt(s)",
                    attempts=self.attempts,
                ) from last_error
            outcome["sha256"] = digest.hexdigest()
            outcome["size_bytes"] = downloaded
            _verify_payload(p, temp_path, size_verified=size_verified)
            kept = _keep_identical_version(client, p, temp_path, outcome)
            if kept is not None:
                return kept
            temp_path.replace(target)
        finally:
            if temp_path.exists():
                with contextlib.suppress(OSError):
                    temp_path.unlink()

        _publish(p, outcome)
        return target


def _skip_if_fresh(client: HttpClient, p: DownloadParams) -> Path | None:
    """O alvo, se o arquivo (ou só o sidecar) já está atualizado; senão ``None``.

    Um HEAD que falha não impede o download (devolve ``None``). Com ``force`` o
    HEAD é feito mesmo assim, mas o veredito é ignorado. Quando pula, enriquece o
    sidecar com o que o HEAD ensinou.
    """
    target = p.target
    try:
        head = client.head_or_get(p.url, params=p.params, headers=p.headers)
    except FetchError as exc:
        client.logger.debug(
            f"Could not check freshness for {target.name} ({exc}); will (re)download"
        )
        return None
    if p.force:
        return None
    up_to_date, ephemeral = _head_fresh(
        head, target, check_size=p.check_size, expected_size=p.expected_size
    )
    if not up_to_date:
        return None
    if ephemeral:
        client.logger.debug(
            f"File (ephemeral) is up to date via manifest: {target.name}"
        )
    else:
        client.logger.debug(f"File is up to date: {target.name}")
    _enrich_sidecar_from_head(
        target,
        head,
        ephemeral=ephemeral,
        requested_url=_requested_url(p.url, p.params),
        source_modified=p.source_modified,
        modified_source=p.modified_source,
        logger=client.logger,
    )
    return target


def _verify_payload(p: DownloadParams, temp_path: Path, *, size_verified: bool) -> None:
    """Confere o conteúdo do temporário antes de promovê-lo (levanta se não presta)."""
    check_payload(
        temp_path,
        p.target.name,
        expect_header=p.expect_header,
        allow_header_only=p.allow_header_only,
        require_final_newline=not size_verified,
    )
    if p.expected_format is not None:
        validate_payload_signature(temp_path, p.expected_format)


def _keep_identical_version(
    client: HttpClient,
    p: DownloadParams,
    temp_path: Path,
    outcome: Mapping[str, Any],
) -> Path | None:
    """Deduplicação por sha256: a versão vigente com o mesmo conteúdo, ou ``None``.

    Com ``deduplicate_by_sha256``, procura na pasta uma versão do mesmo arquivo
    lógico com o mesmo sha256. Achando, descarta o temporário, ajusta o mtime da
    versão mantida, completa o sidecar dela e registra a confirmação
    (``verified_at``) nela e no irmão que descreve o endereço final.
    """
    if not p.deduplicate_by_sha256:
        return None
    existing = _find_existing_by_sha256(p.target, outcome["sha256"], client.logger)
    if existing is None:
        return None
    client.logger.debug(
        f"CAS-by-SHA256 deduplication: returning existing "
        f"{existing.name} instead of creating new {p.target.name}"
    )
    # Clean up temp file
    with contextlib.suppress(OSError):
        temp_path.unlink()
    # Sync mtime and return existing (already has manifest)
    _sync_mtime_from_last_modified(existing, outcome.get("last_modified"))
    _enrich_sidecar_from_outcome(
        existing,
        outcome,
        requested_url=_requested_url(p.url, p.params),
        source_modified=p.source_modified,
        modified_source=p.modified_source,
        logger=client.logger,
    )
    _mark_verified(existing, client.logger)
    _mark_verified_sibling_for_url(
        existing,
        outcome["sha256"],
        outcome.get("final_url", p.url),
        client.logger,
    )
    return existing


def _publish(p: DownloadParams, outcome: Mapping[str, Any]) -> None:
    """Depois da promoção: mtime pelo ``Last-Modified`` e o sidecar do download."""
    target = p.target
    _sync_mtime_from_last_modified(target, outcome.get("last_modified"))
    # ``head`` may be unbound when the freshness check failed with
    # a FetchError (e.g. HEAD 404/5xx) — always read headers captured
    # from the successful GET stream in ``outcome`` instead.
    _write_manifest(
        target,
        source_id=p.source_id,
        dataset_id=p.dataset_id,
        url=outcome.get("final_url", p.url),
        sha256=outcome["sha256"],
        size_bytes=outcome["size_bytes"],
        producer=p.producer,
        source_meta=_source_meta_from_outcome(
            outcome,
            requested_url=_requested_url(p.url, p.params),
            source_modified=p.source_modified,
            modified_source=p.modified_source,
        ),
    )
