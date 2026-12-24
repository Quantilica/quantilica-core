"""Marcas que o download grava no sidecar ``<arquivo>.manifest.json``.

Leitura e escrita das chaves ``verified_at`` e ``confirmed_urls`` (o sidecar editado
como JSON cru, regravado de forma atômica) e o caminho do sidecar. Está num módulo
próprio para que :mod:`quantilica.core.manifests` fique abaixo do teto de tamanho;
os nomes públicos continuam importáveis de lá (``quantilica.core.manifests``).
"""

from __future__ import annotations

import contextlib
import datetime as dt
import email.utils
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .dates import isoformat_utc
from .files import write_text_atomic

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


def manifest_sidecar_path(target: str | Path) -> Path:
    """Return the sidecar path ``<target>.manifest.json`` for ``target``.

    Args:
        target: Path of the downloaded artifact.

    Returns:
        Path: The sidecar manifest path (e.g. ``data.bin.manifest.json``).
    """
    target_path = Path(target)
    return target_path.with_suffix(target_path.suffix + MANIFEST_SIDECAR_SUFFIX)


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


_UNDATED = dt.datetime.min.replace(tzinfo=dt.UTC)
"""Ranks a sidecar without a usable ``fetched_at`` below every dated one."""


def _read_sidecar(sidecar: Path) -> dict[str, Any]:
    """A sidecar's payload (empty when missing, unreadable or not an object)."""
    try:
        payload = json.loads(sidecar.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _sidecar_describes(payload: Mapping[str, Any], sha256: str, url: str) -> bool:
    """Whether a sidecar payload records the content ``sha256`` for ``url``.

    ``url`` is matched against the sidecar's ``url`` (the final one of that
    capture) and its ``source_meta.requested_url``: the identity a planner uses
    to look a confirmation up.
    """
    if payload.get("sha256") != sha256:
        return False
    source_meta = payload.get("source_meta")
    requested = (
        source_meta.get("requested_url") if isinstance(source_meta, dict) else None
    )
    return url in (payload.get("url"), requested)


def _newest_sibling_describing(kept: Path, sha256: str, url: str) -> Path | None:
    """The newest sibling of ``kept`` whose sidecar records ``sha256`` for ``url``.

    A sibling shares the directory, the logical key (``file_key``) and the
    extension with ``kept``: the other versions of the same file, whether or not
    their data is still there. Newest is by ``fetched_at`` (a sidecar without a
    usable date ranks last), then by name.
    """
    from .lake import file_key

    base_key, ext = file_key(kept), kept.suffix.lower()
    suffix = MANIFEST_SIDECAR_SUFFIX
    newest: tuple[dt.datetime, str] | None = None
    with os.scandir(kept.parent) as entries:
        for entry in entries:
            name = entry.name
            # The logical key is a prefix of the name: cut on it, and on the
            # extension, before computing the key or reading any JSON (a folder
            # may hold thousands of files and this runs for every identical
            # download).
            if not (name.startswith(base_key) and name.endswith(suffix)):
                continue
            data_name = name[: -len(suffix)]
            if Path(data_name).suffix.lower() != ext:
                continue
            if file_key(data_name) != base_key:
                continue
            payload = _read_sidecar(kept.parent / name)
            if not _sidecar_describes(payload, sha256, url):
                continue
            fetched = payload.get("fetched_at")
            moment = (
                parse_remote_datetime(fetched) if isinstance(fetched, str) else None
            )
            rank = (moment or _UNDATED, data_name)
            if newest is None or rank > newest:
                newest = rank
    return kept.parent / newest[1] if newest is not None else None
