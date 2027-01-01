"""Extração de arquivos compactados (ZIP, TAR e, via 7-Zip, os demais)."""

from __future__ import annotations

import errno
import lzma
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import warnings
import zipfile
import zlib
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path

from .exceptions import StorageError

_ZIP_SUFFIX = ".zip"
_TAR_SUFFIXES = (
    ".tar",
    ".tar.bz2",
    ".tar.gz",
    ".tar.xz",
    ".tbz",
    ".tbz2",
    ".tgz",
    ".txz",
)


# What the stdlib readers raise for a damaged, truncated or unreadable archive:
# ``RuntimeError`` is the encrypted ZIP member (and ``NotImplementedError``, a
# compression method or ZIP feature that ``zipfile`` does not read).
_BAD_ARCHIVE_ERRORS = (
    zipfile.BadZipFile,
    tarfile.TarError,
    EOFError,
    zlib.error,
    lzma.LZMAError,
    RuntimeError,
    UnicodeDecodeError,
)


def _is_bad_archive(exc: BaseException) -> bool:
    """Whether ``exc``, raised while reading an archive, is the archive's fault.

    An ``OSError`` with an ``errno`` comes from the system (disk full,
    permission, I/O error) and says nothing about the file. Without one it is
    the ``bz2``/``gzip`` readers refusing the data; ``EINVAL`` is a seek to an
    offset that a damaged ZIP index points to.
    """
    if isinstance(exc, OSError):
        return exc.errno in (None, errno.EINVAL)
    return isinstance(exc, _BAD_ARCHIVE_ERRORS)


class _TruncatedArchiveError(StorageError, EOFError):
    """A truncated stream: still caught by who was catching ``EOFError``."""


def _bad_archive(message: str, cause: BaseException) -> StorageError:
    """The ``StorageError`` for a bad archive (raise it ``from cause``)."""
    if isinstance(cause, EOFError):
        return _TruncatedArchiveError(message)
    return StorageError(message)


def _state(path: Path) -> tuple[int, int, int] | None:
    """What tells whether ``path`` was written to; ``None``: it does not exist."""
    try:
        st = path.lstat()
    except OSError:
        return None
    return st.st_mtime_ns, st.st_size, st.st_ino


@contextmanager
def _undo_on_failure(dest: Path) -> Iterator[Callable[[Path], None]]:
    """Remove what a failed extraction wrote into ``dest``.

    The caller passes each path to the yielded function right before writing
    it. On any exception, the files and folders that did not exist are removed,
    and so is the file that was being written over, if it changed (it is left
    half-written). Everything else in ``dest`` stays.
    """
    created: set[Path] = set()
    last: tuple[Path, tuple[int, int, int] | None] | None = None

    def writing(target: Path) -> None:
        nonlocal last
        for path in (target, *target.parents):
            if path == dest or not _is_within(dest, path) or _state(path):
                break
            created.add(path)
        last = target, _state(target)

    try:
        yield writing
    except BaseException:
        if last is not None:
            target, before = last
            if before is not None and _state(target) not in (before, None):
                created.add(target)
        _remove_created(created)
        raise


def _remove_created(paths: Iterable[Path]) -> None:
    """Remove files and empty folders, deepest first, without ever raising."""
    for path in sorted(paths, key=lambda p: len(p.parts), reverse=True):
        try:
            if path.is_dir() and not path.is_symlink():
                path.rmdir()
            else:
                path.unlink(missing_ok=True)
        except OSError as exc:
            if path.exists():
                warnings.warn(
                    f"Could not remove partial output {path}: {exc}",
                    RuntimeWarning,
                    stacklevel=2,
                )


def _find_7z() -> str | None:
    """Return the path of an installed 7-Zip binary (``7z``, ``7zz`` or ``7za``)."""
    return shutil.which("7z") or shutil.which("7zz") or shutil.which("7za")


def _is_within(base: Path, candidate: Path) -> bool:
    """Return ``True`` if ``candidate`` resolves strictly inside ``base``.

    Args:
        base: The trusted destination directory.
        candidate: An untrusted candidate path (possibly attacker-built).

    Returns:
        bool: True if candidate stays within base.
    """
    try:
        candidate.relative_to(base)
    except ValueError:
        return False
    return True


_EXTRACT_PREFIX = "quantilica_extract_"
_NOT_AN_ARCHIVE = re.compile(
    r"can ?not open the file as|can't open as archive|is not archive|unsupported",
    re.IGNORECASE,
)


def _temp_extraction_dir(parent: Path | str | None = None) -> Path:
    """Create and return a clean temporary directory for extraction.

    Args:
        parent: Directory that will hold the new folder. ``None`` uses the
            system temporary directory (``TMPDIR``). Created if missing.

    Returns:
        Path: The temporary directory path.
    """
    if parent is not None:
        parent = Path(parent).expanduser()
        parent.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=_EXTRACT_PREFIX, dir=parent))


def _rmtree_robust(path: Path) -> None:
    """Remove ``path`` recursively without ever raising.

    Read-only entries are made writable and retried. Any failure that remains
    becomes a ``RuntimeWarning`` so cleanup never masks an exception that is
    already propagating.

    Args:
        path: Directory to remove.
    """

    def _on_error(func: Callable[..., object], name: str, exc: BaseException) -> None:
        if isinstance(exc, FileNotFoundError):
            return
        try:
            target = Path(name)
            for node in (target, target.parent):
                if node.exists() and not node.is_symlink():
                    node.chmod(node.stat().st_mode | stat.S_IRWXU)
            func(name)
        except OSError as retry_exc:
            warnings.warn(
                f"Could not remove extraction path {name}: {retry_exc}",
                RuntimeWarning,
                stacklevel=2,
            )

    try:
        shutil.rmtree(path, onexc=_on_error)
    except OSError as exc:  # pragma: no cover - defensive
        warnings.warn(
            f"Could not remove extraction directory {path}: {exc}",
            RuntimeWarning,
            stacklevel=2,
        )


def _resolve_output_dir(output_dir: Path | str | None) -> Path:
    """Resolve (or create) the extraction destination directory.

    Args:
        output_dir: User-provided destination, or None for a temp dir.

    Returns:
        Path: The resolved destination directory.

    Raises:
        StorageError: If the destination exists as a non-directory.
    """
    if output_dir is None:
        return _temp_extraction_dir()
    dest = Path(output_dir).expanduser()
    if dest.exists() and not dest.is_dir():
        raise StorageError(f"Output path is not a directory: {dest}")
    dest.mkdir(parents=True, exist_ok=True)
    return dest


def _safe_zip_extract(archive: Path, dest: Path) -> tuple[list[Path], int]:
    """Extract a ZIP archive, guarding every member against Zip Slip.

    Junk members (:func:`_is_junk_name`) are checked like any other but never
    written to ``dest``.

    Args:
        archive: Path to the ``.zip`` archive.
        dest: Destination directory (resolved).

    Returns:
        tuple[list[Path], int]: Paths of regular files extracted (in archive
        order) and how many junk files were skipped.

    Raises:
        StorageError: If a member would escape the destination (Zip Slip) or
            the archive is damaged, truncated, encrypted or uses a method that
            ``zipfile`` does not read. What was written is removed.
    """
    resolved_dest = dest.resolve()
    extracted: list[Path] = []
    skipped = 0
    try:
        with (
            zipfile.ZipFile(archive) as zf,
            _undo_on_failure(resolved_dest) as writing,
        ):
            for info in zf.infolist():
                target = (resolved_dest / info.filename).resolve()
                if not _is_within(resolved_dest, target):
                    raise StorageError(
                        f"Blocked path traversal in archive {archive.name}: "
                        f"{info.filename}"
                    )
                if info.is_dir():
                    continue
                if _is_junk_name(info.filename):
                    skipped += 1
                    continue
                # where ``extract`` writes: it drops "", "." and ".." parts
                parts = info.filename.split("/")
                writing(
                    resolved_dest.joinpath(
                        *(p for p in parts if p not in ("", ".", ".."))
                    )
                )
                zf.extract(info, resolved_dest)
                extracted.append(resolved_dest / info.filename)
    except Exception as exc:
        if not _is_bad_archive(exc):
            raise
        raise _bad_archive(f"Invalid ZIP archive: {archive}", exc) from exc
    return extracted, skipped


def _safe_tar_extract(archive: Path, dest: Path) -> tuple[list[Path], int]:
    """Extract a TAR (optionally compressed) archive to ``dest``.

    Uses the stdlib ``filter='data'`` (always available for this package,
    which requires Python >= 3.12) to block path traversal, absolute paths,
    devices, links and setuid bits. Junk members (:func:`_is_junk_name`) are
    never written to ``dest``.

    Args:
        archive: Path to the ``.tar*`` archive.
        dest: Destination directory (resolved).

    Returns:
        tuple[list[Path], int]: Paths of regular files extracted (in archive
        order) and how many junk files were skipped.

    Raises:
        StorageError: If the archive is not a valid TAR, or is damaged or
            truncated. What was written is removed.
    """
    resolved_dest = dest.resolve()
    extracted: list[Path] = []
    skipped = 0
    try:
        with tarfile.open(archive, "r:*") as tf:
            members = tf.getmembers()
            wanted = [m for m in members if not _is_junk_name(m.name)]
            with _undo_on_failure(resolved_dest) as writing:

                def _announced() -> Iterator[tarfile.TarInfo]:
                    for member in wanted:
                        safe = tarfile.data_filter(member, str(resolved_dest))
                        writing(resolved_dest / safe.name)
                        yield member

                tf.extractall(resolved_dest, members=_announced(), filter="data")
            for member in members:
                if not member.isfile():
                    continue
                if _is_junk_name(member.name):
                    skipped += 1
                else:
                    # O nome como o filtro o gravou: ``/etc/x`` vai para
                    # ``dest/etc/x``, e juntar o nome cru devolveria ``/etc/x``.
                    gravado = tarfile.data_filter(member, str(resolved_dest))
                    extracted.append(resolved_dest / gravado.name)
    except Exception as exc:
        if not _is_bad_archive(exc):
            raise
        raise _bad_archive(f"Invalid TAR archive: {archive}", exc) from exc
    return extracted, skipped


def _seven_zip_extract(archive: Path, dest: Path) -> tuple[list[Path], int]:
    """Extract an archive via the external ``7z`` binary (fallback path).

    ``7z x`` keeps the member paths, so two members with the same base name in
    different folders (``a/dados.csv``, ``b/dados.csv``) are both written. Junk
    (:func:`_is_junk_name`, checked on the path inside ``dest``) that this
    extraction created is removed afterwards; junk that was already in
    ``dest`` before is left alone (it belongs to the caller) but is not
    returned. Every extracted file is checked to stay inside ``dest``.

    The binary is the first of ``7z``, ``7zz`` and ``7za`` found in ``PATH``.
    A ``.rar`` needs a 7-Zip build with the RAR codec.

    Args:
        archive: Path to the archive (``.7z``, ``.rar``, etc.).
        dest: Destination directory.

    Returns:
        tuple[list[Path], int]: Paths of regular files extracted (their real
        path under ``dest``, possibly nested) and how many junk files were
        skipped.

    Raises:
        StorageError: If the ``7z`` binary is missing or exits non-zero, or a
            member would end up outside ``dest``.
    """
    resolved_dest = dest.resolve()
    before = {p: _state(p) for p in dest.rglob("*")}
    try:
        result = subprocess.run(
            # With no binary found, "7z" lets the OS raise FileNotFoundError, which
            # the caller turns into the "not installed" message.
            [_find_7z() or "7z", "x", str(archive), f"-o{dest}", "-y"],
            check=False,
            capture_output=True,
            stdin=subprocess.DEVNULL,
        )
        if result.returncode != 0:
            stderr = result.stderr.decode(errors="replace").strip()
            stdout = (getattr(result, "stdout", None) or b"").decode(errors="replace")
            detail = stderr or "unknown error"
            if archive.suffix.lower() == ".rar" and _NOT_AN_ARCHIVE.search(
                f"{stdout}\n{stderr}"
            ):
                detail += (
                    " (the installed 7-Zip may have no RAR codec: some distribution "
                    "builds lack it and the official 7-Zip for Windows has it; use "
                    "one with the codec or preconvert the archive to .zip/.tar.gz)"
                )
            raise StorageError(f"7z failed to decompress {archive}: {detail}")
    except BaseException:
        # new files, and the old ones 7z had started to overwrite
        _remove_created(
            p
            for p in dest.rglob("*")
            if p not in before or (not p.is_dir() and _state(p) != before[p])
        )
        raise
    kept: list[Path] = []
    skipped = 0
    created_dirs: list[Path] = []
    for p in sorted(dest.rglob("*")):
        if not _is_within(resolved_dest, p.resolve()):
            if p not in before:
                p.unlink(missing_ok=True)
                raise StorageError(
                    f"Blocked path traversal in archive {archive.name}: "
                    f"{p.relative_to(dest)}"
                )
            continue
        if p.is_dir():
            if p not in before:
                created_dirs.append(p)
            continue
        if not p.is_file():
            continue
        if _is_junk_name(p.relative_to(dest).as_posix()):
            skipped += 1
            if p not in before:
                p.unlink(missing_ok=True)
        else:
            kept.append(p)
    for directory in reversed(created_dirs):
        try:
            directory.rmdir()
        except OSError:
            pass  # not empty: it holds extracted data
    return kept, skipped


def _unsupported_suffix(path: Path) -> StorageError:
    """Build the error for a non-extractable archive suffix.

    Args:
        path: The archive path.

    Returns:
        StorageError: Ready-to-raise error for unsupported formats.
    """
    return StorageError(f"Unsupported archive format: {path}")


def _needs_seven_zip(archive: Path, suffix: str) -> bool:
    """Return True when the archive must go through the 7z fallback.

    Args:
        archive: The archive path.
        suffix: The archive suffix (lowercased, e.g. ``.7z``).

    Returns:
        bool: True if 7z fallback is required (False means either stdlib
            handling or an unsupported extension).
    """
    if suffix in (".7z", ".rar"):
        return True
    if suffix == _ZIP_SUFFIX or archive.name.lower().endswith(_TAR_SUFFIXES):
        return False
    return suffix not in ("", ".tar")


def _extract_into(
    archive: Path,
    dest: Path,
    target_extensions: tuple[str, ...] | list[str] | None,
) -> Path:
    """Extract ``archive`` into the existing ``dest`` and pick the result.

    Args:
        archive: Existing archive file.
        dest: Existing destination directory.
        target_extensions: Optional extensions filter (see
            :func:`decompress_archive`).

    Returns:
        Path: The chosen extracted file, or ``dest``.

    Raises:
        StorageError: On unsupported format, missing ``7z``, failed extraction
            or an archive without files.
    """
    suffix = archive.suffix.lower()
    if suffix == _ZIP_SUFFIX:
        extracted, skipped = _safe_zip_extract(archive, dest)
    elif archive.name.lower().endswith(_TAR_SUFFIXES) or suffix == ".tar":
        extracted, skipped = _safe_tar_extract(archive, dest)
    elif _needs_seven_zip(archive, suffix):
        try:
            extracted, skipped = _seven_zip_extract(archive, dest)
        except FileNotFoundError as exc:
            raise StorageError(
                f"Cannot decompress {archive}: the external '7z' binary is "
                "not installed. Install p7zip and retry, or preconvert the "
                "archive to .zip/.tar.gz."
            ) from exc
    else:
        raise _unsupported_suffix(archive)

    if not extracted and not skipped:
        raise StorageError(f"Archive produced no files: {archive}")
    # Only junk inside: nothing was written; the picker returns ``dest`` (or
    # raises when ``target_extensions`` asks for something).
    return _pick_result(extracted, dest, target_extensions)


def _require_archive(archive_path: Path | str) -> Path:
    """Return the archive path, or raise if it is not an existing file."""
    archive = Path(archive_path).expanduser()
    if not archive.is_file():
        raise StorageError(f"Archive not found: {archive}")
    return archive


def decompress_archive(
    archive_path: Path | str,
    output_dir: Path | str | None = None,
    target_extensions: tuple[str, ...] | list[str] | None = None,
) -> Path:
    """Extract an archive and return the extracted file or destination.

    .. warning::
       With ``output_dir=None`` this function creates a temporary directory
       (``quantilica_extract_*``) that **the caller must remove**, and the
       directory to remove is the *root* of the extraction, not the parent of
       the returned file (an archive with subfolders returns a nested path).
       Forgetting it leaks the extracted data. That form is deprecated and
       emits :class:`DeprecationWarning`; use :func:`extracted_archive`,
       which always removes the root. An explicit ``output_dir`` is never
       removed.

    Supports the formats the stdlib handles natively (``.zip``; ``.tar``,
    ``.tar.gz``/``.tgz``, ``.tar.bz2``, ``.tar.xz``) and falls back to the
    external ``7z`` binary for ``.7z``/``.rar`` and other unknown formats.
    ZIP members are checked against the destination to prevent Zip Slip path
    traversal; TAR uses ``filter='data'`` on Python >= 3.12.

    Junk members are never written to the destination: Office lock files
    (``~$*``), ``md5_*`` checksums, ``Thumbs.db``, ``.DS_Store`` and
    ``__MACOSX/`` entries (names compared case-insensitively). An archive with
    only junk extracts nothing and returns the destination directory. For
    ``.7z``/``.rar`` the external tool writes everything, so the junk files
    that extraction created are removed afterwards (junk already in
    ``output_dir`` is left alone).

    Resolution rules when ``target_extensions`` is not given:

    - A single extracted file is returned directly.
    - Multiple extracted files: the first matching a common data extension
      (``.csv``, ``.xls``, ``.xlsx``, ``.json``, ...) if any, otherwise the
      destination directory itself.

    Args:
        archive_path: Path to the archive to decompress.
        output_dir: Destination directory (owned and removed by the caller).
            When ``None``, a clean temporary directory is created (deprecated:
            the caller owns removal; if extraction itself fails the directory
            is removed here before the error propagates).
        target_extensions: Optional sequence of extensions (lower-cased, with
            dot, e.g. ``('.csv', '.xls')``) — the first extracted file whose
            suffix matches (case-insensitive) is returned.

    Returns:
        Path: The chosen extracted file, or the destination directory when
        no unique file can be determined.

    Raises:
        StorageError: If the archive does not exist, its format has no
            available handler (including missing ``7z`` binary), extraction
            fails, or produces no files.
    """
    archive = _require_archive(archive_path)
    if output_dir is not None:
        return _extract_into(
            archive, _resolve_output_dir(output_dir), target_extensions
        )

    warnings.warn(
        "decompress_archive() without output_dir creates a temporary "
        "directory that the caller must remove (its root is not "
        "result.parent when the archive has subfolders); use "
        "quantilica.core.files.extracted_archive(), which always removes it.",
        DeprecationWarning,
        stacklevel=2,
    )
    dest = _temp_extraction_dir()
    try:
        return _extract_into(archive, dest, target_extensions)
    except BaseException:
        _rmtree_robust(dest)
        raise


@contextmanager
def extracted_archive(
    archive_path: Path | str,
    *,
    target_extensions: tuple[str, ...] | list[str] | None = None,
    dir: Path | str | None = None,  # noqa: A002 - mirrors tempfile.mkdtemp
) -> Iterator[Path]:
    """Extract an archive into a temporary root that is always removed.

    Context-manager form of :func:`decompress_archive` that owns the
    extraction directory: it creates ``quantilica_extract_*`` (inside ``dir``
    or ``TMPDIR``), extracts, yields the same path ``decompress_archive``
    would return and, on exit (success, exception or ``KeyboardInterrupt``),
    removes the whole root, subfolders included. The yielded path is only
    valid inside the ``with`` block; read or copy what you need before
    leaving it.

    Removal never raises: read-only entries are made writable and retried, and
    what still cannot be removed becomes a ``RuntimeWarning`` (a failure here
    never masks the exception raised by the body).

    Example:
        >>> with extracted_archive(raw_zip, target_extensions=(".csv",)) as csv:
        ...     frame = read_csv(csv)

    Args:
        archive_path: Path to the archive to decompress.
        target_extensions: Optional extensions filter, as in
            :func:`decompress_archive`.
        dir: Directory that will hold the temporary root (created if missing).
            ``None`` uses the system temporary directory.

    Yields:
        Path: The chosen extracted file, or the extraction root when no
        unique file can be determined (same resolution as
        :func:`decompress_archive`).

    Raises:
        StorageError: Same conditions as :func:`decompress_archive`.
    """
    archive = _require_archive(archive_path)
    root = _temp_extraction_dir(dir)
    try:
        yield _extract_into(archive, root, target_extensions)
    finally:
        _rmtree_robust(root)


def _is_junk_parts(parts: Iterable[str]) -> bool:
    """Whether a member path (as its components) is archive/OS noise."""
    parts = list(parts)
    if not parts:
        return False
    name = parts[-1].lower()
    return (
        name.startswith("~$")
        or name.startswith("md5_")
        or name in {"thumbs.db", ".ds_store"}
        or any(part.lower() == "__macosx" for part in parts)
    )


def _is_junk_name(name: str) -> bool:
    """Whether an archive member name (``/`` or ``\\`` separated) is noise."""
    return _is_junk_parts(p for p in name.replace("\\", "/").split("/") if p)


def _is_junk_member(path: Path) -> bool:
    """Whether an extracted file is archive/OS noise rather than data.

    Covers Office lock files (``~$*``), checksum files (``md5_*``),
    ``Thumbs.db``, ``.DS_Store`` and anything under ``__MACOSX/``. Archive
    extraction never writes these (see :func:`decompress_archive`); the check
    stays in the result picker as a second line for files already on disk.
    """
    return _is_junk_parts(path.parts)


def _pick_result(
    extracted: list[Path],
    dest: Path,
    target_extensions: tuple[str, ...] | list[str] | None,
) -> Path:
    """Choose the result path among extracted files per resolution rules.

    Args:
        extracted: Extracted regular files.
        dest: Destination directory.
        target_extensions: Optional requested extensions filter.

    Returns:
        Path: The chosen file or the destination directory.
    """
    extensions = tuple(
        ext.lower() if ext.startswith(".") else f".{ext.lower()}"
        for ext in (target_extensions or ())
    )
    if extensions:
        for candidate in extracted:
            if candidate.suffix.lower() in extensions and not _is_junk_member(
                candidate
            ):
                return candidate
        raise StorageError(
            f"No extracted file matches target extensions {extensions} in {dest}"
        )
    if len(extracted) == 1:
        return extracted[0]
    common = (".csv", ".json", ".xls", ".xlsx", ".txt", ".xml")
    for candidate in extracted:
        if candidate.suffix.lower() in common and not _is_junk_member(candidate):
            return candidate
    return dest
