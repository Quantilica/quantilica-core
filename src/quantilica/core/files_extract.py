"""Extração de arquivos compactados (ZIP, TAR e, via 7-Zip, os demais)."""

from __future__ import annotations

import errno
import io
import logging
import lzma
import os
import posixpath
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import warnings
import zipfile
import zlib
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any
from uuid import uuid4

from .exceptions import StorageError

_LOGGER = logging.getLogger(__name__)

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


# What the stdlib readers raise for a damaged, truncated or unreadable archive
# (``NotImplementedError``: a compression method or ZIP feature that ``zipfile``
# does not read).
_BAD_ARCHIVE_ERRORS = (
    zipfile.BadZipFile,
    tarfile.TarError,
    EOFError,
    zlib.error,
    lzma.LZMAError,
    NotImplementedError,
    UnicodeDecodeError,
)


def _is_bad_archive(exc: BaseException, *, reading: bool = True) -> bool:
    """Whether ``exc``, raised while handling an archive, is the archive's fault.

    An ``OSError`` with an ``errno`` comes from the system (disk full,
    permission, I/O error) and says nothing about the file. Without one it is
    the ``bz2``/``gzip`` readers refusing the data. ``EINVAL`` counts only while
    ``reading`` the archive (a seek to an offset that a damaged index points
    to); while writing it is the system's (a name the filesystem refuses).
    ``RuntimeError`` counts only for the encrypted ZIP member.
    """
    if isinstance(exc, shutil.Error):  # a failed copy, which has no ``errno``
        return False
    if isinstance(exc, OSError):
        return exc.errno is None or (reading and exc.errno == errno.EINVAL)
    if isinstance(exc, RuntimeError) and "password required" in str(exc):
        return True
    return isinstance(exc, _BAD_ARCHIVE_ERRORS)


class _SourceFile(io.FileIO):
    """The archive being read, remembering the system error of a failed read.

    The stdlib readers turn an I/O error into "not a ZIP file" or "not a bzip2
    file", sometimes without keeping the ``OSError`` anywhere.
    """

    error: OSError | None = None
    _read_into = io.FileIO.readinto
    _read_all = io.FileIO.readall

    def readinto(self, buffer):  # type: ignore[override]
        try:
            return self._read_into(buffer)
        except OSError as exc:
            self.error = exc
            raise

    def readall(self):
        try:
            return self._read_all()
        except OSError as exc:
            self.error = exc
            raise


@contextmanager
def _open_source(archive: Path) -> Iterator[io.BufferedReader[Any]]:
    """Open ``archive``; a failed read of it is raised as the ``OSError`` it was."""
    raw = _SourceFile(archive)
    with io.BufferedReader(raw) as source:
        try:
            yield source
        except Exception as exc:
            if raw.error is None or raw.error.errno is None or raw.error is exc:
                raise
            raise raw.error from exc


class _TruncatedArchiveError(StorageError, EOFError):
    """A truncated stream: still caught by who was catching ``EOFError``."""


def _bad_archive(message: str, cause: BaseException) -> StorageError:
    """The ``StorageError`` for a bad archive (raise it ``from cause``)."""
    if isinstance(cause, EOFError):
        return _TruncatedArchiveError(message)
    return StorageError(message)


def _set_times(folders: Iterable[tuple[Path, float]]) -> None:
    """Give the folders that were merged into existing ones their archive time."""
    # a folder listed twice takes the time of the last member
    for folder, mtime in sorted(dict(folders).items(), reverse=True):
        with suppress(OSError):
            os.utime(folder, (mtime, mtime))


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
# What 7-Zip reports as ``errno=N`` that is the machine's fault, not the file's.
_DISK_ERRNOS = frozenset(
    getattr(errno, name)
    for name in ("ENOSPC", "EDQUOT", "EIO", "EROFS", "EFBIG")
    if hasattr(errno, name)
)
_ERRNO_IN_7Z = re.compile(r"^(?:ERROR: Cannot [^:\n]*: )?errno=(\d+) : ", re.MULTILINE)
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


def _rmtree_robust(path: Path, error: BaseException | None = None) -> None:
    """Remove ``path`` recursively without ever raising.

    Read-only entries are made writable and retried. Any failure that remains
    is added as a note to ``error``, the exception already propagating, or,
    without one, becomes a ``RuntimeWarning``.

    Args:
        path: Directory to remove.
        error: Exception being handled by the caller, if any.
    """
    failures: list[str] = []

    def _on_error(func: Callable[..., object], name: str, exc: BaseException) -> None:
        if isinstance(exc, FileNotFoundError):
            return
        try:
            target = Path(name)
            nodes = (target,) if target == path else (target, target.parent)
            for node in nodes:
                if node.exists() and not node.is_symlink():
                    node.chmod(node.stat().st_mode | stat.S_IRWXU)
            func(name)
        except Exception as retry_exc:
            failures.append(f"Could not remove extraction path {name}: {retry_exc}")

    try:
        shutil.rmtree(path, onexc=_on_error)
    except Exception as exc:
        failures.append(f"Could not remove extraction directory {path}: {exc}")

    if not failures:
        return
    message = "\n".join(failures[:5])
    if error is not None:
        error.add_note(message)
        return
    try:
        warnings.warn(message, RuntimeWarning, stacklevel=2)
    except Exception:  # warnings turned into errors: cleanup still must not raise
        _LOGGER.warning("%s", message)


# Hidden: ``glob.glob`` and shell globs of the destination do not see it.
_STAGING_PREFIX = ".quantilica_partial_"


@contextmanager
def _staging(dest: Path) -> Iterator[Path]:
    """A folder of this call alone, inside ``dest``, removed on exit.

    Inside ``dest`` it is on the same filesystem (so publishing is a rename),
    needs no permission on the parent and inherits group and default ACL.
    """
    staging = Path(tempfile.mkdtemp(prefix=_STAGING_PREFIX, dir=dest))
    try:
        yield staging
    except BaseException as exc:
        _rmtree_robust(staging, exc)
        raise
    _rmtree_robust(staging)


def _blocked(archive: Path, name: object) -> StorageError:
    return StorageError(f"Blocked path traversal in archive {archive.name}: {name}")


def _publish(
    archive: Path,
    staging: Path,
    dest: Path,
    *,
    follow_links: bool,
    keep_mode: bool,
    check_writable: bool,
) -> None:
    """Move what is in ``staging`` into ``dest``, entry by entry.

    The moves are checked before the first one: file/folder conflict, link
    that leaves ``dest``, missing write permission. The check does not foresee
    everything (a link to a target whose folder does not exist, a folder
    without write permission reached through a link, a file that is a mount
    point, a change made meanwhile); a failure of a move is not rolled back:
    the entries already moved stay, and the error has a note with the count.

    Args:
        archive: The archive, for messages.
        staging: Folder with the extracted entries, inside ``dest``.
        dest: Destination directory (resolved).
        follow_links: Write a file through a link of ``dest`` that stays inside
            it (ZIP and TAR); otherwise the link is replaced (7-Zip). A link to
            a folder is always followed.
        keep_mode: A file written over keeps its mode (ZIP).
        check_writable: Refuse to write over a read-only file (ZIP and TAR).
    """
    rules = {
        "follow_links": follow_links,
        "keep_mode": keep_mode,
        "check_writable": check_writable,
    }
    moves = deque(_plan_moves(archive, str(staging), dest, str(dest), **rules))
    moved = 0
    try:
        while moves:
            source, final = moves.popleft()
            try:
                _move(source, final)
            except OSError as exc:
                folder = os.path.isdir(source) and not os.path.islink(source)
                if exc.errno not in _TAKEN_ERRNOS or not (
                    folder and os.path.isdir(final)
                ):
                    raise
                # another call created the folder after the plan: merge into it
                again = _plan_moves(archive, source, dest, final, **rules)
                moves.extendleft(reversed(again))
            else:
                moved += 1
    except BaseException as exc:
        total = moved + 1 + len(moves)
        exc.add_note(f"{moved} de {total} itens já movidos para {dest}")
        raise


# ``os.replace`` of a folder onto one that is not empty (Windows: any folder).
_TAKEN_ERRNOS = frozenset(
    {errno.ENOTEMPTY, errno.EEXIST} | ({errno.EACCES} if os.name == "nt" else set())
)


def _plan_moves(
    archive: Path,
    source: str,
    dest: Path,
    target_dir: str,
    **rules: bool,
) -> list[tuple[str, str]]:
    """The ``(source, final)`` moves of :func:`_publish`, checked; none is made."""
    if not os.access(target_dir, os.W_OK | os.X_OK):
        raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), target_dir)
    moves: list[tuple[str, str]] = []
    with os.scandir(source) as entries:
        for entry in entries:
            final = os.path.join(target_dir, entry.name)
            found = _lstat(final)
            if entry.is_symlink():
                pointed = os.path.join(target_dir, os.readlink(entry.path))
                _require_inside(archive, dest, pointed, entry.name)
            elif found is not None and stat.S_ISLNK(found.st_mode):
                if entry.is_dir() or rules["follow_links"]:
                    final = _require_inside(archive, dest, final, entry.name)
                    found = _lstat(final)
                    if found is None and entry.is_dir():  # dangling
                        raise _conflict(errno.EEXIST, final)
            if found is None:
                moves.append((entry.path, final))
            elif entry.is_dir(follow_symlinks=False):
                if not stat.S_ISDIR(found.st_mode):
                    raise _conflict(errno.EEXIST, final)
                moves += _plan_moves(archive, entry.path, dest, final, **rules)
            else:
                if stat.S_ISDIR(found.st_mode):
                    raise _conflict(errno.EISDIR, final)
                if not entry.is_symlink() and stat.S_ISREG(found.st_mode):
                    _check_overwrite(entry.path, final, found.st_mode, **rules)
                moves.append((entry.path, final))
    return moves


def _lstat(path: str) -> os.stat_result | None:
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def _require_inside(archive: Path, dest: Path, path: str, name: str) -> str:
    """The real path of ``path``, refused if it is outside ``dest``."""
    real = os.path.realpath(path)
    if not _is_within(dest, Path(real)):
        raise _blocked(archive, name)
    return real


def _conflict(number: int, path: str) -> OSError:
    """File where a folder goes (``EEXIST``) or the opposite (``EISDIR``)."""
    return OSError(number, os.strerror(number), path)


def _check_overwrite(
    source: str,
    final: str,
    mode: int,
    *,
    keep_mode: bool,
    check_writable: bool,
    **_rules: bool,
) -> None:
    """Give writing over an existing file the rules of writing into it."""
    if check_writable and not os.access(final, os.W_OK):
        raise PermissionError(errno.EACCES, os.strerror(errno.EACCES), final)
    if keep_mode:
        os.chmod(source, stat.S_IMODE(mode))


def _move(source: str, final: str) -> None:
    """``os.replace``, for the cases where a plain one is refused."""
    mode = os.lstat(source).st_mode
    # moving a folder to another parent needs write permission on the folder
    locked = stat.S_ISDIR(mode) and not mode & stat.S_IWUSR
    if locked:
        os.chmod(source, stat.S_IMODE(mode) | stat.S_IWUSR)
    try:
        os.replace(source, final)
    except OSError as exc:
        if exc.errno != errno.EXDEV:  # a mount point inside the destination
            raise
        _copy_across(source, final)
    if locked:
        os.chmod(final, stat.S_IMODE(mode))


def _copy_across(source: str, final: str) -> None:
    """``os.replace`` across filesystems: copy next to ``final``, then rename."""
    parent = os.path.dirname(final)
    temporary = os.path.join(parent, f"{_STAGING_PREFIX}{uuid4().hex}")
    try:
        if os.path.islink(source):
            os.symlink(os.readlink(source), temporary)
        elif os.path.isdir(source):
            shutil.copytree(source, temporary, symlinks=True)
        else:
            shutil.copy2(source, temporary)
        os.replace(temporary, final)
    except BaseException as exc:
        if os.path.isdir(temporary) and not os.path.islink(temporary):
            _rmtree_robust(Path(temporary), exc)
        else:
            with suppress(OSError):
                os.unlink(temporary)
        raise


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
            ``zipfile`` does not read. ``dest`` is left as it was.
    """
    resolved_dest = dest.resolve()
    extracted: list[Path] = []
    skipped = 0
    reading = True  # until the index is read
    try:
        size = archive.stat().st_size
        with (
            _open_source(archive) as source,
            zipfile.ZipFile(source) as zf,
            _staging(resolved_dest) as staging,
        ):
            reading = False
            for info in zf.infolist():
                target = (resolved_dest / info.filename).resolve()
                if not _is_within(resolved_dest, target):
                    raise _blocked(archive, info.filename)
                if info.is_dir():
                    continue
                if _is_junk_name(info.filename):
                    skipped += 1
                    continue
                if not 0 <= info.header_offset < size:
                    raise zipfile.BadZipFile("Bad offset for file header")
                zf.extract(info, staging)
                extracted.append(resolved_dest / info.filename)
            _publish(
                archive,
                staging,
                resolved_dest,
                follow_links=True,
                keep_mode=True,
                check_writable=True,
            )
    except Exception as exc:
        if not _is_bad_archive(exc, reading=reading):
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
            truncated. ``dest`` is left as it was.
    """
    resolved_dest = dest.resolve()
    extracted: list[Path] = []
    skipped = 0
    reading = True  # until the index is read
    try:
        with (
            _open_source(archive) as source,
            tarfile.open(archive, "r:*", fileobj=source) as tf,
        ):
            wanted: list[tarfile.TarInfo] = []
            folders: list[tuple[Path, float]] = []
            names: set[str] = set()  # of the members seen, as they are written
            outside: list[tuple[str, str]] = []  # hard links to files of ``dest``
            for member in tf.getmembers():
                if _is_junk_name(member.name):
                    skipped += member.isfile()
                    continue
                # Refuses what would leave ``dest`` given what is already there
                # (a link, say); ``extractall`` checks again, against staging.
                # O nome como o filtro o grava: ``/etc/x`` vai para
                # ``dest/etc/x``, e juntar o nome cru devolveria ``/etc/x``.
                safe = tarfile.data_filter(member, str(resolved_dest))
                if (
                    member.islnk()
                    and posixpath.normpath(safe.linkname) not in names
                    and (resolved_dest / safe.linkname).is_file()
                ):
                    outside.append((safe.linkname, safe.name))
                else:
                    wanted.append(member)
                names.add(posixpath.normpath(safe.name))
                if member.isfile():
                    extracted.append(resolved_dest / safe.name)
                elif member.isdir():
                    folders.append((resolved_dest / safe.name, member.mtime))
            reading = False
            with _staging(resolved_dest) as staging:
                try:
                    tf.extractall(staging, members=wanted, filter="data")
                except KeyError as exc:  # hard link to a member that is not there
                    raise tarfile.ExtractError(exc.args[0]) from exc
                for linked, name in outside:
                    (staging / name).parent.mkdir(parents=True, exist_ok=True)
                    os.link(resolved_dest / linked, staging / name)
                _publish(
                    archive,
                    staging,
                    resolved_dest,
                    follow_links=True,
                    keep_mode=False,
                    check_writable=True,
                )
            _set_times(folders)
    except Exception as exc:
        if not _is_bad_archive(exc, reading=reading):
            raise
        raise _bad_archive(f"Invalid TAR archive: {archive}", exc) from exc
    return extracted, skipped


def _seven_zip_extract(archive: Path, dest: Path) -> tuple[list[Path], int]:
    """Extract an archive via the external ``7z`` binary (fallback path).

    ``7z x`` keeps the member paths, so two members with the same base name in
    different folders (``a/dados.csv``, ``b/dados.csv``) are both written. Junk
    (:func:`_is_junk_name`, checked on the path inside the archive) is removed
    before anything reaches ``dest``, and so are the empty folders. Every
    extracted file is checked to stay inside ``dest``.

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
    kept: list[Path] = []
    skipped = 0
    with _staging(resolved_dest) as staging:
        result = subprocess.run(
            # With no binary found, "7z" lets the OS raise FileNotFoundError, which
            # the caller turns into the "not installed" message.
            [_find_7z() or "7z", "x", str(archive), f"-o{staging}", "-y"],
            check=False,
            capture_output=True,
            stdin=subprocess.DEVNULL,
        )
        if result.returncode != 0:
            stderr = result.stderr.decode(errors="replace").strip()
            stdout = (getattr(result, "stdout", None) or b"").decode(errors="replace")
            detail = stderr or "unknown error"
            # only where 7-Zip puts it: the text also has member names
            for number in map(int, _ERRNO_IN_7Z.findall(stderr)):
                if number in _DISK_ERRNOS:
                    raise OSError(number, os.strerror(number), str(dest))
            if archive.suffix.lower() == ".rar" and _NOT_AN_ARCHIVE.search(
                f"{stdout}\n{stderr}"
            ):
                detail += (
                    " (the installed 7-Zip may have no RAR codec: some distribution "
                    "builds lack it and the official 7-Zip for Windows has it; use "
                    "one with the codec or preconvert the archive to .zip/.tar.gz)"
                )
            raise StorageError(f"7z failed to decompress {archive}: {detail}")
        folders: list[Path] = []
        for p in sorted(staging.rglob("*")):
            if not _is_within(staging, p.resolve()):
                raise _blocked(archive, p.relative_to(staging))
            if p.is_dir():
                folders.append(p)
                continue
            if not p.is_file():
                continue
            if _is_junk_name(p.relative_to(staging).as_posix()):
                skipped += 1
                p.unlink(missing_ok=True)
            else:
                kept.append(dest / p.relative_to(staging))
        times: list[tuple[Path, float]] = []
        for folder in reversed(folders):
            try:
                folder.rmdir()
            except OSError:  # not empty: it holds extracted data
                relative = folder.relative_to(staging)
                times.append((resolved_dest / relative, folder.stat().st_mtime))
        try:
            _publish(
                archive,
                staging,
                resolved_dest,
                follow_links=False,
                keep_mode=False,
                check_writable=False,
            )
        except (FileExistsError, IsADirectoryError) as exc:
            raise StorageError(f"7z failed to decompress {archive}: {exc}") from exc
    _set_times(times)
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
    are removed before the result reaches ``output_dir`` (junk already there
    is left alone).

    Members are extracted into a hidden folder of this call inside the
    destination (``.quantilica_partial_*``) and moved to their places only when
    the whole archive was read. A failure before that leaves the destination
    as it was, files that would be written over included. The moves are
    checked beforehand (file/folder conflict, link leaving the destination,
    permission) but are not atomic as a whole: an I/O error in the middle of
    them leaves the files already moved. A process killed in the middle leaves
    the hidden folder behind.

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
    except BaseException as exc:
        _rmtree_robust(dest, exc)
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
    what still cannot be removed becomes a ``RuntimeWarning``, or a note on the
    exception raised by the body, which a failure here never masks.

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
    except BaseException as exc:
        _rmtree_robust(root, exc)
        raise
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
