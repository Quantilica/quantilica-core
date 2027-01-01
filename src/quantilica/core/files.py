"""Small file and path helpers used across data projects."""

from __future__ import annotations

import hashlib
import logging
import math
import os
import re
import shutil
import stat  # noqa: F401
import subprocess
import tarfile  # noqa: F401
import tempfile
import time
import warnings  # noqa: F401
import zipfile
from collections.abc import (  # noqa: F401
    Callable,
    Iterable,
    Iterator,
)
from contextlib import contextmanager  # noqa: F401
from pathlib import Path
from typing import BinaryIO

from .exceptions import (
    CorruptPayloadError,
    EmptyPayloadError,
    StorageError,
)
from .files_extract import (  # noqa: F401
    _EXTRACT_PREFIX,
    _NOT_AN_ARCHIVE,
    _TAR_SUFFIXES,
    _ZIP_SUFFIX,
    _extract_into,
    _find_7z,
    _is_bad_archive,
    _is_junk_member,
    _is_junk_name,
    _is_junk_parts,
    _is_within,
    _needs_seven_zip,
    _open_source,
    _pick_result,
    _require_archive,
    _resolve_output_dir,
    _rmtree_robust,
    _safe_tar_extract,
    _safe_zip_extract,
    _seven_zip_extract,
    _temp_extraction_dir,
    _unsupported_suffix,
)

# ``X as X``: sem isso o verificador de tipos de quem importa daqui recusa o nome.
from .files_extract import decompress_archive as decompress_archive
from .files_extract import extracted_archive as extracted_archive

# O que mudou de arquivo continua sendo de ``quantilica.core.files``.
for _movido in (decompress_archive, extracted_archive):
    _movido.__module__ = __name__
del _movido

DEFAULT_CHUNK_SIZE = 1024 * 1024
DEFAULT_MIN_FREE_MARGIN = 100 * 1024 * 1024  # 100 MB

STALE_TMP_ENV = "QUANTILICA_TMP_MAX_AGE_HOURS"
"""Variável de ambiente com a idade mínima (em horas) de um ``.tmp`` órfão."""

DEFAULT_STALE_TMP_HOURS = 48.0
"""Idade padrão: acima do maior ``timeout`` dos jobs de sync do ecossistema."""

MIN_STALE_TMP_HOURS = 6.0
"""Piso: abaixo disso um download lento de outro processo correria risco."""

_LOGGER = logging.getLogger(__name__)
# ``tempfile.mkstemp`` sufixa 8 caracteres de [a-z0-9_] entre o nome e ``.tmp``.
_MKSTEMP_RANDOM = r"[A-Za-z0-9_]{8}"


def check_free_space(
    path: str | os.PathLike[str],
    required_bytes: int = 0,
    *,
    margin_bytes: int = DEFAULT_MIN_FREE_MARGIN,
) -> bool:
    """Return ``True`` if the filesystem at ``path`` has sufficient free space.

    Args:
        path: Path or directory on the target filesystem.
        required_bytes: Number of bytes expected to be written.
        margin_bytes: Additional free space buffer (defaults to 100 MB).

    Returns:
        bool: True if there is sufficient free space, False otherwise.
    """
    # Mede no ancestral existente mais próximo, sem criar nada: inferir
    # "diretório" pela falta de extensão criava uma pasta no lugar de um
    # arquivo sem extensão (ex.: "API pública") e quebrava o rename final.
    dir_path = Path(path).expanduser()
    while not dir_path.is_dir() and dir_path != dir_path.parent:
        dir_path = dir_path.parent
    try:
        usage = shutil.disk_usage(dir_path)
        return usage.free >= (required_bytes + margin_bytes)
    except OSError:
        return True


def ensure_dir(path: str | os.PathLike[str]) -> Path:
    """Create a directory if needed and return it as a resolved Path.

    Args:
        path: The directory path to create.

    Returns:
        Path: The resolved Path to the directory.
    """
    directory = Path(path).expanduser()
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def ensure_parent(path: str | os.PathLike[str]) -> Path:
    """Create the parent directory for a path and return the normalized path.

    Args:
        path: The file path whose parent directory should be created.

    Returns:
        Path: The normalized target path.
    """
    target = Path(path).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    return target


def is_complete_file(
    path: str | os.PathLike[str],
    expected_size: int | None = None,
) -> bool:
    """Return ``True`` if ``path`` is a file already present and complete.

    When ``expected_size`` is given, the file must also match that byte size
    (guards against truncated/partial downloads). Use to skip work that does
    not go through :meth:`HttpClient.download_with_manifest` (which has its
    own freshness check).

    Args:
        path: The file path to check.
        expected_size: Optional expected size in bytes.

    Returns:
        bool: True if the file exists and its size matches expected_size.
    """
    target = Path(path).expanduser()
    if not target.is_file():
        return False
    if expected_size is not None and target.stat().st_size != expected_size:
        return False
    return True


def sha256_bytes(content: bytes) -> str:
    """Return the SHA-256 hex digest for bytes.

    Args:
        content: The byte string to hash.

    Returns:
        str: The SHA-256 hex digest.
    """
    return hashlib.sha256(content).hexdigest()


def sha256_stream(stream: BinaryIO, chunk_size: int = DEFAULT_CHUNK_SIZE) -> str:
    """Return the SHA-256 hex digest for a binary stream.

    The stream is read from its current position.

    Args:
        stream: The binary stream to read from.
        chunk_size: Size of chunks to read.

    Returns:
        str: The SHA-256 hex digest.
    """
    digest = hashlib.sha256()
    for chunk in iter(lambda: stream.read(chunk_size), b""):
        digest.update(chunk)
    return digest.hexdigest()


def sha256_file(
    path: str | os.PathLike[str],
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> str:
    """Return the SHA-256 hex digest for a file.

    Args:
        path: Path to the file.
        chunk_size: Size of chunks to read.

    Returns:
        str: The SHA-256 hex digest.

    Raises:
        StorageError: If the file cannot be read.
    """
    target = Path(path).expanduser()
    try:
        with target.open("rb") as stream:
            return sha256_stream(stream, chunk_size=chunk_size)
    except OSError as exc:
        raise StorageError(f"Could not read file for checksum: {target}") from exc


def write_text_atomic(
    path: str | os.PathLike[str],
    content: str,
    encoding: str = "utf-8",
) -> Path:
    """Write text to a file atomically and return the target path.

    Args:
        path: The path to write to.
        content: The text content to write.
        encoding: The string encoding to use.

    Returns:
        Path: The target file path.
    """
    target = ensure_parent(path)
    data = content.encode(encoding)
    return write_bytes_atomic(target, data)


_DATA_SUFFIXES = frozenset(
    {
        ".csv",
        ".tsv",
        ".txt",
        ".zip",
        ".7z",
        ".rar",
        ".xls",
        ".xlsx",
        ".json",
        ".dbc",
        ".dbf",
        ".parquet",
    }
)
_HTML_PREFIXES = (b"<!doctype html", b"<html")
_SEVEN_ZIP_SIGNATURE = b"7z\xbc\xaf\x27\x1c"
_RAR_SIGNATURE = b"Rar!\x1a\x07"  # RAR 1.5-4.x (...\x00) and RAR 5 (...\x01\x00)


def _check_signature(path: Path, signature: bytes, kind: str, label: str) -> None:
    """Reject a file whose first bytes are not the ``kind`` archive signature."""
    with open(path, "rb") as fh:
        head = fh.read(len(signature))
    if head != signature:
        raise CorruptPayloadError(
            f"{label}: assinatura {head!r} não confere com {kind} "
            f"(esperado {signature!r})"
        )


def _zip_readable_methods() -> frozenset[int]:
    """Compression methods the stdlib ``zipfile`` can read on this interpreter."""
    methods = {zipfile.ZIP_STORED}
    for method, module in (
        (zipfile.ZIP_DEFLATED, "zlib"),
        (zipfile.ZIP_BZIP2, "bz2"),
        (zipfile.ZIP_LZMA, "lzma"),
    ):
        try:
            __import__(module)
        except ImportError:  # pragma: no cover - interpreter built without it
            continue
        methods.add(method)
    return frozenset(methods)


def _check_zip_readable_members(
    archive: zipfile.ZipFile, readable: frozenset[int]
) -> None:
    """Read every member the stdlib can decompress so its CRC-32 is verified."""
    for info in archive.infolist():
        if info.compress_type not in readable or info.is_dir():
            continue
        with archive.open(info) as member:
            while member.read(DEFAULT_CHUNK_SIZE):
                pass


def _check_zip(path: Path, label: str) -> None:
    """Validate a ``.zip``/``.xlsx`` payload, including exotic compression methods.

    The stdlib reads only STORED, DEFLATED, BZIP2 and LZMA. A member in another
    method (Deflate64, used by some portals for very large CSVs) makes
    ``ZipFile.testzip`` raise ``NotImplementedError``. In that case the whole
    archive is tested by 7-Zip when it is installed; otherwise the ZIP index and
    the CRC of the readable members are verified, and a warning lists the
    members left unchecked until extraction.
    """
    tool: str | None = None
    try:
        with _open_source(path) as source, zipfile.ZipFile(source) as archive:
            readable = _zip_readable_methods()
            unreadable = [
                info.filename
                for info in archive.infolist()
                if info.compress_type not in readable
            ]
            if not unreadable:
                bad = archive.testzip()
                if bad is not None:
                    raise CorruptPayloadError(f"{label}: CRC inválido em {bad}")
                return
            tool = _find_7z()
            if tool is None:
                _check_zip_readable_members(archive, readable)
                _LOGGER.warning(
                    "%s: %d membro(s) em método de compressão que o Python não lê "
                    "(%s) e sem 7-Zip instalado; o índice do ZIP e o CRC dos "
                    "demais membros foram conferidos, estes só serão verificados "
                    "na extração",
                    label,
                    len(unreadable),
                    ", ".join(unreadable[:5])
                    + (", ..." if len(unreadable) > 5 else ""),
                )
                return
    except Exception as exc:
        if not _is_bad_archive(exc):
            raise
        raise CorruptPayloadError(f"{label}: ZIP inválido: {exc}") from exc
    proc = subprocess.run(
        [tool, "t", "-bd", str(path)],
        capture_output=True,
        text=True,
        errors="replace",
    )
    if proc.returncode != 0:
        detail = (proc.stdout.strip() or proc.stderr.strip())[-200:]
        raise CorruptPayloadError(f"{label}: ZIP inválido: {detail}")


def check_payload(
    path: str | os.PathLike[str],
    name: str | None = None,
    *,
    expect_header: Callable[[bytes], bool] | None = None,
    allow_header_only: bool = False,
    require_final_newline: bool = False,
) -> None:
    """Reject a downloaded file whose content contradicts its name.

    ``name`` is the final file name (``path`` may be a temporary file). A data
    file (``.csv``, ``.zip``...) that starts with an HTML document is a portal's
    error page; a ``.zip``/``.xlsx`` must pass ``testzip`` (an archive with a member
    in a method the stdlib cannot read, such as Deflate64, is tested by 7-Zip
    instead, or by index and readable-member CRC with a logged warning when no
    7-Zip is installed); a ``.7z`` must start with the 7z signature and pass
    ``7z t`` (the test is skipped when no 7z binary is installed); a ``.rar``
    must start with the RAR signature (its integrity is not tested, because
    7-Zip builds without the RAR codec cannot open a valid one); a ``.parquet``
    must have at least 12 bytes and begin/end with ``PAR1``.

    If ``expect_header`` is provided, it receives the first non-empty line of the file.
    If ``allow_header_only`` is False, a text/CSV file containing only a header or empty
    raises ``EmptyPayloadError``.

    If ``require_final_newline`` is True, a non-empty ``.csv``/``.tsv``/``.txt``
    must end in ``\\n`` (so ``\\r\\n`` also passes); a missing final newline
    signals a truncated transfer. It is off by default because legitimate
    files may lack it; ``download_with_manifest`` enables it only when the
    download size could not be verified (no ``Content-Length``, ``Content-Range``
    total or size-bearing ``ETag``).

    Raises:
        CorruptPayloadError: If the content is not valid for the extension.
        EmptyPayloadError: If the file is empty or only contains a header.
    """
    path = Path(path)
    suffix = Path(name or path.name).suffix.lower()
    if suffix not in _DATA_SUFFIXES:
        return
    with open(path, "rb") as fh:
        head = fh.read(512).lstrip(b"\xef\xbb\xbf \t\r\n").lower()
    _waf_markers = (
        b"the requested url was rejected",
        b"access denied",
        b"attention required! | cloudflare",
        b"servi\xc3\xa7o em manuten\xc3\xa7\xc3\xa3o",
        b"servico em manutencao",
        b"sistema temporariamente indispon",
        b"request rejected",
    )
    if (
        head.startswith(_HTML_PREFIXES)
        or head.startswith((b"<head", b"<body", b"<script"))
        or any(m in head for m in _waf_markers)
    ):
        raise CorruptPayloadError(f"{name or path.name}: página HTML no lugar do dado")

    if expect_header is not None:
        with open(path, "rb") as fh:
            first_line = b""
            for line in fh:
                stripped = line.lstrip(b"\xef\xbb\xbf").strip()
                if stripped:
                    first_line = stripped
                    break
        if not expect_header(first_line):
            raise CorruptPayloadError(
                f"{name or path.name}: cabeçalho não confere com o esperado"
            )

    if require_final_newline and suffix in (".csv", ".tsv", ".txt"):
        size = path.stat().st_size
        if size > 0:
            with open(path, "rb") as fh:
                fh.seek(size - 1)
                last = fh.read(1)
            if last != b"\n":
                raise CorruptPayloadError(
                    f"{name or path.name}: não termina em quebra de linha "
                    "(download possivelmente truncado)"
                )

    if suffix in (".csv", ".txt"):
        with open(path, "rb") as fh:
            lines = 0
            for line in fh:
                if line.strip():
                    lines += 1
                    if lines > 1:
                        break
        if lines == 0:
            raise EmptyPayloadError(f"{name or path.name}: arquivo vazio")
        if lines == 1 and not allow_header_only:
            raise EmptyPayloadError(
                f"{name or path.name}: arquivo contendo apenas cabeçalho"
            )

    if suffix in (".zip", ".xlsx"):
        _check_zip(path, name or path.name)
    elif suffix == ".rar":
        # Integrity is not tested: the 7-Zip builds that lack the RAR codec
        # would reject a valid archive. The signature and the HTML guard above
        # still stop a portal's error page saved as data.
        _check_signature(path, _RAR_SIGNATURE, "RAR", name or path.name)
    elif suffix == ".7z":
        _check_signature(path, _SEVEN_ZIP_SIGNATURE, "7z", name or path.name)
        tool = _find_7z()
        if tool is None:
            return
        proc = subprocess.run(
            [tool, "t", "-bd", str(path)],
            capture_output=True,
            text=True,
            errors="replace",
        )
        if proc.returncode != 0:
            raise CorruptPayloadError(
                f"{name or path.name}: 7z inválido: {proc.stdout.strip()[-200:]}"
            )
    elif suffix == ".parquet":
        size = path.stat().st_size
        if size < 12:
            raise CorruptPayloadError(
                f"{name or path.name}: Parquet inválido: tamanho {size} < 12 bytes"
            )
        with open(path, "rb") as fh:
            magic_head = fh.read(4)
            fh.seek(-4, os.SEEK_END)
            magic_tail = fh.read(4)
        if magic_head != b"PAR1" or magic_tail != b"PAR1":
            raise CorruptPayloadError(
                f"{name or path.name}: Parquet inválido: assinatura PAR1 ausente"
            )


def stale_tmp_max_age_hours(value: float | None = None) -> float | None:
    """Resolve a idade mínima (em horas) para considerar um ``.tmp`` órfão.

    Ordem: ``value`` explícito, variável ``QUANTILICA_TMP_MAX_AGE_HOURS`` e o
    padrão de 48 h. Um valor menor ou igual a zero desliga a limpeza (devolve
    ``None``). Valor não finito (``nan``, ``inf``), abaixo do piso de 6 h ou
    inválido na variável cai no padrão de 48 h com aviso: nunca vira "apague
    tudo", porque um ``.tmp`` recente pode ser de outro processo baixando o
    mesmo arquivo.
    """
    if value is None:
        raw = os.environ.get(STALE_TMP_ENV)
        if raw is None or not raw.strip():
            return DEFAULT_STALE_TMP_HOURS
        try:
            value = float(raw)
        except ValueError:
            _LOGGER.warning(
                "%s=%r inválido; usando o padrão de %s h",
                STALE_TMP_ENV,
                raw,
                DEFAULT_STALE_TMP_HOURS,
            )
            return DEFAULT_STALE_TMP_HOURS
    if not math.isfinite(value) or 0 < value < MIN_STALE_TMP_HOURS:
        # nan/inf/abaixo do piso nunca viram "apague tudo": volta ao padrão
        _LOGGER.warning(
            "idade mínima %r h recusada (precisa ser finita e de pelo menos "
            "%s h); usando o padrão de %s h",
            value,
            MIN_STALE_TMP_HOURS,
            DEFAULT_STALE_TMP_HOURS,
        )
        return DEFAULT_STALE_TMP_HOURS
    if value <= 0:
        return None
    return float(value)


def remove_stale_atomic_temps(
    target: str | os.PathLike[str],
    *,
    max_age_hours: float | None = None,
    now: float | None = None,
) -> list[Path]:
    """Remove ``.tmp`` órfãos **do mesmo alvo** deixados por downloads mortos.

    Os downloads atômicos criam ``.<nome>.<8 aleatórios>.tmp`` ao lado do alvo.
    Se o processo morre sem passar pelo ``finally`` (``SIGTERM`` do ``timeout``,
    ``SIGKILL``, queda de energia), o arquivo fica para sempre. Antes de criar o
    novo ``.tmp``, esta função apaga os antigos do mesmo ``<nome>`` na mesma
    pasta cuja ``mtime`` passa de ``max_age_hours`` (padrão 48 h, ver
    :func:`stale_tmp_max_age_hours`).

    Só os downloads em streaming chamam esta função (``write_stream_atomic`` e
    o download do ``http``): os ``.tmp`` de ``write_bytes_atomic`` vivem
    milissegundos e varrer a pasta a cada gravação custaria caro em pastas com
    dezenas de milhares de arquivos.

    Garantias: só toca arquivos regulares (nunca symlink) com o padrão exato do
    ``mkstemp`` deste alvo; um ``.tmp`` recente (talvez de outro processo baixando
    o mesmo arquivo) nunca é removido; qualquer falha vira aviso no log, jamais
    erro do download.

    Returns:
        list[Path]: Os arquivos removidos.
    """
    removed: list[Path] = []
    try:
        age_hours = stale_tmp_max_age_hours(max_age_hours)
        if age_hours is None:
            return removed
        target_path = Path(target).expanduser()
        parent = target_path.parent
        prefix = f".{target_path.name}."
        pattern = re.compile(re.escape(prefix) + _MKSTEMP_RANDOM + re.escape(".tmp"))
        cutoff = (time.time() if now is None else now) - age_hours * 3600
        try:
            entries = list(os.scandir(parent))
        except FileNotFoundError:
            return removed
        for entry in entries:
            if not entry.name.startswith(prefix) or not pattern.fullmatch(entry.name):
                continue
            try:
                if not entry.is_file(follow_symlinks=False):
                    continue
                if entry.stat(follow_symlinks=False).st_mtime >= cutoff:
                    continue
                os.unlink(entry.path)
                removed.append(Path(entry.path))
                _LOGGER.info(
                    "Removido .tmp órfão de %s: %s", target_path.name, entry.path
                )
            except FileNotFoundError:
                continue  # outro processo removeu antes
            except OSError as exc:
                _LOGGER.warning(
                    "Não foi possível remover o .tmp órfão %s: %s", entry.path, exc
                )
    except Exception as exc:  # a limpeza jamais derruba o download
        _LOGGER.warning("Falha ao limpar .tmp órfãos de %s: %s", target, exc)
    return removed


def write_stream_atomic(
    path: str | os.PathLike[str],
    register_callback: Callable[[Callable[[bytes], None]], None],
    validate: Callable[[Path], None] | None = None,
    *,
    propagate_source_errors: bool = False,
) -> tuple[str, int]:
    """Stream data into a file atomically; return (sha256_hex, size_bytes).

    ``register_callback`` is called with a write-chunk function as its only
    argument — matching ftplib.retrbinary's callback model::

        ftp.retrbinary("RETR path", register_callback)

    Args:
        path: The destination path.
        register_callback: A function that takes a chunk-writer callback.
        validate: Called with the complete temporary file before it replaces
            ``path``; an exception leaves ``path`` untouched.
        propagate_source_errors: By default every ``OSError`` becomes
            :class:`StorageError`, including one raised by ``register_callback``
            itself (a network read, for instance). With ``True``, an
            ``OSError`` that comes from the source (not from writing to disk)
            propagates unchanged so the caller can treat it as a fetch failure
            and retry; failures writing, syncing, validating or replacing the
            file are still :class:`StorageError`. The temporary file is
            removed in both cases.

    Returns:
        tuple[str, int]: A tuple containing the SHA-256 digest and total bytes written.

    Raises:
        StorageError: If the stream cannot be written atomically.
    """
    target = ensure_parent(path)
    digest = hashlib.sha256()
    size = 0
    fd = -1
    temp_path: Path | None = None
    write_error: OSError | None = None  # falha de disco ao gravar um chunk
    source_error: OSError | None = None  # falha da origem, a repassar sem embrulho
    remove_stale_atomic_temps(target)
    try:
        fd, raw_temp_path = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".tmp", dir=target.parent
        )
        temp_path = Path(raw_temp_path)
        with os.fdopen(fd, "wb") as stream:
            fd = -1

            def _write_chunk(chunk: bytes) -> None:
                nonlocal size, write_error
                try:
                    stream.write(chunk)
                except OSError as exc:
                    write_error = exc
                    raise
                digest.update(chunk)
                size += len(chunk)

            try:
                register_callback(_write_chunk)
            except OSError as exc:
                if propagate_source_errors and exc is not write_error:
                    source_error = exc
                raise
            stream.flush()
            os.fsync(stream.fileno())
        if validate is not None:
            validate(temp_path)
        temp_path.replace(target)
        return digest.hexdigest(), size
    except OSError as exc:
        if exc is source_error:
            raise
        raise StorageError(f"Could not write stream atomically: {target}") from exc
    finally:
        if fd != -1:
            os.close(fd)
        if temp_path is not None and temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass


def write_bytes_atomic(path: str | os.PathLike[str], content: bytes) -> Path:
    """Write bytes to a file atomically and return the target path.

    Args:
        path: The destination path.
        content: The byte string to write.

    Returns:
        Path: The target file path.

    Raises:
        StorageError: If the file cannot be written atomically.
    """
    target = ensure_parent(path)
    fd = -1
    temp_path: Path | None = None
    try:
        fd, raw_temp_path = tempfile.mkstemp(
            prefix=f".{target.name}.",
            suffix=".tmp",
            dir=target.parent,
        )
        temp_path = Path(raw_temp_path)
        with os.fdopen(fd, "wb") as stream:
            fd = -1
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        temp_path.replace(target)
        return target
    except OSError as exc:
        raise StorageError(f"Could not write file atomically: {target}") from exc
    finally:
        if fd != -1:
            os.close(fd)
        if temp_path is not None and temp_path.exists():
            try:
                temp_path.unlink()
            except OSError:
                pass
