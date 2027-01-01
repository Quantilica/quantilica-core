"""Local object storage abstraction for data artifacts."""

from __future__ import annotations

import os
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path, PurePosixPath
from typing import Any, Literal

from .dates import isoformat_utc
from .exceptions import StorageError
from .files import ensure_dir, sha256_file, write_bytes_atomic, write_text_atomic
from .files_extract import _STAGING_PREFIX


def stamp_filename(
    base: str,
    ext: str,
    timestamp: date | datetime | None,
    *,
    precision: Literal["date", "datetime"] = "date",
) -> str:
    """Return ``{base}@{stamp}.{ext}`` or ``{base}.{ext}`` when timestamp is None.

    ``precision="date"`` → ``@YYYYMMDD``
    ``precision="datetime"`` → ``@YYYYMMDDTHHMMSS``

    Args:
        base: The base filename.
        ext: The file extension.
        timestamp: The timestamp to append, or None.
        precision: The precision of the timestamp ("date" or "datetime").

    Returns:
        str: The stamped filename string.
    """
    if timestamp is None:
        return f"{base}.{ext}"
    if precision == "datetime":
        if isinstance(timestamp, datetime):
            return f"{base}@{timestamp:%Y%m%dT%H%M%S}.{ext}"
        return f"{base}@{timestamp:%Y%m%d}T000000.{ext}"
    return f"{base}@{timestamp:%Y%m%d}.{ext}"


def build_stamped_filename(
    *parts: str | int | None,
    ext: str,
    timestamp: date | datetime | None = None,
    precision: Literal["date", "datetime"] = "date",
) -> str:
    """Join truthy ``parts`` with ``_`` and apply :func:`stamp_filename`.

    Example: ``build_stamped_filename("exp", 2024, ext="csv", timestamp=d)``
    → ``exp_2024@20240315.csv``. Falsy parts (``None``/``""``) are dropped.

    Args:
        *parts: String or integer parts to join.
        ext: The file extension.
        timestamp: The timestamp to append, or None.
        precision: The precision of the timestamp.

    Returns:
        str: The stamped filename string.
    """
    base = "_".join(str(p) for p in parts if p not in (None, ""))
    return stamp_filename(base, ext, timestamp, precision=precision)


def slugify(value: str) -> str:
    """Normalize a string to a URL-friendly slug.

    Args:
        value: The string to slugify.

    Returns:
        str: The slugified string.
    """
    value = (
        unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode("ascii")
    )
    value = re.sub(r"[^\w\s-]", "", value).strip().lower()
    return re.sub(r"[-\s]+", "-", value)


def format_partition_token(entry: Mapping[str, Any]) -> str | None:
    """Return the canonical partition token string for an entry, or None.

    Grammar (convenção do projeto: ano-mês ``AAAA-MM``; trimestre
    ``AAAA-T1``..``AAAA-T4``; semestre ``AAAA-S1``/``AAAA-S2``, sem zero à esquerda):
    - Explicit partition: ``str(entry["partition"])``
    - year + semester: ``f"{int(year)}-S{int(semester)}"``
    - year + quarter: ``f"{int(year)}-T{int(quarter)}"``
    - year + month + day: ``f"{int(year)}-{int(month):02d}-{int(day):02d}"``
    - year + month: ``f"{int(year)}-{int(month):02d}"``
    - year: ``f"{int(year)}"``
    - geographic sub-partition: if ``uf`` or ``region`` is present:
        if temporal token above: ``f"{temporal}-{uf_or_region.lower()}"``
        if no temporal token: ``f"{uf_or_region.lower()}"``
    """
    if entry.get("partition") is not None and str(entry["partition"]).strip():
        return str(entry["partition"]).strip()

    year = entry.get("year") if entry.get("year") is not None else entry.get("ano")
    semester = (
        entry.get("semester")
        if entry.get("semester") is not None
        else entry.get("semestre")
    )
    quarter = (
        entry.get("quarter")
        if entry.get("quarter") is not None
        else entry.get("trimestre")
    )
    month = entry.get("month") if entry.get("month") is not None else entry.get("mes")
    day = entry.get("day") if entry.get("day") is not None else entry.get("dia")

    temporal: str | None = None
    if year is not None and str(year).strip():
        try:
            y = int(year)
        except (ValueError, TypeError):
            y = str(year).strip()

        if semester is not None and str(semester).strip():
            s_str = str(semester).strip().lstrip("S")
            try:
                s_val = int(s_str)
            except ValueError:
                s_val = s_str
            temporal = f"{y}-S{s_val}"
        elif quarter is not None and str(quarter).strip():
            q_str = str(quarter).strip().lstrip("T")
            try:
                q_val = int(q_str)
            except ValueError:
                q_val = q_str
            temporal = f"{y}-T{q_val}"
        elif (
            month is not None
            and str(month).strip()
            and day is not None
            and str(day).strip()
        ):
            try:
                m_val = f"{int(month):02d}"
            except ValueError:
                m_val = str(month).strip()
            try:
                d_val = f"{int(day):02d}"
            except ValueError:
                d_val = str(day).strip()
            temporal = f"{y}-{m_val}-{d_val}"
        elif month is not None and str(month).strip():
            try:
                m_val = f"{int(month):02d}"
            except ValueError:
                m_val = str(month).strip()
            temporal = f"{y}-{m_val}"
        else:
            temporal = f"{y}"

    geo = entry.get("uf") or entry.get("region")
    if geo is not None and str(geo).strip():
        geo_str = str(geo).strip().lower()
        if temporal is not None:
            return f"{temporal}-{geo_str}"
        return geo_str

    return temporal


class BaseDataRepository:
    """Base class for data client repositories.

    Provides a standard structure for storing data under ``{dataset_id}/``
    directly at the storage root (no ``raw/``/``processed/``/``docs/`` wrapper).
    Fetchers with additional data categories (documentation, processed
    artifacts) are responsible for organizing them as they see fit, typically
    by using ``self.storage.path_for(...)`` directly.
    """

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.storage = LocalStorage(root)

    def dataset_path(self, dataset_id: str, *subkeys: str) -> Path:
        """Return the absolute path of ``dataset_id/subkeys`` under the storage root.

        Args:
            dataset_id: The ID of the dataset.
            *subkeys: Additional path components.

        Returns:
            Path: The absolute path.
        """
        key = "/".join([dataset_id, *subkeys])
        return self.storage.path_for(key)

    def list_dataset_ids(self) -> list[str]:
        """Return all dataset directories at the storage root, sorted.

        Returns:
            list[str]: A list of dataset IDs.
        """
        root = self.storage.root
        if not root.exists():
            return []
        return sorted(
            entry.name
            for entry in root.iterdir()
            if entry.is_dir() and not entry.name.startswith(_STAGING_PREFIX)
        )

    def path_for_entry(
        self,
        entry: Mapping[str, Any],
        *,
        last_modified: date | datetime | None = None,
        precision: Literal["date", "datetime"] = "date",
        subdir_by_year: bool = False,
    ) -> Path:
        """Compute the destination path for a dataset entry.

        Args:
            entry: Mapping containing metadata (group, id, ext, year, etc.).
            last_modified: The last modified timestamp to stamp, or None.
            precision: The timestamp precision ("date" or "datetime").
            subdir_by_year: If True and year is present, place under
                ``{dataset_id}/{year}/``.

        Returns:
            Path: The computed local path under the storage root.
        """
        dataset_id = str(
            entry.get("group") or entry.get("dataset") or entry.get("id") or "datasets"
        )
        slug = str(entry.get("id") or entry.get("slug") or dataset_id)

        ext = entry.get("ext")
        if not ext:
            tail = str(entry.get("url", "")).split("?")[0].rsplit("/", 1)[-1]
            ext = tail.rsplit(".", 1)[-1] if "." in tail else "bin"
        ext = ext.lstrip(".")

        partition = format_partition_token(entry)
        filename = build_stamped_filename(
            slug,
            partition,
            ext=ext,
            timestamp=last_modified,
            precision=precision,
        )

        year = entry.get("year") if entry.get("year") is not None else entry.get("ano")
        if subdir_by_year and year is not None and str(year).strip():
            return self.dataset_path(dataset_id, str(year).strip(), filename)
        return self.dataset_path(dataset_id, filename)


class ConventionalDataRepository(BaseDataRepository):
    """Repositório que grava o bruto pela convenção de nomes do projeto.

    Cada dataset ocupa uma pasta com o nome do ``group`` da entrada (o
    ``dataset_id``) e o arquivo segue::

        <pasta>_<token de partição>[_<slug>]@<carimbo>.<ext>

    O prefixo do arquivo é sempre o nome da pasta onde ele está, o token vem de
    :func:`format_partition_token` (``2026``, ``2026-S1``, ``2026-T3``,
    ``2026-03``, ``2026-03-15``, geografia em minúsculas ao final) e, sem
    partição, o token é omitido. Não há subpasta por ano.

    O id da entrada (:func:`quantilica.core.identifiers.entry_id`) é esse nome sem
    o carimbo e sem a extensão, o que permite ligar o arquivo gravado à entrada
    do catálogo que o originou.

    Subclasses de :class:`BaseDataRepository` que já sobrescrevem
    ``path_for_entry`` não são afetadas: a classe é adicional.
    """

    def path_for_entry(
        self,
        entry: Mapping[str, Any],
        *,
        last_modified: date | datetime | None = None,
    ) -> Path:
        """Calcula o caminho local de uma entrada pela convenção.

        Args:
            entry: Entrada com ``group`` (o ``dataset_id``, obrigatório) e,
                opcionalmente, os campos de partição (``year``, ``month``,
                ``quarter``, ``uf``, ``partition``…), ``slug`` e ``ext``
                (padrão ``csv``).
            last_modified: Data (ou data e hora) a gravar no carimbo, ou
                ``None`` para o nome sem carimbo.

        Returns:
            Path: ``<raiz>/<group>/<group>_<token>[_<slug>]@<carimbo>.<ext>``.

        Raises:
            StorageError: Se a entrada não traz ``group``.
        """
        folder = str(entry.get("group") or "").strip()
        if not folder:
            raise StorageError(
                "Entrada sem 'group': a pasta do dataset vem do campo 'group'."
            )
        ext = str(entry.get("ext") or "csv").lstrip(".")
        filename = build_stamped_filename(
            folder,
            format_partition_token(entry),
            entry.get("slug"),
            ext=ext,
            timestamp=last_modified,
        )
        return self.dataset_path(folder, filename)


class StampedDataRepository(BaseDataRepository):
    """BaseDataRepository with slug@timestamp filename conventions.

    Provides helpers for repositories whose files are stamped as
    ``{slug}@{YYYYMMDDTHHMMSS}.{ext}`` so multiple snapshots coexist and
    the latest one can be queried efficiently.
    """

    def get_latest_stamped_file(
        self, dataset_id: str, slug: str, ext: str = "csv"
    ) -> Path | None:
        """Return the newest ``{slug}@*.{ext}`` file under ``{dataset_id}/``.

        Args:
            dataset_id: The dataset ID.
            slug: The file slug.
            ext: The file extension.

        Returns:
            Path | None: The path to the newest file, or None if not found.
        """
        dataset_dir = self.dataset_path(dataset_id)
        if not dataset_dir.exists():
            return None
        latest_file: Path | None = None
        latest_ts = ""
        for f in dataset_dir.iterdir():
            if not f.is_file():
                continue
            if f.name.endswith(".manifest.json") or f.name.endswith(f".manifest.{ext}"):
                continue
            if not (f.name.startswith(f"{slug}@") and f.name.endswith(f".{ext}")):
                continue
            ts = f.name[len(slug) + 1 : -(len(ext) + 1)]
            if ts > latest_ts:
                latest_ts = ts
                latest_file = f
        return latest_file

    def get_all_latest_stamped_files(
        self, dataset_id: str, ext: str = "csv"
    ) -> list[Path]:
        """Return one file per slug — the latest @timestamp variant of each.

        Args:
            dataset_id: The dataset ID.
            ext: The file extension.

        Returns:
            list[Path]: A list of paths to the latest files.
        """
        dataset_dir = self.dataset_path(dataset_id)
        if not dataset_dir.exists():
            return []
        by_slug: dict[str, tuple[Path, str]] = {}
        for f in dataset_dir.glob(f"*.{ext}"):
            if f.name.endswith(".manifest.json") or f.name.endswith(f".manifest.{ext}"):
                continue
            if "@" not in f.name:
                continue
            slug, _, rest = f.name.partition("@")
            ts = rest.removesuffix(f".{ext}")
            current = by_slug.get(slug)
            if current is None or ts > current[1]:
                by_slug[slug] = (f, ts)
        return [pair[0] for pair in by_slug.values()]


@dataclass(frozen=True)
class ObjectStat:
    """Metadata about an object stored by a storage backend."""

    key: str
    path: str
    size_bytes: int
    sha256: str
    modified_at: str


class LocalStorage:
    """Filesystem-backed object storage using POSIX-style keys."""

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.root = ensure_dir(root).resolve()

    def path_for(self, key: str) -> Path:
        """Return the absolute path for a storage key.

        Args:
            key: The storage key.

        Returns:
            Path: The absolute path.

        Raises:
            StorageError: If the key escapes the storage root.
        """
        normalized_key = self.normalize_key(key)
        # normalize_key guarantees no '..' and no absolute paths, so joining
        # to self.root (already resolved) always stays within the root.
        # resolve() is intentionally omitted: it would follow symlinks and
        # could return a path outside self.root for junction-mounted dirs,
        # which is a legitimate user configuration (not a security issue here
        # since keys are always generated from internal FTP listings).
        target = self.root / Path(normalized_key)
        if not target.is_relative_to(self.root):
            raise StorageError(f"Storage key escapes root: {key}")
        return target

    def normalize_key(self, key: str) -> str:
        """Normalize and validate an object key.

        Args:
            key: The storage key to normalize.

        Returns:
            str: The normalized key.

        Raises:
            StorageError: If the key is empty or invalid.
        """
        if not key or key.strip() == "":
            raise StorageError("Storage key cannot be empty")
        normalized = PurePosixPath(key.replace("\\", "/"))
        if normalized.is_absolute() or ".." in normalized.parts:
            raise StorageError(f"Invalid storage key: {key}")
        return normalized.as_posix()

    def exists(self, key: str) -> bool:
        """Return True if a key exists and is a file.

        Args:
            key: The storage key.

        Returns:
            bool: True if the key exists as a file, False otherwise.
        """
        return self.path_for(key).is_file()

    def read_bytes(self, key: str) -> bytes:
        """Read an object as bytes.

        Args:
            key: The storage key.

        Returns:
            bytes: The content of the object.

        Raises:
            StorageError: If the object cannot be read.
        """
        path = self.path_for(key)
        try:
            return path.read_bytes()
        except OSError as exc:
            raise StorageError(f"Could not read object: {key}") from exc

    def read_text(self, key: str, *, encoding: str = "utf-8") -> str:
        """Read an object as text.

        Args:
            key: The storage key.
            encoding: The text encoding.

        Returns:
            str: The text content of the object.

        Raises:
            StorageError: If the object cannot be read.
        """
        path = self.path_for(key)
        try:
            return path.read_text(encoding=encoding)
        except OSError as exc:
            raise StorageError(f"Could not read object: {key}") from exc

    def write_bytes(self, key: str, content: bytes) -> ObjectStat:
        """Write bytes atomically and return object metadata.

        Args:
            key: The storage key.
            content: The bytes to write.

        Returns:
            ObjectStat: The metadata of the written object.
        """
        path = write_bytes_atomic(self.path_for(key), content)
        return self.stat(self._key_from_path(path))

    def write_text(
        self,
        key: str,
        content: str,
        *,
        encoding: str = "utf-8",
    ) -> ObjectStat:
        """Write text atomically and return object metadata.

        Args:
            key: The storage key.
            content: The text to write.
            encoding: The text encoding.

        Returns:
            ObjectStat: The metadata of the written object.
        """
        path = write_text_atomic(self.path_for(key), content, encoding=encoding)
        return self.stat(self._key_from_path(path))

    def delete(self, key: str, *, missing_ok: bool = True) -> None:
        """Delete an object.

        Args:
            key: The storage key.
            missing_ok: If True, do not raise an error if the object is missing.

        Raises:
            StorageError: If the object cannot be deleted.
        """
        path = self.path_for(key)
        try:
            path.unlink(missing_ok=missing_ok)
        except OSError as exc:
            raise StorageError(f"Could not delete object: {key}") from exc

    def list(self, prefix: str = "") -> list[str]:
        """List object keys under a prefix.

        Args:
            prefix: The prefix to list objects under.

        Returns:
            list[str]: A list of object keys.

        Raises:
            StorageError: If the objects cannot be listed.
        """
        base = self.path_for(prefix) if prefix else self.root
        if not base.exists():
            return []
        if base.is_file():
            return [self._key_from_path(base)]
        try:
            keys = [
                self._key_from_path(path)
                for path in base.rglob("*")
                if path.is_file()
                # left behind by an extraction that was killed
                and not any(
                    part.startswith(_STAGING_PREFIX)
                    for part in path.relative_to(base).parts
                )
            ]
        except OSError as exc:
            raise StorageError(f"Could not list objects: {prefix}") from exc
        return sorted(keys)

    def stat(self, key: str) -> ObjectStat:
        """Return object metadata.

        Args:
            key: The storage key.

        Returns:
            ObjectStat: The metadata of the object.

        Raises:
            StorageError: If the object cannot be stated or is not a file.
        """
        path = self.path_for(key)
        try:
            raw_stat = path.stat()
        except OSError as exc:
            raise StorageError(f"Could not stat object: {key}") from exc
        if not path.is_file():
            raise StorageError(f"Object is not a file: {key}")
        return ObjectStat(
            key=self._key_from_path(path),
            path=str(path),
            size_bytes=raw_stat.st_size,
            sha256=sha256_file(path),
            modified_at=isoformat_utc(
                datetime.fromtimestamp(raw_stat.st_mtime, tz=UTC)
            ),
        )

    def _key_from_path(self, path: Path) -> str:
        relative = path.resolve().relative_to(self.root)
        return relative.as_posix()


ExpectedFormat = Literal[
    "zip",
    "xlsx",
    "7z",
    "rar",
    "gz",
    "zst",
    "parquet",
    "pdf",
    "dbc",
    "dbf",
    "csv",
    "txt",
    "json",
    "ndjson",
    "xml",
    "html",
]


def validate_payload_signature(
    source: Path | bytes | bytearray | memoryview,
    expected_format: ExpectedFormat,
    *,
    min_bytes: int = 1,
) -> None:
    """Valida assinatura mágica, rejeita HTML/WAF em HTTP 200 e checa integridade."""
    import io
    import zipfile

    from .exceptions import InvalidPayloadSignatureError

    if isinstance(source, (str, Path)):
        p = Path(source)
        if not p.is_file():
            raise FileNotFoundError(f"Arquivo não encontrado para validação: {p}")
        size = p.stat().st_size
        if size < min_bytes:
            raise InvalidPayloadSignatureError(
                f"Tamanho do arquivo ({size} B) inferior ao mínimo ({min_bytes} B)"
            )
        with open(p, "rb") as f:
            header = f.read(512)
        if expected_format == "parquet":
            with open(p, "rb") as f:
                if size >= 4:
                    f.seek(-4, os.SEEK_END)
                    footer = f.read(4)
                else:
                    footer = b""
        else:
            footer = b""
    elif isinstance(source, (bytes, bytearray, memoryview)):
        raw = bytes(source)
        size = len(raw)
        if size < min_bytes:
            raise InvalidPayloadSignatureError(
                f"Tamanho do payload ({size} B) inferior ao mínimo ({min_bytes} B)"
            )
        header = raw[:512]
        footer = raw[-4:] if size >= 4 else b""
    else:
        raise TypeError(f"source deve ser Path ou bytes, obtido {type(source)}")

    # 1. Anti-Soft-200 HTML e marcadores de WAF / Firewall
    if expected_format != "html":
        clean_header = header
        if clean_header.startswith(b"\xef\xbb\xbf"):
            clean_header = clean_header[3:]
        clean_header = clean_header.lstrip()
        ascii_text = clean_header.decode("ascii", errors="ignore").lower()

        html_starts = ("<!doctype html", "<html", "<head", "<body", "<script")
        if any(ascii_text.startswith(h) for h in html_starts):
            preview = ascii_text[:120].strip()
            raise InvalidPayloadSignatureError(
                f"Esperado formato {expected_format!r}, "
                f"mas recebida página HTML: {preview!r}"
            )

        waf_markers = (
            "the requested url was rejected",
            "access denied",
            "attention required! | cloudflare",
            "serviço em manutenção",
            "servico em manutencao",
            "sistema temporariamente indisponível",
            "sistema temporariamente indisponivel",
            "request rejected",
        )
        for marker in waf_markers:
            if marker in ascii_text:
                preview = ascii_text[:120].strip()
                raise InvalidPayloadSignatureError(
                    f"Esperado formato {expected_format!r}, "
                    f"mas recebido bloqueio WAF: {preview!r}"
                )

    # 2. Magic bytes estritos por formato
    if expected_format in ("zip", "xlsx"):
        if not (header.startswith(b"PK\x03\x04") or header.startswith(b"PK\x05\x06")):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida {expected_format!r}: obtido {header[:4]!r}"
            )
        try:
            if isinstance(source, (str, Path)):
                is_valid = zipfile.is_zipfile(source)
            else:
                is_valid = zipfile.is_zipfile(io.BytesIO(bytes(source)))
            if not is_valid:
                raise InvalidPayloadSignatureError(
                    f"Arquivo {expected_format!r} corrompido ou truncado: "
                    "EOCD não encontrado"
                )
        except Exception as exc:
            if isinstance(exc, InvalidPayloadSignatureError):
                raise
            raise InvalidPayloadSignatureError(
                f"Arquivo {expected_format!r} corrompido ou truncado: {exc}"
            ) from exc

    elif expected_format == "7z":
        if not header.startswith(b"7z\xbc\xaf\x27\x1c"):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida para '7z': obtido {header[:6]!r}"
            )

    elif expected_format == "rar":
        if not header.startswith(b"Rar!\x1a\x07"):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida para 'rar': obtido {header[:8]!r}"
            )

    elif expected_format == "gz":
        if not header.startswith(b"\x1f\x8b"):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida para 'gz': obtido {header[:2]!r}"
            )

    elif expected_format == "zst":
        if not header.startswith(b"\x28\xb5\x2f\xfd"):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida para 'zst': obtido {header[:4]!r}"
            )

    elif expected_format == "parquet":
        if not header.startswith(b"PAR1"):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida no header Parquet: obtido {header[:4]!r}"
            )
        if footer != b"PAR1":
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida no footer Parquet: obtido {footer!r}"
            )

    elif expected_format == "pdf":
        if not header.startswith(b"%PDF-"):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida para PDF: obtido {header[:5]!r}"
            )

    elif expected_format in ("json", "ndjson"):
        clean = header
        if clean.startswith(b"\xef\xbb\xbf"):
            clean = clean[3:]
        clean = clean.lstrip()
        first = clean[:1]
        if first not in (b"{", b"["):
            raise InvalidPayloadSignatureError(
                f"Assinatura inválida para {expected_format!r}: obtido {first!r}"
            )

    elif expected_format == "dbc":
        if size < 4:
            raise InvalidPayloadSignatureError(f"Arquivo DBC muito curto: {size} bytes")

    elif expected_format == "dbf":
        if size < 32:
            raise InvalidPayloadSignatureError(f"Arquivo DBF muito curto: {size} bytes")


_EXPECTED_FORMAT_BY_SUFFIX: dict[str, ExpectedFormat] = {
    ".zip": "zip",
    ".xlsx": "xlsx",
    ".7z": "7z",
    ".rar": "rar",
    ".gz": "gz",
    ".zst": "zst",
    ".parquet": "parquet",
    ".pdf": "pdf",
    ".dbc": "dbc",
    ".dbf": "dbf",
    ".csv": "csv",
    ".tsv": "csv",
    ".txt": "txt",
    ".json": "json",
    ".ndjson": "ndjson",
    ".jsonl": "ndjson",
    ".xml": "xml",
    ".html": "html",
    ".htm": "html",
}


def expected_format_for_path(
    path_or_name: str | os.PathLike[str],
) -> ExpectedFormat | None:
    """Infer the expected payload format from a filename extension.

    The ``@YYYYMMDD``/``@YYYYMMDDTHHMMSS`` vintage stamp does not interfere:
    ``Path.suffix`` always resolves to the extension after the last dot
    (``slug_2024@20240315.csv`` → ``.csv``). Unknown extensions return
    ``None`` so callers can safely skip signature validation instead of
    guessing (and wrongly rejecting) a payload.

    Args:
        path_or_name: A filename or path whose extension names the format.

    Returns:
        ExpectedFormat | None: The format, or ``None`` when the extension is
        not recognized.
    """
    suffix = Path(path_or_name).suffix.lower()
    return _EXPECTED_FORMAT_BY_SUFFIX.get(suffix)
