"""FTP helpers for data clients."""

from __future__ import annotations

import contextlib
import dataclasses
import datetime as dt
import ftplib
import logging
import os
import posixpath
import re
import socket as _socket
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # evita ciclo pesado (http importa httpx2)
    from .http import ProgressCallback

from .dates import isoformat_utc
from .exceptions import CorruptPayloadError, FetchError
from .files import check_payload, ensure_parent, write_stream_atomic
from .logging import get_logger, log_step
from .manifests import (
    DownloadManifest,
    ModifiedSource,
    SourceMetadata,
    enrich_sidecar_source_meta,
    has_source_metadata,
    manifest_sidecar_path,
    parse_remote_datetime,
    read_sidecar_source_meta,
    write_manifest_sidecar,
)
from .retry import RetryError, exponential_delay, retry_call

_logger = get_logger(__name__)

# Errors that warrant a retry (excludes error_perm which is a permanent 5xx).
FTP_TRANSIENT_ERRORS: tuple[type[BaseException], ...] = (
    ftplib.error_temp,
    ftplib.error_proto,
    EOFError,
    OSError,  # superclass of ConnectionResetError, BrokenPipeError, TimeoutError
    # O PDET já entregou trechos trocados num 7z que, baixado de novo, veio íntegro.
    CorruptPayloadError,
)

# IIS/Windows DOS-style LIST line, e.g.:
#   "04-21-26  09:00AM       123456789 arquivo.csv"
#   "10-02-02  03:31PM       <DIR>          docs"
_IIS_LINE_RE = re.compile(
    r"^(?P<date>\d{2}-\d{2}-\d{2})\s+"
    r"(?P<time>\d{1,2}:\d{2})(?P<ampm>AM|PM)\s+"
    r"(?P<size><DIR>|\d+)\s+"
    r"(?P<name>.*)$",
    re.IGNORECASE,
)

# UNIX ls -l style LIST line, e.g.:
#   "-rw-r--r-- 1 ftp ftp 123456789 Apr 21 09:00 arquivo.csv"
_UNIX_LINE_RE = re.compile(
    r"^(?P<perm>[-dlbcps][rwxstT-]{9})\s+\d+\s+\S+\s+\S+\s+"
    r"(?P<size>\d+)\s+(?P<month>[A-Z][a-z]{2})\s+"
    r"(?P<day>\d{1,2})\s+(?P<year_or_time>\d{4}|\d{1,2}:\d{2})\s+"
    r"(?P<name>.*)$",
)

_MONTHS = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}


def _recent_ls_datetime(
    month: int, day: int, hour: int, minute: int, now: dt.datetime
) -> dt.datetime:
    """Resolve o ano de um ``ls -l`` que traz hora em vez de ano.

    O ``ls`` só mostra a hora para arquivos de até ~6 meses: o instante
    pertence ao ano de ``now`` e, se cair no futuro, ao ano anterior. Datas
    que não existem num ano (29/02 fora de ano bissexto) recuam até o ano em
    que existem.
    """
    year = now.year
    for _ in range(9):  # 29/02 existe pelo menos a cada 8 anos
        try:
            candidate = dt.datetime(year, month, day, hour, minute)
        except ValueError:
            year -= 1
            continue
        if candidate > now:
            year -= 1
            continue
        return candidate
    raise ValueError(f"data inválida na listagem: {month:02d}-{day:02d}")


def parse_ftp_list_line(
    line: str, *, now: dt.datetime | None = None
) -> tuple[str, int, dt.datetime] | None:
    """Parse one raw FTP ``LIST`` line into (filename, size, modified).

    Handles both legacy IIS/Windows DOS-style listings (``MM-DD-YY  HH:MMAM
    SIZE NAME``, where size is ``<DIR>`` for directories) and UNIX ``ls -l``
    style listings (permission string, size, month, day, year-or-time, name).

    Args:
        line: Raw line as returned by ``ftplib`` LIST/retrlines.
        now: Clock used to resolve the year of UNIX lines that carry a
            time-of-day instead of a year. Defaults to the current local
            time; pass a fixed value to make the result deterministic.

    Returns:
        tuple[str, int, dt.datetime] | None: ``(filename, size_bytes,
        modified_dt)`` for regular files, or ``None`` for directories,
        device/link entries and empty or unrecognizable lines.
    """
    stripped = line.strip()
    if not stripped:
        return None

    if match := _IIS_LINE_RE.match(stripped):
        raw_dt = dt.datetime.strptime(
            f"{match['date']} {match['time']}{match['ampm'].upper()}",
            "%m-%d-%y %I:%M%p",
        )
        if match["size"].upper() == "<DIR>":
            return None
        name = match["name"].strip()
        return (name, int(match["size"]), raw_dt) if name else None

    if match := _UNIX_LINE_RE.match(stripped):
        permissions = match["perm"]
        if permissions[0] != "-":
            return None  # d/l/c/b/p/s: directory, link, device, fifo...
        month = _MONTHS.get(match["month"].lower())
        if month is None:
            return None  # three letters, but not a month name: unrecognizable
        day = int(match["day"])
        year_slot = match["year_or_time"]
        if ":" in year_slot:
            hour, minute = (int(value) for value in year_slot.split(":", 1))
            # ls shows the year only for files older than ~6 months; recent
            # files carry a time-of-day instead. A time-of-day that lands in
            # the future therefore belongs to last year.
            raw_dt = _recent_ls_datetime(
                month, day, hour, minute, now if now is not None else dt.datetime.now()
            )
        else:
            raw_dt = dt.datetime(int(year_slot), month, day)
        name = match["name"].strip()
        return (name, int(match["size"]), raw_dt) if name else None

    return None


def ftp_connect(
    host: str,
    *,
    user: str = "anonymous",
    passwd: str = "",
    encoding: str = "latin-1",
    timeout: float = 60.0,
    attempts: int = 3,
    base_delay: float = 2.0,
    max_delay: float = 30.0,
    jitter: float = 1.0,
) -> ftplib.FTP:
    """Open an FTP connection with exponential backoff retry.

    Args:
        host: The FTP host.
        user: The FTP user.
        passwd: The FTP password.
        encoding: The encoding to use.
        timeout: The timeout in seconds.
        attempts: Number of attempts.
        base_delay: Base delay for retry.
        max_delay: Maximum delay for retry.
        jitter: Jitter for retry.

    Returns:
        ftplib.FTP: The connected FTP object.

    Raises:
        FetchError: If the connection fails after all attempts.
    """
    last_exc: BaseException | None = None
    for attempt in range(1, attempts + 1):
        try:
            ftp = ftplib.FTP(host, timeout=timeout, encoding=encoding)
            ftp.login(user, passwd)
            return ftp
        except FTP_TRANSIENT_ERRORS as exc:
            last_exc = exc
            if attempt == attempts:
                break
            time.sleep(
                exponential_delay(
                    attempt, base_delay=base_delay, max_delay=max_delay, jitter=jitter
                )
            )
    raise FetchError(
        f"Could not connect to {host} after {attempts} attempts"
    ) from last_exc


class MonitoredFTP(ftplib.FTP):
    """ftplib.FTP com idle-timeout e interrupção de transferência de dados.

    Rastreia o data socket durante ``retrbinary()`` para permitir:

    - Interrupção imediata via :meth:`interrupt_transfer` (útil em workers com
      mecanismo de kill).
    - Watchdog thread que aborta transferências travadas após ``idle_timeout``
      segundos sem bytes recebidos.
    - TCP keepalive ativado automaticamente no socket de controle.
    """

    def __init__(self, *args, idle_timeout: float = 90.0, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.idle_timeout = idle_timeout
        self._data_conn: _socket.socket | None = None

    def connect(self, host="", port=0, timeout=None, source_address=None):
        result = super().connect(host, port, timeout, source_address)
        with contextlib.suppress(OSError):
            if self.sock is not None:
                self.sock.setsockopt(_socket.SOL_SOCKET, _socket.SO_KEEPALIVE, 1)
        return result

    def interrupt_transfer(self) -> None:
        """Fecha o data socket para interromper um ``retrbinary()`` em andamento.

        Returns:
            None
        """
        conn = self._data_conn
        if conn is not None:
            with contextlib.suppress(OSError):
                conn.shutdown(_socket.SHUT_RDWR)

    def retrbinary(self, cmd: str, callback, blocksize: int = 8192, rest=None) -> str:
        """Como ``FTP.retrbinary``, mas com watchdog de idle-timeout.

        Args:
            cmd: O comando FTP.
            callback: Função para chamar com os dados recebidos.
            blocksize: Tamanho do bloco.
            rest: Onde reiniciar.

        Returns:
            str: A resposta FTP.
        """
        last_chunk = [time.monotonic()]
        stop_event = threading.Event()

        def _watchdog() -> None:
            while not stop_event.wait(timeout=5.0):
                if time.monotonic() - last_chunk[0] > self.idle_timeout:
                    _logger.warning(
                        "FTP transfer stalled (%.0f s sem dados), interrompendo.",
                        self.idle_timeout,
                    )
                    self.interrupt_transfer()
                    return

        self.voidcmd("TYPE I")
        with self.transfercmd(cmd, rest) as conn:
            self._data_conn = conn
            wdog = threading.Thread(target=_watchdog, daemon=True)
            wdog.start()
            try:
                while True:
                    data = conn.recv(blocksize)
                    if not data:
                        break
                    last_chunk[0] = time.monotonic()
                    callback(data)
            finally:
                self._data_conn = None
                stop_event.set()
                wdog.join(timeout=2.0)
        return self.voidresp()


def _parse_mdtm(reply: str) -> dt.datetime | None:
    """Parse an ``MDTM`` reply (``213 YYYYMMDDHHMMSS[.fff]``) into UTC.

    RFC 3659 defines ``MDTM`` in UTC. Returns ``None`` for anything that is
    not a well-formed reply (the caller then treats the date as unknown).
    """
    parts = reply.split()
    if len(parts) < 2:
        return None
    try:
        return dt.datetime.strptime(parts[1].split(".")[0], "%Y%m%d%H%M%S").replace(
            tzinfo=dt.UTC
        )
    except ValueError:
        return None


def _query_mdtm(ftp: Any, path: str) -> dt.datetime | None:
    """``MDTM`` of ``path`` as an aware UTC datetime; ``None`` on any failure."""
    try:
        return _parse_mdtm(ftp.sendcmd(f"MDTM {path}"))
    except Exception:
        return None


def _query_size(ftp: Any, path: str, *, binary: bool = False) -> int | None:
    """``SIZE`` of ``path`` (best effort); ``None`` when unknown or zero.

    ``binary`` sends ``TYPE I`` first: many servers refuse ``SIZE`` in ASCII
    mode.
    """
    if binary:
        with contextlib.suppress(Exception):
            ftp.voidcmd("TYPE I")
    try:
        size = ftp.size(path)
        return (int(size) or None) if size is not None else None
    except Exception:
        return None


def _query_list(ftp: Any, path: str) -> tuple[int, dt.datetime] | None:
    """Size and date of ``path`` from a ``LIST`` (the fallback when ``MDTM`` fails).

    The date is the listing's wall clock, which carries no timezone and has
    minute (IIS) or day/minute (UNIX) precision; it is returned as an aware
    datetime *assuming UTC*. Callers record it with
    ``modified_source="list"`` so the lower precision is explicit. ``None``
    when the command fails or no line identifies ``path``.
    """
    lines: list[str] = []
    try:
        ftp.retrlines(f"LIST {path}", lines.append)
    except Exception:
        return None
    entries = []
    for line in lines:
        try:
            parsed = parse_ftp_list_line(line)
        except ValueError:
            parsed = None
        if parsed is not None:
            entries.append(parsed)
    wanted = posixpath.basename(path.rstrip("/"))
    chosen = next(
        (e for e in entries if posixpath.basename(e[0]) == wanted),
        entries[0] if len(entries) == 1 else None,
    )
    if chosen is None:
        return None
    _, size, modified = chosen
    return size, modified.replace(tzinfo=dt.UTC)


def _ftp_source_meta(
    *,
    mdtm: dt.datetime | None,
    listed: tuple[int, dt.datetime] | None,
    size: int | None,
    source_modified: dt.datetime | None,
    modified_source: str | None,
    remote_modified: dt.datetime | None,
    remote_size: int | None,
) -> SourceMetadata:
    """Combine what the server answered with what the caller already knew.

    Date precedence: ``MDTM`` (server, UTC) > the caller's ``source_modified``
    > the caller's ``remote_modified`` (from its listing, ``"list"`` unless it
    says otherwise) > this client's own ``LIST``. The size comes from ``SIZE``,
    then ``LIST``, then the caller's ``remote_size``.

    A date is never labelled ``coleta`` ("there is no date"): for
    ``remote_modified`` a ``coleta`` label becomes ``list``; for
    ``source_modified``, whose origin the client cannot guess, it is dropped
    (unlabelled).
    """
    modified: dt.datetime | None
    origin: str | None
    if mdtm is not None:
        modified, origin = mdtm, ModifiedSource.MDTM.value
    elif source_modified is not None:
        modified, origin = source_modified, modified_source
        if origin == ModifiedSource.COLETA.value:
            origin = None
    elif remote_modified is not None:
        modified = remote_modified
        origin = ModifiedSource.LIST.value
        if modified_source and modified_source != ModifiedSource.COLETA.value:
            origin = modified_source
    elif listed is not None:
        modified, origin = listed[1], ModifiedSource.LIST.value
    else:
        modified, origin = None, modified_source
    if modified is not None and modified.tzinfo is None:
        modified = modified.replace(tzinfo=dt.UTC)
    if size is None and listed is not None:
        size = listed[0]
    if size is None:
        size = remote_size
    return SourceMetadata(
        last_modified=isoformat_utc(modified) if modified is not None else None,
        modified_source=origin,
        content_length=size or None,
    )


# Margem aplicada ao ``fetched_at`` quando o manifesto não guardou o ``MDTM``
# (manifestos antigos): um servidor cujo ``MDTM`` vem em hora local pode
# mostrar uma troca recente "mais velha" que o instante do download. Dentro
# desta janela o arquivo é baixado de novo (custo: uma rebaixa por arquivo).
FETCHED_AT_MARGIN = dt.timedelta(days=1)


def _ftp_manifest_matches(
    manifest: DownloadManifest,
    *,
    remote_size: int | None,
    remote_modified: dt.datetime | None,
) -> bool:
    """Retenção só do sidecar no FTP: o remoto é o mesmo que o manifesto descreve?

    Mais estrita que a regra do HTTP (``manifest_matches_remote``), porque o
    ``MDTM`` é a única prova de versão (não há ``ETag``). Conservadora: o que
    faltar responde ``False`` (o chamador baixa).

    - O tamanho remoto tem de ser conhecido e igual a ``size_bytes``.
    - A data remota tem de ser conhecida.
    - Se o manifesto traz o ``MDTM`` gravado pelo próprio FTP
      (``source_meta.last_modified`` com ``modified_source`` ``mdtm`` ou
      ausente; data de outra procedência não conta), a data tem de ser **igual** (``!=``
      baixa, também a mais velha: cópia que preserva o ``mtime`` antigo com
      conteúdo novo). A comparação é em segundos.
    - Se só há ``fetched_at`` (manifestos antigos), a data remota tem de ser
      não mais nova que ``fetched_at`` menos ``FETCHED_AT_MARGIN``.
    """
    if remote_size is None or remote_size != manifest.size_bytes:
        return False
    if remote_modified is None:
        return False
    if remote_modified.tzinfo is None:
        remote_modified = remote_modified.replace(tzinfo=dt.UTC)
    remote_modified = remote_modified.replace(microsecond=0)
    source_meta = manifest.source_meta
    # The recorded date is comparable by equality only when it came from the
    # server's own MDTM (or predates the label, when MDTM was the only source).
    # A catalogue, LIST or caller-supplied date would never equal the MDTM, and
    # the file would be re-downloaded forever: those use the ``fetched_at`` rule.
    recorded = (
        parse_remote_datetime(source_meta.last_modified)
        if source_meta is not None
        and source_meta.last_modified
        and source_meta.modified_source in (None, ModifiedSource.MDTM.value)
        else None
    )
    if recorded is not None:
        return remote_modified == recorded.replace(microsecond=0)
    fetched_at = parse_remote_datetime(manifest.fetched_at)
    if fetched_at is None:
        return False
    return remote_modified <= fetched_at - FETCHED_AT_MARGIN


class FtpClient:
    """Small FTP client wrapper around ``ftplib``."""

    def __init__(
        self,
        host: str,
        *,
        user: str = "anonymous",
        passwd: str = "",
        encoding: str = "latin-1",
        timeout: float = 60.0,
        attempts: int = 3,
        retry_base_delay: float = 2.0,
        retry_max_delay: float = 60.0,
        retry_jitter: float = 1.0,
        logger: logging.Logger | None = None,
    ) -> None:
        self.host = host
        self.user = user
        self.passwd = passwd
        self.encoding = encoding
        self.timeout = timeout
        self.attempts = attempts
        self.retry_base_delay = retry_base_delay
        self.retry_max_delay = retry_max_delay
        self.retry_jitter = retry_jitter
        self.logger = logger or get_logger(__name__)

    def _retry(self, func: Any) -> Any:
        return retry_call(
            func,
            attempts=self.attempts,
            base_delay=self.retry_base_delay,
            max_delay=self.retry_max_delay,
            jitter=self.retry_jitter,
            retry_exceptions=FTP_TRANSIENT_ERRORS,
        )

    def _open(self) -> ftplib.FTP:
        return ftp_connect(
            self.host,
            user=self.user,
            passwd=self.passwd,
            encoding=self.encoding,
            timeout=self.timeout,
            attempts=self.attempts,
            base_delay=self.retry_base_delay,
            max_delay=self.retry_max_delay,
            jitter=self.retry_jitter,
        )

    @contextlib.contextmanager
    def _connected(self) -> Iterator[ftplib.FTP]:
        """Abre conexão FTP cujo `quit()` de saída nunca mascara o resultado.

        Exceções do corpo do `with` propagam intactas; só falhas do `quit()`
        final são suprimidas (servidores como o IIS derrubam a conexão de
        controle após o RETR com `550 network name no longer available` —
        o download já íntegro não pode virar `FetchError` por isso).
        """
        ftp = self._open()
        try:
            yield ftp
        except BaseException:
            with contextlib.suppress(Exception):
                ftp.close()
            raise
        else:
            try:
                ftp.quit()
            except Exception:
                with contextlib.suppress(Exception):
                    ftp.close()

    def _sidecar_check(
        self,
        url: str,
        target: Path,
        *,
        remote_size: int | None = None,
        remote_modified: dt.datetime | None = None,
    ) -> tuple[bool, int | None, dt.datetime | None]:
        """Sidecar-only retention: ``(current, size, mdtm)``.

        ``current`` is the freshness verdict described in
        :meth:`_sidecar_is_current`. ``size`` and ``mdtm`` are what the probe
        connection learned from the server (``None`` when the caller's
        ``remote_*`` values were used and no connection was opened), so the
        caller can enrich the sidecar with them.
        """
        sidecar = manifest_sidecar_path(target)
        try:
            if not sidecar.exists():
                return False, None, None
            manifest = DownloadManifest.read_json(sidecar)
        except (AttributeError, OSError, TypeError, ValueError):
            return False, None, None
        probed_size: int | None = None
        probed_mdtm: dt.datetime | None = None
        if remote_size is None and remote_modified is None:
            try:
                with self._connected() as ftp:
                    ftp.voidcmd("TYPE I")  # SIZE em ASCII pode divergir/recusar
                    size = ftp.size(url)
                    remote_size = int(size) if size is not None else None
                    remote_modified = _parse_mdtm(ftp.sendcmd(f"MDTM {url}"))
                    probed_size, probed_mdtm = remote_size, remote_modified
            except Exception:
                return False, None, None
        current = _ftp_manifest_matches(
            manifest, remote_size=remote_size, remote_modified=remote_modified
        )
        return current, probed_size, probed_mdtm

    def _sidecar_is_current(
        self,
        url: str,
        target: Path,
        *,
        remote_size: int | None = None,
        remote_modified: dt.datetime | None = None,
    ) -> bool:
        """Sidecar-only retention: judge freshness without the raw file.

        Used when ``target`` is absent but ``<target>.manifest.json`` is
        present and readable. Applies :func:`_ftp_manifest_matches` (see it for
        the per-field criteria). When the caller already knows the remote
        ``remote_size`` / ``remote_modified`` (e.g. from the directory
        listing) they are used as given and **no connection is opened**; a
        missing one counts as unknown (download). Otherwise one connection
        asks the server for ``SIZE`` (after ``TYPE I``) and ``MDTM``.
        Conservative: a missing/corrupt sidecar, a server without ``SIZE`` or
        ``MDTM``, or any error answers ``False`` and the caller downloads.
        """
        return self._sidecar_check(
            url, target, remote_size=remote_size, remote_modified=remote_modified
        )[0]

    def _enrich_sidecar(
        self, target: Path, build: Callable[[], SourceMetadata]
    ) -> None:
        """Fill the existing sidecar's absent ``source_meta``; never raises.

        ``build`` runs inside the guard too: an enrichment problem must never
        turn a fresh file into a re-download.
        """
        try:
            source_meta = build()
            if has_source_metadata(source_meta) and enrich_sidecar_source_meta(
                target, source_meta
            ):
                self.logger.debug("Enriched source metadata of %s", target.name)
        except Exception as exc:
            self.logger.warning(
                "Could not enrich the sidecar of %s: %s", target.name, exc
            )

    @staticmethod
    def _size_to_record(
        ftp: Any, url: str, target: Path, *, remote_size: int | None
    ) -> int | None:
        """``SIZE`` to enrich an existing sidecar with, or ``None`` (not asked).

        Asked only once per sidecar: never when the caller passed
        ``remote_size``, when there is no sidecar, when it already has a
        ``content_length``, or when it was already enriched (it has a
        ``modified_source``). The last rule is what stops a server that refuses
        ``SIZE`` from costing ``TYPE I`` + ``SIZE`` on every run.
        """
        if remote_size is not None or not manifest_sidecar_path(target).exists():
            return None
        known = read_sidecar_source_meta(target)
        if known is not None and (known.content_length or known.modified_source):
            return None
        return _query_size(ftp, url, binary=True)

    def download_with_manifest(
        self,
        url: str,
        target_path: str | Path,
        *,
        source_id: str,
        dataset_id: str,
        producer: str,
        force: bool = False,
        metadata: dict[str, Any] | None = None,
        progress: ProgressCallback | None = None,
        remote_size: int | None = None,
        remote_modified: dt.datetime | None = None,
        source_modified: dt.datetime | None = None,
        modified_source: str | None = None,
    ) -> Path:
        """Download a file from FTP; freshness check, streaming write, and manifest.

        Args:
            url: The remote file URL/path.
            target_path: The local path to download to.
            source_id: The source identifier.
            dataset_id: The dataset identifier.
            producer: The producer name.
        force: Whether to force download even if fresh.
        metadata: Additional metadata.
        progress: Progress callback function `(downloaded, total)` — mesmo
            contrato de `ProgressCallback` do HTTP (`total=0` se desconhecido).
        remote_size, remote_modified: tamanho e data que o chamador já tem da
            listagem. Quando vierem (um dos dois basta para ligar o modo), a
            retenção só do sidecar os compara com o manifesto **sem abrir
            conexão de sondagem**; o que faltar conta como desconhecido
            (baixa). `remote_modified` deve estar em **UTC** (datetime
            aware; naive é tomado como UTC): quem tem a data do `LIST` do
            IIS, que vem em hora local, precisa convertê-la antes. Só afeta
            o caso arquivo ausente + manifesto presente (a decisão de
            frescor); mas, quando não houver ``MDTM``, o que o chamador
            trouxe (``remote_modified``, ``remote_size``) também é gravado
            no ``source_meta``.
        source_modified, modified_source: data de origem que o chamador já
            conhece (catálogo, API), com a procedência. É usada só quando o
            servidor não responde ``MDTM``: **o ``MDTM`` do servidor vence**.
            Sem ``MDTM`` nem esta data, o cliente tenta o ``LIST`` do
            arquivo (``modified_source="list"``).

        O ``source_meta`` do sidecar guarda ``last_modified`` (ISO 8601 UTC)
        com sua procedência em ``modified_source`` (``"mdtm"``, ``"list"`` ou
        a do chamador) e ``content_length`` (``SIZE``, ou ``LIST``, ou
        ``remote_size``). O ``MDTM`` é UTC (RFC 3659) e assim é tratado,
        inclusive no ``mtime`` do arquivo. Nos ramos "arquivo existente e
        atual" e "só sidecar atual", o sidecar existente é completado com
        esses campos (atomicamente, sem tocar em ``sha256`` nem no resto) em
        vez de ficar como estava; valores já gravados não são sobrescritos.

        Returns:
            Path: The path to the downloaded file.
        """
        target = Path(target_path)
        ensure_parent(target)
        with log_step(
            self.logger, "ftp-download-with-manifest", host=self.host, path=url
        ):
            # Freshness probe — any failure falls through to download.
            if not force and target.exists():
                fresh: tuple[dt.datetime, int | None] | None = None
                with contextlib.suppress(Exception):
                    with self._connected() as ftp:
                        remote_dt = _parse_mdtm(ftp.sendcmd(f"MDTM {url}"))
                        if remote_dt is None:
                            raise ValueError("unparseable MDTM reply")
                        if target.stat().st_mtime >= (remote_dt.timestamp() - 1):
                            fresh = (
                                remote_dt,
                                self._size_to_record(
                                    ftp, url, target, remote_size=remote_size
                                ),
                            )
                if fresh is not None:
                    # The verdict is out of the guard above: nothing the
                    # enrichment does can make this file be downloaded again.
                    self.logger.debug("File is up to date: %s", target.name)
                    self._enrich_sidecar(
                        target,
                        lambda: _ftp_source_meta(
                            mdtm=fresh[0],
                            listed=None,
                            size=fresh[1],
                            source_modified=source_modified,
                            modified_source=modified_source,
                            remote_modified=remote_modified,
                            remote_size=remote_size,
                        ),
                    )
                    return target
            elif not force:
                current, probed_size, probed_mdtm = self._sidecar_check(
                    url,
                    target,
                    remote_size=remote_size,
                    remote_modified=remote_modified,
                )
                if current:
                    # Sidecar-only retention: the raw file is gone, the sidecar
                    # attests the remote is unchanged. Nothing is (re)created.
                    self.logger.debug(
                        "File (ephemeral) is up to date via manifest: %s",
                        target.name,
                    )
                    self._enrich_sidecar(
                        target,
                        lambda: _ftp_source_meta(
                            mdtm=probed_mdtm,
                            listed=None,
                            size=probed_size,
                            source_modified=source_modified,
                            modified_source=modified_source,
                            remote_modified=remote_modified,
                            remote_size=remote_size,
                        ),
                    )
                    return target

            outcome: dict[str, Any] = {}

            def _attempt() -> None:
                with self._connected() as ftp:
                    # MDTM antes do RETR: se o arquivo mudar no meio, o manifesto
                    # fica com a data velha e o conteúdo novo (rebaixa na
                    # próxima), nunca a data nova com o conteúdo velho.
                    for key in ("mdtm", "listed", "size"):
                        outcome.pop(key, None)
                    outcome["mdtm"] = _query_mdtm(ftp, url)
                    try:
                        # Total best-effort (SIZE pode não existir no servidor).
                        total = 0
                        with contextlib.suppress(Exception):
                            # SIZE em ASCII é recusado por muitos servidores.
                            ftp.voidcmd("TYPE I")
                        with contextlib.suppress(Exception):
                            total = int(ftp.size(url) or 0)
                        outcome["size"] = total or None
                        downloaded = 0

                        def _stream(cb: Callable[[bytes], None]) -> None:
                            def _tracked(data: bytes) -> None:
                                nonlocal downloaded
                                cb(data)
                                if progress is not None:
                                    downloaded += len(data)
                                    progress(downloaded, total)

                            ftp.retrbinary(f"RETR {url}", _tracked)

                        sha256, size_bytes = write_stream_atomic(
                            target,
                            _stream,
                            validate=lambda p: check_payload(p, target.name),
                            # Erro de rede do RETR não é erro de disco: sobe
                            # como transitório e o _retry repete.
                            propagate_source_errors=True,
                        )
                    except ftplib.error_perm as exc:
                        raise FetchError(f"FTP file not found: {url}") from exc
                    outcome.update(sha256=sha256, size_bytes=size_bytes)

            try:
                self._retry(_attempt)
            except RetryError as exc:
                where = url if url.startswith("ftp://") else f"ftp://{self.host}/{url}"
                raise FetchError(
                    f"Could not download {where} after {exc.attempts} attempt(s)"
                ) from exc

            if (
                outcome.get("mdtm") is None
                and source_modified is None
                and remote_modified is None
            ):
                # Sem MDTM e sem data do chamador: tenta o LIST, mas só depois do
                # RETR e numa conexão à parte, para que um LIST que trava ou
                # falha nunca impeça o download.
                with contextlib.suppress(Exception):
                    with self._connected() as ftp:
                        outcome["listed"] = _query_list(ftp, url)

            if (mdtm := outcome.get("mdtm")) is not None:
                # MDTM é UTC (RFC 3659): ``timestamp()`` de um datetime aware,
                # nunca ``mktime`` (que o leria como hora local).
                with contextlib.suppress(Exception):
                    os.utime(target, (time.time(), mdtm.timestamp()))

            manifest = DownloadManifest.from_digest(
                source_id=source_id,
                dataset_id=dataset_id,
                url=f"ftp://{self.host}/{url}" if not url.startswith("ftp://") else url,
                sha256=outcome["sha256"],
                size_bytes=outcome["size_bytes"],
                path=str(target.absolute()),
                producer=producer,
                metadata=metadata or {},
            )
            source_meta = _ftp_source_meta(
                mdtm=outcome.get("mdtm"),
                listed=outcome.get("listed"),
                size=outcome.get("size"),
                source_modified=source_modified,
                modified_source=modified_source,
                remote_modified=remote_modified,
                remote_size=remote_size,
            )
            if has_source_metadata(source_meta):
                manifest = dataclasses.replace(manifest, source_meta=source_meta)
            write_manifest_sidecar(target, manifest)
            return target

    def list_files(
        self,
        directory: str,
        parse_line: Callable[[str], dict[str, Any] | None] | None = None,
    ) -> list[dict[str, Any]]:
        """List files in a directory with basic metadata.

        ``parse_line`` is called for each raw LIST line and should return a
        dict or None (to skip the line). Defaults to a generic POSIX/Windows
        parser when not provided.

        Args:
            directory: The directory to list.
            parse_line: Custom parser for LIST lines.

        Returns:
            list[dict[str, Any]]: A list of dictionaries with file metadata.
        """

        def _generic_parser(line: str) -> dict[str, Any] | None:
            parts = line.split()
            if len(parts) < 4:
                return None
            is_dir = line.startswith("d") or "<DIR>" in line
            name = parts[-1]
            return {
                "name": name,
                "is_dir": is_dir,
                "full_path": f"{directory}/{name}".replace("//", "/"),
                "raw": line,
            }

        parser = parse_line if parse_line is not None else _generic_parser

        def _attempt() -> list[dict[str, Any]]:
            with self._open() as ftp:
                ftp.cwd(directory)
                lines: list[str] = []
                ftp.retrlines("LIST", lines.append)
                return [r for line in lines if (r := parser(line)) is not None]

        return self._retry(_attempt)
