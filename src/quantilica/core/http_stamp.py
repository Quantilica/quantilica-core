"""Troca do download para o nome final, com o carimbo pelo arquivo baixado.

Só roda com ``target_for_last_modified`` (ver
:meth:`quantilica.core.http.HttpClient.download_with_manifest`): decide, depois que o
corpo foi baixado e validado no temporário, em que nome ele fica, sem nunca
sobrescrever um bruto íntegro com conteúdo diferente.

Vocabulário: a *família* de um arquivo são as versões da mesma chave lógica e extensão
na pasta (``x@20261222.zip``, ``x@20261222T151000.zip``...); o *dia* é a data do
carimbo; a *mais alta* do dia é a que ``select_current`` escolheria (sem hora vale
meia-noite).

Quem decide e como:

* o dia sem nenhuma versão: grava no nome pedido pela data do GET;
* a mais alta do dia tem o mesmo conteúdo: não regrava (confirma e, se o manifesto não
  descreve o dado, o refaz);
* a mais alta do dia tem outro conteúdo e o ``Last-Modified`` dela é mais novo que o do
  que chegou: é uma edição velha servida por um nó defasado, nada é gravado e o
  ocupante é devolvido;
* senão (outro conteúdo, data igual ou mais nova): grava ao lado, no nome com a hora do
  ``Last-Modified`` (``@AAAAMMDDTHHMMSS``), mesmo que o conteúdo seja igual ao de uma
  versão anterior do dia (a fonte voltou à edição anterior com data nova, e a vigente
  tem de ser a que ela serve);
* sem nenhuma data (GET, HEAD ou plano), procura o mesmo conteúdo entre as versões da
  família e, achando, não grava;
* um arquivo só é substituído com PROVA de que está corrompido (menor que o
  ``size_bytes`` do manifesto, ou, havendo ``expected_format``, falha na validação do
  formato); um manifesto que não casa com o dado não prova nada.

A troca para o nome final não sobrescreve: ``os.link`` do temporário falha se o
destino já existe e, nesse caso, o ocupante é reavaliado (outro processo gravou ali
entre a decisão e a troca). Em sistema de arquivos sem hard link a troca cai para
``os.replace`` depois de conferir que o destino não existe, o que deixa uma janela
curta de corrida.
"""

from __future__ import annotations

import datetime as dt
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from .exceptions import StorageError
from .files import ensure_parent, sha256_file
from .http_download import (
    DownloadParams,
    _confirm_kept,
    _keep_identical_version,
    _publish,
    _Transfer,
)
from .lake import _version_stamp, file_key, timed_version_path
from .manifests import manifest_sidecar_path, read_manifest_sidecar
from .sidecar import parse_remote_datetime
from .storage import validate_payload_signature

__all__ = [
    "day_versions",
    "family_of",
    "promote_stamped",
    "stale_head_top",
    "stale_top",
    "stored_modified",
]

_MAX_ATTEMPTS = 5
"""Quantas vezes se reavalia o destino quando outro processo o ocupa no meio."""

Action = Literal["write", "replace", "keep", "stale"]


@dataclass(frozen=True)
class _Plan:
    """O que fazer com o conteúdo que chegou."""

    path: Path
    action: Action
    repair: bool = False
    """Com ``keep``: o manifesto do ocupante não descreve o dado e é refeito."""


def promote_stamped(client: Any, p: DownloadParams, tx: _Transfer) -> Path | None:
    """Põe o temporário no nome final (ou o descarta); o caminho mantido, ou ``None``.

    Quando grava, ``tx.final`` é o nome final e o temporário já foi consumido.
    """
    for _ in range(_MAX_ATTEMPTS):
        plan = _plan(client, p, tx)
        if plan.action == "stale":
            client.logger.info(
                f"{plan.path.name} is newer than what the source just sent "
                f"({tx.outcome.get('last_modified')}); keeping it and discarding "
                "the older edition"
            )
            return plan.path
        if plan.action == "keep":
            _keep_existing(client, p, plan.path, tx.outcome, repair=plan.repair)
            return plan.path
        kept = _keep_identical_version(client, p, tx.temp_path, tx.outcome, plan.path)
        if kept is not None:
            return kept
        if _link_into_place(tx.temp_path, plan.path, replace=plan.action == "replace"):
            tx.final = plan.path
            return None
    raise StorageError(
        f"Cannot keep the new edition of {p.target.name}: the destination kept "
        "changing under us (another process is writing there); nothing was changed"
    )


def stale_head_top(p: DownloadParams, head_modified: dt.datetime) -> Path | None:
    """A versão mais alta do dia, se o HEAD diz uma data anterior à dela.

    O HEAD de uma réplica defasada fala de uma edição mais velha que a que já está no
    disco: não há o que baixar (e o GET seguinte só descartaria o que chegasse).
    """
    assert p.target_for_last_modified is not None
    return stale_top(p.target_for_last_modified(head_modified), head_modified)


def stale_top(wanted: Path, remote_modified: dt.datetime) -> Path | None:
    """A versão mais alta do dia de ``wanted``, se é mais nova que ``remote_modified``.

    Usada pelo teste de frescor do core e pelo ``check`` do SDK. Um arquivo que não tem
    o tamanho que o manifesto registra está truncado e não conta (baixa de novo).
    """
    versions = day_versions(wanted, family_of(wanted))
    if not versions:
        return None
    top = versions[-1]
    manifest = read_manifest_sidecar(top)
    try:
        if manifest is not None and manifest.size_bytes:
            if top.stat().st_size != manifest.size_bytes:
                return None
    except OSError:
        return None
    modified = stored_modified(top)
    if modified is not None and remote_modified < modified:
        return top
    return None


def _link_into_place(temp: Path, destination: Path, *, replace: bool) -> bool:
    """Põe o temporário no nome final; ``False`` se o destino foi ocupado no meio."""
    ensure_parent(destination)
    if replace:
        temp.replace(destination)
        return True
    try:
        os.link(temp, destination)
    except FileExistsError:
        return False
    except OSError:
        # Sem hard link neste sistema de arquivos: troca simples, depois de conferir.
        if destination.exists():
            return False
        temp.replace(destination)
        return True
    temp.unlink(missing_ok=True)
    return True


def _keep_existing(
    client: Any,
    p: DownloadParams,
    existing: Path,
    outcome: dict[str, Any],
    *,
    repair: bool,
) -> None:
    """O destino já guarda este conteúdo: não regrava o dado, só o confirma.

    O manifesto que descreve o dado é preservado (só se completa o que faltava e se
    registra ``verified_at``). Se não há manifesto, ou o ``sha256`` dele é o de outra
    edição, é refeito com o que este download sabe (o conteúdo é o mesmo). O mtime só
    anda para a frente, para o ``check`` seguinte achar em dia.
    """
    if repair:
        _publish(p, outcome, existing)
        return
    _confirm_kept(
        client, p, existing, outcome, sync_mtime=_newer_than_disk(existing, outcome)
    )


def _newer_than_disk(path: Path, outcome: dict[str, Any]) -> bool:
    """O ``Last-Modified`` do GET é posterior ao mtime do arquivo?"""
    remote = parse_remote_datetime(outcome.get("last_modified"))
    if remote is None:
        return False
    try:
        return remote.timestamp() > path.stat().st_mtime + 1
    except OSError:
        return False


def _plan(client: Any, p: DownloadParams, tx: _Transfer) -> _Plan:
    """Decide o destino do conteúdo que chegou (ver o docstring do módulo)."""
    assert p.target_for_last_modified is not None
    outcome = tx.outcome
    sha = outcome["sha256"]
    received = parse_remote_datetime(outcome.get("last_modified"))
    known = received or _fallback_modified(p, outcome)
    wanted = p.target_for_last_modified(received) if received else p.target
    family = family_of(wanted)
    if known is None:
        match = _same_content(family, sha, tx.downloaded)
        if match is not None:
            return _Plan(match[0], "keep", repair=match[1])
    moment = known or parse_remote_datetime(outcome.get("date")) or _now()
    sibling = timed_version_path(wanted, moment)

    in_day = day_versions(wanted, family)
    if not in_day:
        if _sidecar_holds_other(wanted, sha):
            return _free_or_fail(sibling, p, sha, wanted, wanted)
        return _Plan(wanted, "write")

    top = in_day[-1]
    verdict, actual = _inspect(top, sha, p)
    if verdict == "same":
        return _Plan(top, "keep", repair=_manifest_differs(top, actual))
    if verdict == "corrupt":
        return _Plan(top, "replace")
    if known is not None:
        modified = stored_modified(top, actual)
        if modified is not None and known < modified:
            return _Plan(top, "stale")
    return _free_or_fail(sibling, p, sha, wanted, top)


def _free_or_fail(
    sibling: Path, p: DownloadParams, sha: str, wanted: Path, top: Path
) -> _Plan:
    """O irmão com hora: livre, o mesmo conteúdo, corrompido (prova) ou erro."""
    if sibling.is_file():
        verdict, actual = _inspect(sibling, sha, p)
        if verdict == "same":
            return _Plan(sibling, "keep", repair=_manifest_differs(sibling, actual))
        if verdict == "corrupt":
            return _Plan(sibling, "replace")
        raise StorageError(_both_busy(wanted, top, sibling))
    if _sidecar_holds_other(sibling, sha):
        raise StorageError(_both_busy(wanted, top, sibling))
    return _Plan(sibling, "write")


def _both_busy(wanted: Path, top: Path, sibling: Path) -> str:
    holders = (
        f"{top.name}, which already holds"
        if top == sibling
        else f"both {top.name} and {sibling.name}, which already hold"
    )
    return (
        f"Cannot keep a new edition of {wanted.name}: the source sent content that "
        f"differs from {holders} other content with the same Last-Modified, and no "
        "honest name is left for it; nothing was changed. Compare the file(s) with "
        "the source and, to keep this edition, move or rename one of them and "
        "download again"
    )


def _now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _fallback_modified(
    p: DownloadParams, outcome: dict[str, Any]
) -> dt.datetime | None:
    """A data que o GET não trouxe: a do HEAD de frescor, depois a do plano."""
    head = parse_remote_datetime(outcome.get("head_last_modified"))
    if head is not None:
        return head
    if p.source_modified is not None and p.modified_source == "header":
        planned = p.source_modified
        if planned.tzinfo is None:
            planned = planned.replace(tzinfo=dt.UTC)
        return planned
    return None


def family_of(path: Path) -> list[Path]:
    """As versões do mesmo arquivo lógico (chave e extensão) que existem na pasta."""
    key, suffix = file_key(path), path.suffix.lower()
    try:
        entries = list(path.parent.iterdir())
    except OSError:
        return []
    return [
        f
        for f in entries
        if not f.name.startswith(".")
        and f.suffix.lower() == suffix
        and not f.name.endswith(".manifest.json")
        and file_key(f) == key
        and f.is_file()
    ]


def _same_content(family: list[Path], sha: str, size: int) -> tuple[Path, bool] | None:
    """A versão mais recente da família com este conteúdo e se o manifesto a refaz."""
    for f in sorted(
        family, key=lambda f: (_version_stamp(f.name), f.name), reverse=True
    ):
        try:
            if f.stat().st_size != size:
                continue
            actual = sha256_file(f).lower()
        except OSError:
            continue
        if actual == sha:
            return f, _manifest_differs(f, actual)
    return None


def _sidecar_holds_other(path: Path, sha: str) -> bool:
    """Sem o arquivo, o manifesto que sobrou guarda outro ``sha256``."""
    if path.is_file() or not manifest_sidecar_path(path).exists():
        return False
    manifest = read_manifest_sidecar(path)
    recorded = (manifest.sha256 or "").lower() if manifest is not None else ""
    return recorded not in ("", sha)


def _inspect(path: Path, sha: str, p: DownloadParams) -> tuple[str, str]:
    """``(veredito, sha256 do dado)``: ``same``, ``corrupt`` (prova) ou ``other``."""
    actual = sha256_file(path).lower()
    if actual == sha:
        return "same", actual
    if _provably_corrupt(path, p):
        return "corrupt", actual
    return "other", actual


def _provably_corrupt(path: Path, p: DownloadParams) -> bool:
    """Há prova de que o arquivo está corrompido ou truncado?

    Com ``expected_format``: a validação do formato falha (um ZIP truncado não tem o
    diretório central). Sem ele: o arquivo é menor que o ``size_bytes`` do manifesto.
    Um manifesto que apenas não casa com o dado (``sha256`` de outra edição) não prova
    nada.
    """
    if p.expected_format is not None:
        try:
            validate_payload_signature(path, p.expected_format)
        except Exception:
            return True
        return False
    manifest = read_manifest_sidecar(path)
    size = manifest.size_bytes if manifest is not None else 0
    try:
        return bool(size) and path.stat().st_size < size
    except OSError:
        return False


def _manifest_differs(path: Path, actual: str) -> bool:
    """O manifesto falta ou guarda o ``sha256`` de outro conteúdo?"""
    manifest = read_manifest_sidecar(path)
    return manifest is None or (manifest.sha256 or "").lower() != actual


def day_versions(wanted: Path, family: list[Path]) -> list[Path]:
    """As versões do dia de ``wanted``, da mais baixa à mais alta (``select_current``).

    Nome sem carimbo (legado) não tem dia: só ele mesmo.
    """
    day = _version_stamp(wanted.name)[:8]
    found = (
        [f for f in family if _version_stamp(f.name)[:8] == day]
        if day
        else [f for f in family if f == wanted]
    )
    return sorted(found, key=lambda f: (_version_stamp(f.name), f.name))


def stored_modified(path: Path, actual: str | None = None) -> dt.datetime | None:
    """O ``Last-Modified`` de origem da versão: o do manifesto, senão o mtime.

    Com ``actual`` (o ``sha256`` do dado), o manifesto só vale se descreve esse dado;
    sem ele (a checagem de frescor não lê o arquivo), vale o que o manifesto disser.
    """
    manifest = read_manifest_sidecar(path)
    if manifest is not None and (
        actual is None or (manifest.sha256 or "").lower() == actual
    ):
        meta = manifest.source_meta
        parsed = parse_remote_datetime(getattr(meta, "last_modified", None))
        if parsed is not None:
            return parsed
    try:
        return dt.datetime.fromtimestamp(path.stat().st_mtime, tz=dt.UTC)
    except OSError:
        return None
