"""Listagem de membros de um ZIP remoto."""

from __future__ import annotations

import struct
from dataclasses import dataclass
from typing import TYPE_CHECKING

from .exceptions import FetchError

if TYPE_CHECKING:
    from .http import HttpClient


@dataclass(frozen=True)
class ZipMember:
    """Metadata of an individual member inside a remote or local ZIP file."""

    name: str
    size: int
    compressed_size: int
    crc: int
    offset: int


def remote_zip_members(
    client: HttpClient,
    url: str,
    *,
    chunk_tail_size: int = 65536,
) -> list[ZipMember]:
    """Inspect a remote ZIP file via Range requests and list its members.

    Reads the End of Central Directory (EOCD) record from the tail of the
    remote file, fetches the Central Directory record table (if not already
    within the fetched tail), and returns a list of :class:`ZipMember` objects
    without downloading the member bodies.
    """
    head = client.head_or_get(url)
    raw_len = head.headers.get("Content-Length")
    if not raw_len:
        raise FetchError(
            f"Server did not return Content-Length for {url}; cannot inspect tail"
        )
    total_size = int(raw_len)
    if total_size < 22:
        raise FetchError(
            f"Remote file at {url} is too small to be a valid ZIP ({total_size} bytes)"
        )

    tail_size = min(total_size, max(chunk_tail_size, 22))
    tail_start = total_size - tail_size
    tail_bytes = client.get_bytes(
        url, headers={"Range": f"bytes={tail_start}-{total_size - 1}"}
    )

    eocd_pos = tail_bytes.rfind(b"PK\x05\x06")
    if eocd_pos == -1:
        raise FetchError(f"End of Central Directory (EOCD) not found in {url}")

    if len(tail_bytes) - eocd_pos < 22:
        raise FetchError(f"Corrupt EOCD record in {url}")

    (
        _magic,
        _disk_no,
        _cd_disk,
        _num_entries_disk,
        _total_entries,
        cd_size,
        cd_offset,
        _comment_len,
    ) = struct.unpack("<4sHHHHIIH", tail_bytes[eocd_pos : eocd_pos + 22])

    buffer_offset = cd_offset - tail_start
    if buffer_offset >= 0 and buffer_offset + cd_size <= len(tail_bytes):
        cd_data = tail_bytes[buffer_offset : buffer_offset + cd_size]
    else:
        cd_end = cd_offset + cd_size - 1
        cd_data = client.get_bytes(
            url, headers={"Range": f"bytes={cd_offset}-{cd_end}"}
        )

    members: list[ZipMember] = []
    pos = 0
    cd_len = len(cd_data)
    while pos + 46 <= cd_len:
        if cd_data[pos : pos + 4] != b"PK\x01\x02":
            break
        header = cd_data[pos : pos + 46]
        (
            _sig,
            _ver_made,
            _ver_need,
            flag,
            _method,
            _time,
            _date,
            crc,
            comp_size,
            uncomp_size,
            name_len,
            extra_len,
            comment_len,
            _disk_start,
            _int_attr,
            _ext_attr,
            local_offset,
        ) = struct.unpack("<4sHHHHHHIIIHHHHHII", header)
        name_bytes = cd_data[pos + 46 : pos + 46 + name_len]
        encoding = "utf-8" if (flag & 0x800) else "cp437"
        try:
            member_name = name_bytes.decode(encoding)
        except UnicodeDecodeError:
            member_name = name_bytes.decode("latin-1", errors="replace")

        members.append(
            ZipMember(
                name=member_name,
                size=uncomp_size,
                compressed_size=comp_size,
                crc=crc,
                offset=local_offset,
            )
        )
        pos += 46 + name_len + extra_len + comment_len

    return members
