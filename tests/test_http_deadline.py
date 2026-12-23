"""``HostPolicy.deadline`` estourado no download: erro próprio, não de disco."""

import time

import httpx2
import pytest

from quantilica.core.exceptions import DeadlineExceededError, StorageError
from quantilica.core.http import HostPolicy, HttpClient

_SIZE = 300_000


class _Lento(httpx2.SyncByteStream):
    def __iter__(self):
        for _ in range(3):
            time.sleep(0.4)
            yield b"x" * 100_000


def _handler(request):
    headers = {"Content-Length": str(_SIZE)}
    if request.method == "HEAD":
        return httpx2.Response(200, headers=headers)
    return httpx2.Response(200, headers=headers, stream=_Lento())


def _client(deadline, attempts=3):
    return HttpClient(
        transport=httpx2.MockTransport(_handler),
        attempts=attempts,
        retry_base_delay=0,
        host_policies={"example.org": HostPolicy(deadline=deadline, min_interval=0)},
    )


def test_download_deadline_estourado_e_erro_proprio(tmp_path):
    client = _client(deadline=0.5)
    with pytest.raises(DeadlineExceededError, match="deadline of 0.5s") as info:
        client.download_with_manifest(
            "https://example.org/f.bin",
            tmp_path / "f.bin",
            source_id="s",
            dataset_id="d",
            producer="p",
        )
    assert not isinstance(info.value, StorageError)
    assert "https://example.org/f.bin" in str(info.value)
    assert not (tmp_path / "f.bin").exists()


def test_download_deadline_nao_e_repetido(tmp_path):
    chamadas = []
    original = _handler

    def contando(request):
        if request.method != "HEAD":
            chamadas.append(request)
        return original(request)

    client = HttpClient(
        transport=httpx2.MockTransport(contando),
        attempts=3,
        retry_base_delay=0,
        host_policies={"example.org": HostPolicy(deadline=0.5, min_interval=0)},
    )
    with pytest.raises(DeadlineExceededError):
        client.download_with_manifest(
            "https://example.org/f.bin",
            tmp_path / "f.bin",
            source_id="s",
            dataset_id="d",
            producer="p",
        )
    assert len(chamadas) == 1


def test_download_sem_estourar_o_prazo_segue_normal(tmp_path):
    client = _client(deadline=30)
    client.download_with_manifest(
        "https://example.org/f.bin",
        tmp_path / "f.bin",
        source_id="s",
        dataset_id="d",
        producer="p",
    )
    assert (tmp_path / "f.bin").stat().st_size == _SIZE
