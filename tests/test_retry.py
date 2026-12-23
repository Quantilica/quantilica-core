import pytest

from quantilica.core.retry import RetryError, exponential_delay, retry_call, with_retry


def test_exponential_delay_caps_at_max_delay():
    assert exponential_delay(1, base_delay=2, max_delay=10) == 2
    assert exponential_delay(2, base_delay=2, max_delay=10) == 4
    assert exponential_delay(4, base_delay=2, max_delay=10) == 10


def test_exponential_delay_rejects_invalid_attempt():
    with pytest.raises(ValueError):
        exponential_delay(0)


def test_retry_call_retries_until_success():
    calls = 0

    def flaky():
        nonlocal calls
        calls += 1
        if calls < 3:
            raise TimeoutError("not yet")
        return "ok"

    result = retry_call(
        flaky,
        attempts=3,
        base_delay=0,
        retry_exceptions=(TimeoutError,),
        sleep=lambda _: None,
    )

    assert result == "ok"
    assert calls == 3


def test_retry_call_raises_retry_error_when_exhausted():
    with pytest.raises(RetryError) as exc_info:
        retry_call(
            lambda: (_ for _ in ()).throw(TimeoutError("nope")),
            attempts=2,
            base_delay=0,
            retry_exceptions=(TimeoutError,),
            sleep=lambda _: None,
        )

    assert exc_info.value.attempts == 2


def test_with_retry_decorator():
    calls = 0

    @with_retry(attempts=2, base_delay=0, retry_exceptions=(RuntimeError,))
    def flaky():
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("try again")
        return "ok"

    assert flaky() == "ok"
    assert calls == 2


class _EsperaDoServidor(Exception):
    def __init__(self, retry_after):
        super().__init__("429")
        self.retry_after = retry_after


def test_retry_call_recusa_retry_after_acima_do_teto_sem_dormir():
    dormiu = []

    def falha():
        raise _EsperaDoServidor(100_000)

    with pytest.raises(RetryError, match="Retry-After") as info:
        retry_call(
            falha,
            attempts=3,
            retry_exceptions=(_EsperaDoServidor,),
            sleep=dormiu.append,
        )
    assert dormiu == []
    assert info.value.attempts == 1
    assert isinstance(info.value.__cause__, _EsperaDoServidor)


def test_retry_call_respeita_retry_after_dentro_do_teto():
    dormiu = []
    chamadas = 0

    def instavel():
        nonlocal chamadas
        chamadas += 1
        if chamadas == 1:
            raise _EsperaDoServidor(600)
        return "ok"

    assert (
        retry_call(
            instavel,
            attempts=2,
            retry_exceptions=(_EsperaDoServidor,),
            sleep=dormiu.append,
        )
        == "ok"
    )
    assert dormiu == [600.0]


def test_retry_call_teto_configuravel_e_desligavel():
    dormiu = []
    chamadas = 0

    def instavel():
        nonlocal chamadas
        chamadas += 1
        if chamadas == 1:
            raise _EsperaDoServidor(100_000)
        return "ok"

    assert (
        retry_call(
            instavel,
            attempts=2,
            retry_exceptions=(_EsperaDoServidor,),
            sleep=dormiu.append,
            max_retry_after=None,
        )
        == "ok"
    )
    assert dormiu == [100_000.0]
    with pytest.raises(RetryError):
        retry_call(
            lambda: (_ for _ in ()).throw(_EsperaDoServidor(61)),
            attempts=2,
            retry_exceptions=(_EsperaDoServidor,),
            sleep=dormiu.append,
            max_retry_after=60,
        )
