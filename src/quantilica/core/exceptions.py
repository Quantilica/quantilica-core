"""Exception hierarchy shared by Quantilica projects."""

from typing import Any

_OS_FIELDS = ("errno", "strerror", "filename", "filename2", "winerror")


def _restore(
    cls: type[BaseException],
    args: tuple[Any, ...],
    os_fields: dict[str, Any] | None = None,
) -> BaseException:
    """Rebuild an unpickled exception without calling its ``__init__``."""
    exc = cls.__new__(cls, *args)
    exc.args = args
    # of an ``OSError`` subclass: they live outside ``args`` and ``__dict__``
    for name, value in (os_fields or {}).items():
        setattr(exc, name, value)
    return exc


class QuantilicaError(Exception):
    """Base class for all domain-neutral Quantilica errors.

    Survives ``pickle`` (a process pool sends exceptions back to the parent),
    whatever the signature of the subclass: ``args`` and the attributes are
    restored as they were.
    """

    def __reduce__(self) -> tuple[Any, ...]:
        # ``Exception`` would call ``cls(*args)``, with ``args`` being only the
        # message: a subclass with its own ``__init__`` could not be rebuilt.
        args: tuple[Any, ...] = (type(self), self.args)
        if isinstance(self, OSError):
            fields = {n: getattr(self, n, None) for n in _OS_FIELDS}
            args += ({n: v for n, v in fields.items() if v is not None},)
        return _restore, args, self.__dict__


class ConfigError(QuantilicaError):
    """Raised when configuration is missing or invalid."""


class FetchError(QuantilicaError):
    """Raised when remote data cannot be fetched."""


class CorruptPayloadError(FetchError):
    """Raised when a downloaded file is not the data it claims to be.

    An HTML error page saved as CSV, a ZIP with a bad CRC, a 7z that fails its
    test: the download completed, but registering it would archive broken data.
    """


class InvalidPayloadSignatureError(CorruptPayloadError, ValueError):
    """Payload baixado é um Soft-200 HTML, bloqueio WAF ou arquivo truncado."""


class EmptyPayloadError(CorruptPayloadError):
    """Raised when a downloaded file contains only a header or no data."""


class TooManyRedirects(FetchError):
    """Raised when an HTTP request exceeds the maximum allowed redirects."""


class DeadlineExceededError(FetchError):
    """Raised when a download exceeds its ``HostPolicy.deadline``.

    Not a :class:`TimeoutError` (an ``OSError``) on purpose: the deadline is
    for the whole download, so retrying it cannot help, and a caller that
    retries ``TimeoutError`` must not retry it. It is not a disk error either.
    """


class CkanError(FetchError):
    """Raised when a CKAN API request fails or returns an error."""


class ParseError(QuantilicaError):
    """Raised when input data cannot be parsed."""


class StorageError(QuantilicaError):
    """Raised when object or file storage operations fail."""


class MetadataError(QuantilicaError):
    """Raised when generic metadata is invalid or incomplete."""


class ValidationError(QuantilicaError):
    """Raised when a value fails validation."""
