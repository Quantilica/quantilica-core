"""Minimal configuration helpers for Quantilica projects."""

from __future__ import annotations

import os
import warnings
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from .exceptions import ConfigError


@dataclass(frozen=True)
class EnvSettings:
    """Read settings from an environment mapping using an optional prefix.

    .. deprecated::
        Sem uso no ecossistema. Leia ``os.environ`` diretamente
        (:func:`load_dotenv` continua). Sai na próxima versão MAJOR.
    """

    prefix: str = ""
    environ: Mapping[str, str] | None = None

    def __post_init__(self) -> None:
        # stacklevel=3 pula o __init__ gerado pela dataclass.
        warnings.warn(
            "EnvSettings está obsoleto e sai na próxima versão MAJOR; "
            "leia os.environ diretamente (load_dotenv continua)",
            DeprecationWarning,
            stacklevel=3,
        )

    def _source(self) -> Mapping[str, str]:
        return os.environ if self.environ is None else self.environ

    def _key(self, name: str) -> str:
        return f"{self.prefix}{name}".upper()

    def get(self, name: str, default: str | None = None) -> str | None:
        """Return a setting value or a default.

        Args:
            name: The name of the setting.
            default: The default value to return if not found.

        Returns:
            str | None: The setting value or default.
        """
        return self._source().get(self._key(name), default)

    def require(self, name: str) -> str:
        """Return a setting value or raise ConfigError.

        Args:
            name: The name of the setting.

        Returns:
            str: The setting value.

        Raises:
            ConfigError: If the setting is missing or empty.
        """
        value = self.get(name)
        if value is None or value == "":
            raise ConfigError(f"Missing required setting: {self._key(name)}")
        return value

    def get_bool(self, name: str, default: bool = False) -> bool:
        """Return a boolean setting.

        Args:
            name: The name of the setting.
            default: The default value if not found.

        Returns:
            bool: The boolean setting value.

        Raises:
            ConfigError: If the setting cannot be parsed as a boolean.
        """
        value = self.get(name)
        if value is None:
            return default
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes", "y", "on"}:
            return True
        if normalized in {"0", "false", "no", "n", "off"}:
            return False
        raise ConfigError(f"Invalid boolean setting: {self._key(name)}={value!r}")

    def get_int(self, name: str, default: int | None = None) -> int | None:
        """Return an integer setting.

        Args:
            name: The name of the setting.
            default: The default value if not found.

        Returns:
            int | None: The integer setting value or default.

        Raises:
            ConfigError: If the setting cannot be parsed as an integer.
        """
        value = self.get(name)
        if value is None:
            return default
        try:
            return int(value)
        except ValueError as exc:
            message = f"Invalid integer setting: {self._key(name)}={value!r}"
            raise ConfigError(message) from exc

    def path(self, name: str, default: str | Path | None = None) -> Path | None:
        """Return a setting as an expanded Path.

        Args:
            name: The name of the setting.
            default: The default path if not found.

        Returns:
            Path | None: The expanded Path or default.
        """
        value = self.get(name)
        if value is None:
            if default is None:
                return None
            return Path(default).expanduser()
        return Path(value).expanduser()


def load_dotenv(
    path: str | os.PathLike[str] = ".env",
    *,
    override: bool = False,
) -> int:
    """Load a simple dotenv file without adding a runtime dependency.

    This parser intentionally supports only ``KEY=VALUE`` lines, comments, and
    optional single or double quotes. It returns the number of variables loaded.

    Args:
        path: Path to the dotenv file.
        override: Whether to override existing environment variables.

    Returns:
        int: The number of variables successfully loaded.
    """
    dotenv_path = Path(path).expanduser()
    if not dotenv_path.exists():
        return 0

    loaded = 0
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("'\"")
        if not key:
            continue
        if override or key not in os.environ:
            os.environ[key] = value
            loaded += 1
    return loaded
