"""Dotenv loading and parsing for deployment launchers."""

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any


def load_environment(path: str | Path | None = None) -> bool:
    """Load dotenv values when available while preserving existing environment variables."""
    if path is not None and not Path(path).is_file():
        raise FileNotFoundError(path)
    try:
        from dotenv import load_dotenv
    except ModuleNotFoundError as error:
        if error.name != "dotenv" or path is not None:
            raise
        return False
    return load_dotenv(dotenv_path=path or ".env", override=False)


def read_env_bool(environment: Mapping[str, str], name: str, *, default: bool) -> bool:
    """Read a boolean environment variable using common true and false spellings."""
    value = environment.get(name)
    if value is None:
        return default
    value = value.strip().lower()
    if value in {"1", "on", "t", "true", "y", "yes"}:
        return True
    if value in {"0", "off", "f", "false", "n", "no"}:
        return False
    raise ValueError(f"{name} must be a boolean")


def read_env_json_array(environment: Mapping[str, str], name: str) -> list[Any] | None:
    """Read an optional JSON array, distinguishing an unset value from invalid JSON."""
    value = environment.get(name)
    if value is None:
        return None
    try:
        array = json.loads(value)
    except json.JSONDecodeError:
        raise ValueError(f"{name} must be a JSON array") from None
    if not isinstance(array, list):
        raise ValueError(f"{name} must be a JSON array")
    return array
