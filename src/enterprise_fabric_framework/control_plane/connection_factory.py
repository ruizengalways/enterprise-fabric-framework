"""Lazy DB-API factories for Fabric identities and local SQL Server."""

from collections.abc import Callable
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Lock
from types import SimpleNamespace
from typing import Any

LOGGER = logging.getLogger(__name__)
_CACHE_NAME = "enterprise-fabric-framework-device-code"


def _validate_connection_string(connection_string: str) -> None:
    if not isinstance(connection_string, str) or not connection_string.strip():
        raise ValueError("connection_string must be a nonblank SQL Server connection string")
    if connection_string.lstrip().lower().startswith("jdbc:"):
        raise ValueError("use a native SQL Server connection string for control-plane SQL")


def local_sql_connection_factory(connection_string: str) -> Callable[[], Any]:
    """Connect to SQL Server with the authentication in its connection string."""
    _validate_connection_string(connection_string)

    def connect() -> Any:
        from mssql_python import connect

        return connect(connection_string, autocommit=False)

    return connect


def fabric_notebook_connection_factory(connection_string: str) -> Callable[[], Any]:
    """Connect to Fabric SQL using the executing notebook identity."""
    _validate_connection_string(connection_string)
    return _token_connection_factory(connection_string, _NotebookTokenProvider())


def fabric_device_code_connection_factory(connection_string: str) -> Callable[[], Any]:
    """Connect to Fabric SQL using a local, reusable device-code credential."""
    _validate_connection_string(connection_string)
    return _token_connection_factory(connection_string, _DeviceCodeTokenProvider())


def _token_connection_factory(connection_string: str, token_provider: Any) -> Callable[[], Any]:
    def connect() -> Any:
        from mssql_python import connect

        return connect(connection_string, autocommit=False, token_provider=token_provider)

    return connect


class _NotebookTokenProvider:
    def get_token(self, scope: str) -> SimpleNamespace:
        from notebookutils import credentials

        return SimpleNamespace(token=credentials.getToken(scope.removesuffix(".default")))


class _DeviceCodeTokenProvider:
    def __init__(self) -> None:
        self._lock = Lock()
        self._credential: Any = None
        self._record_path: Path | None = None

    def get_token(self, scope: str) -> Any:
        from azure.identity import AuthenticationRequiredError, DeviceCodeCredential
        from msal_extensions.persistence import PersistenceError

        with self._lock:
            if self._credential is None:
                self._initialize()
            try:
                return self._credential.get_token(scope)
            except AuthenticationRequiredError:
                try:
                    record = self._credential.authenticate(scopes=[scope])
                    if self._record_path is not None:
                        _save_record(self._record_path, record.serialize())
                    return self._credential.get_token(scope)
                except (PersistenceError, ValueError, NotImplementedError) as error:
                    if not _cache_unavailable(error):
                        raise
            except (PersistenceError, ValueError, NotImplementedError) as error:
                if not _cache_unavailable(error):
                    raise
            LOGGER.warning("Encrypted Azure Identity token cache is unavailable. Using memory.")
            self._credential.close()
            self._credential = DeviceCodeCredential()
            self._record_path = None
            return self._credential.get_token(scope)

    def _initialize(self) -> None:
        from azure.identity import (
            AuthenticationRecord,
            DeviceCodeCredential,
            TokenCachePersistenceOptions,
        )

        directory = Path.home() / ".enterprise-fabric-framework"
        directory.mkdir(mode=0o700, exist_ok=True)
        if os.name == "posix":
            directory.chmod(0o700)
        record_path = directory / "device-code-account.json"
        record = None
        if record_path.is_file():
            if os.name == "posix":
                record_path.chmod(0o600)
            try:
                record = AuthenticationRecord.deserialize(record_path.read_text(encoding="utf-8"))
            except (ValueError, KeyError):
                LOGGER.warning("Saved device-code account record is invalid. Signing in again.")
        self._record_path = record_path
        self._credential = DeviceCodeCredential(
            authentication_record=record,
            cache_persistence_options=TokenCachePersistenceOptions(
                name=_CACHE_NAME,
                allow_unencrypted_storage=False,
            ),
            disable_automatic_authentication=True,
        )


def _cache_unavailable(error: Exception) -> bool:
    from msal_extensions.persistence import PersistenceError

    return isinstance(error, PersistenceError) or str(error).startswith(
        (
            "Cache encryption is impossible",
            "A persistent cache is not available",
        )
    )


def _save_record(path: Path, document: str) -> None:
    temporary = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            delete=False,
        ) as handle:
            temporary = Path(handle.name)
            handle.write(document)
        temporary.replace(path)
    except OSError:
        LOGGER.warning("Could not persist the non-secret device-code account record")
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
