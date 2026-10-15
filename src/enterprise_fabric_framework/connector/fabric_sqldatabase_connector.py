"""Physical connection access to a Microsoft Fabric SQL Database."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from enterprise_fabric_framework.connector.connectors import (
    ConnectionHealth,
    ConnectionHealthStatus,
    Connector,
)


class FabricSqlDatabase(Connector):
    """Create raw DB-API connections through Microsoft's ``mssql-python`` driver.

    SQL statements, parameter binding, result mapping, and transaction policy belong to the
    control-plane manager that uses this connector.
    """

    def __init__(
        self,
        connection_string: str,
        *,
        connection_factory: Callable[[], Any] | None = None,
    ) -> None:
        if not connection_string.strip():
            raise ValueError("connection_string must not be empty")
        self._connection_string = connection_string
        self._connection_factory = connection_factory or self._mssql_connection

    @classmethod
    def from_connection_factory(
        cls,
        connection_factory: Callable[[], Any],
    ) -> FabricSqlDatabase:
        """Build a connector around a deployment or test DB-API connection factory."""

        return cls("injected-db-api-connection", connection_factory=connection_factory)

    def _mssql_connection(self) -> Any:
        from mssql_python import connect

        return connect(self._connection_string)

    def connect(self) -> Any:
        """Return one raw DB-API connection for the caller to manage."""

        return self._connection_factory()

    def health(self) -> ConnectionHealth:
        connection: Any | None = None
        cursor: Any | None = None
        try:
            connection = self.connect()
            cursor = connection.cursor()
            cursor.execute("SELECT 1 AS healthy", ())
            cursor.fetchone()
        except Exception as error:
            return ConnectionHealth(
                connector_type=type(self).__name__,
                status=ConnectionHealthStatus.UNHEALTHY,
                detail=type(error).__name__,
            )
        finally:
            _close(cursor)
            _close(connection)
        return ConnectionHealth(
            connector_type=type(self).__name__,
            status=ConnectionHealthStatus.HEALTHY,
        )


def _close(resource: Any | None) -> None:
    if resource is None:
        return
    close = getattr(resource, "close", None)
    if callable(close):
        close()


__all__ = ["FabricSqlDatabase"]
