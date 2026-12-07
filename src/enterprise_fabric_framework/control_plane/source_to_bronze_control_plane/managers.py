"""The supported SQL backends for Source-to-Bronze."""

from collections.abc import Callable
from typing import Any

from ..connection_factory import (
    fabric_device_code_connection_factory,
    fabric_notebook_connection_factory,
    local_sql_connection_factory,
)
from .base import BronzeControlPlaneManager


class FabricNotebookSqlBronzeControlPlaneManager(BronzeControlPlaneManager):
    """Use the Fabric notebook execution identity."""

    def _connection_factory(self, connection_string: str) -> Callable[[], Any]:
        return fabric_notebook_connection_factory(connection_string)


class FabricLocalDevSqlBronzeControlPlaneManager(BronzeControlPlaneManager):
    """Use local device-code authentication with Fabric SQL."""

    def _connection_factory(self, connection_string: str) -> Callable[[], Any]:
        return fabric_device_code_connection_factory(connection_string)


class LocalDevSqlBronzeControlPlaneManager(BronzeControlPlaneManager):
    """Use the connection string to connect to local SQL Server."""

    def _connection_factory(self, connection_string: str) -> Callable[[], Any]:
        return local_sql_connection_factory(connection_string)
