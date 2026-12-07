"""Select the Bronze backend explicitly in deployment code."""

from pathlib import Path

from .base import BronzeControlPlaneManager
from .managers import (
    FabricLocalDevSqlBronzeControlPlaneManager,
    FabricNotebookSqlBronzeControlPlaneManager,
    LocalDevSqlBronzeControlPlaneManager,
)

_MANAGERS: dict[str, type[BronzeControlPlaneManager]] = {
    "FABRIC": FabricNotebookSqlBronzeControlPlaneManager,
    "DEV_FABRIC_SQL": FabricLocalDevSqlBronzeControlPlaneManager,
    "DEV_LOCAL_SQL": LocalDevSqlBronzeControlPlaneManager,
}


def build_source_to_bronze_control_manager(
    name: str,
    connection_string: str,
    *,
    sql_statements_directory: str | Path,
) -> BronzeControlPlaneManager:
    """Build one lazy SQL-backed manager.

    Args:
        name: FABRIC, DEV_FABRIC_SQL, or DEV_LOCAL_SQL.
        connection_string: Native SQL Server connection string for that backend.
        sql_statements_directory: Directory with the complete Bronze SQL profile.

    Returns:
        A Bronze manager ready for health checks, configuration loading, and preparation.

    Raises:
        ValueError: The mode, connection string, or SQL statements directory is invalid.
    """
    manager = _MANAGERS.get(name)
    if manager is None:
        raise ValueError("manager name must be FABRIC, DEV_FABRIC_SQL, or DEV_LOCAL_SQL")
    return manager(connection_string, sql_statements_directory=sql_statements_directory)
