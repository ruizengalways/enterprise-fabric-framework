"""Physical Spark JDBC connector."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any

from .connectors import ConnectionHealth, ConnectionHealthStatus, Connector

DataFrame = Any
SparkSession = Any

_JDBC_TABLE_REF = re.compile(
    r"[A-Za-z_][A-Za-z0-9_$#@]*(?:\.[A-Za-z_][A-Za-z0-9_$#@]*)*\Z"
)
_RESERVED_OPTIONS = frozenset({"dbtable", "password", "query", "url", "user"})


class JdbcConnector(Connector):
    """Read JDBC tables using connection values supplied only at runtime."""

    def __init__(
        self,
        spark: SparkSession,
        url: str,
        username: str,
        password: str,
        connection_options: Mapping[str, str],
        *,
        health_check_resource: str | None = None,
    ) -> None:
        if not url.strip():
            raise ValueError("JDBC url must not be empty")
        if not username.strip():
            raise ValueError("JDBC username must not be empty")
        if not password:
            raise ValueError("JDBC password must not be empty")
        invalid_options = sorted(
            option for option in connection_options if option.lower() in _RESERVED_OPTIONS
        )
        if invalid_options:
            raise ValueError(
                "JDBC connection options contain reserved names: "
                + ",".join(invalid_options)
            )
        if any(not key.strip() or not value.strip() for key, value in connection_options.items()):
            raise ValueError("JDBC connection option names and values must not be empty")

        self._spark = spark
        self._url = url
        self._connection_options = dict(connection_options)
        self._connection_options["user"] = username
        self._connection_options["password"] = password
        self._health_check_resource = (
            _validate_table_ref(health_check_resource)
            if health_check_resource is not None
            else None
        )

    def read(self, table_name: str) -> DataFrame:
        """Read one dotted table identifier through Spark's JDBC data source."""

        table_ref = _validate_table_ref(table_name)
        return (
            self._spark.read.format("jdbc")
            .option("url", self._url)
            .option("dbtable", table_ref)
            .options(**self._connection_options)
            .load()
        )

    def health(self) -> ConnectionHealth:
        """Read at most one row from the configured table to prove JDBC access."""

        if self._health_check_resource is None:
            return ConnectionHealth(
                connector_type=type(self).__name__,
                status=ConnectionHealthStatus.NOT_CONFIGURED,
                detail="health_check_resource is not configured",
            )
        try:
            self.read(self._health_check_resource).limit(1).count()
        except Exception as error:
            return ConnectionHealth(
                connector_type=type(self).__name__,
                status=ConnectionHealthStatus.UNHEALTHY,
                resource_ref=self._health_check_resource,
                detail=type(error).__name__,
            )
        return ConnectionHealth(
            connector_type=type(self).__name__,
            status=ConnectionHealthStatus.HEALTHY,
            resource_ref=self._health_check_resource,
        )


def _validate_table_ref(table_ref: str) -> str:
    if not _JDBC_TABLE_REF.fullmatch(table_ref):
        raise ValueError("JDBC table reference must be a dotted identifier")
    return table_ref


__all__ = ["JdbcConnector"]
