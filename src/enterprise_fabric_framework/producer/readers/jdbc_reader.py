"""JDBC source-reader implementation."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
import re
from typing import Any

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.schema import FrozenSchemaPolicy

from . import jdbc_keyset
from .connection_health import ConnectionHealth, ConnectionHealthStatus
from .reader import CapturedBatch, DataFrame, ReadCapabilities, validate_watermark_parameters
from .timestamp_table_reader import TimestampTableReader, filter_interval


_JDBC_TABLE_REF = re.compile(
    r"[A-Za-z_][A-Za-z0-9_$#@]*(?:\.[A-Za-z_][A-Za-z0-9_$#@]*)*\Z"
)
_RESERVED_OPTIONS = frozenset({"dbtable", "password", "query", "url", "user"})


class JdbcReader(TimestampTableReader):
    """Read JDBC snapshots and bounded timestamp or key ranges through Spark."""

    def __init__(
        self,
        spark: Any,
        *,
        url: str,
        username: str,
        password: str,
        options: Mapping[str, str] | None = None,
    ) -> None:
        """Configure one reader and connection for reuse across this pipeline's tables."""
        if not isinstance(url, str) or not url.strip():
            raise ValueError("JDBC url must not be empty")
        if not isinstance(username, str) or not username.strip():
            raise ValueError("JDBC username must not be empty")
        if not isinstance(password, str) or not password:
            raise ValueError("JDBC password must not be empty")
        connection_options = {} if options is None else options
        if not isinstance(connection_options, Mapping) or not all(
            isinstance(key, str) and isinstance(value, str)
            for key, value in connection_options.items()
        ):
            raise ValueError("JDBC options must contain only string values")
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

    def validate_config(
        self, config: SourceReadConfig, *, schema_policy: FrozenSchemaPolicy | None,
    ) -> ReadCapabilities:
        if jdbc_keyset.handles(config):
            _validate_table_ref(config.source_ref)
            jdbc_keyset.validate_options(config, schema_policy)
            return ReadCapabilities(requires_checkpoint=True)
        return super().validate_config(config, schema_policy=schema_policy)

    def plan_read(
        self, config: SourceReadConfig, *, position: CursorPosition | None, started_at: datetime,
    ) -> ReadPlan:
        if jdbc_keyset.handles(config):
            return jdbc_keyset.plan_range(config, position, self.snapshot)
        return super().plan_read(config, position=position, started_at=started_at)

    def read_batch(self, config: SourceReadConfig, *, plan: ReadPlan) -> CapturedBatch:
        if jdbc_keyset.handles(config):
            return jdbc_keyset.read_range(config, plan, self.snapshot)
        return super().read_batch(config, plan=plan)

    def read_full(self, table_name: str, *, version: int | None = None) -> DataFrame:
        self._validate_read_full(table_name, version=version)
        return self.snapshot(table_name)

    def read_watermark(
        self, table_name: str, *, watermark_column: str, lower_bound: object,
        upper_bound: object, version: int | None = None,
    ) -> DataFrame:
        self._validate_read_watermark(
            table_name, watermark_column=watermark_column,
            lower_bound=lower_bound, upper_bound=upper_bound, version=version,
        )
        if lower_bound is None:
            raise ValueError("WATERMARK requires pinned bounds")
        dataframe = self.snapshot(table_name)
        return filter_interval(dataframe, watermark_column, lower_bound, upper_bound)

    def _validate_read_full(self, table_name: str, *, version: int | None = None) -> None:
        _validate_table_ref(table_name)
        if version is not None:
            raise ValueError("JDBC reader does not support source-version reads")

    def _validate_read_watermark(
        self, table_name: str, *, watermark_column: str, lower_bound: object,
        upper_bound: object, version: int | None = None,
    ) -> None:
        self._validate_read_full(table_name, version=version)
        validate_watermark_parameters(watermark_column, lower_bound, upper_bound)

    def snapshot(self, table_name: str) -> DataFrame:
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
        """Execute a constant query through the configured Spark JDBC connection."""

        options = {
            name: value for name, value in self._connection_options.items()
            if name.lower() not in {"partitioncolumn", "lowerbound", "upperbound", "numpartitions"}
        }
        try:
            row = (
                self._spark.read.format("jdbc")
                .option("url", self._url)
                .option("query", "SELECT 1 AS healthy")
                .options(**options)
                .load()
                .first()
            )
            if row is None or row[0] != 1:
                raise RuntimeError("JDBC health query did not return 1")
        except Exception as error:
            return ConnectionHealth(
                connector_type=type(self).__name__,
                status=ConnectionHealthStatus.UNHEALTHY,
                detail=type(error).__name__,
            )
        return ConnectionHealth(
            connector_type=type(self).__name__,
            status=ConnectionHealthStatus.HEALTHY,
        )

def _validate_table_ref(table_ref: str) -> str:
    if not isinstance(table_ref, str) or not _JDBC_TABLE_REF.fullmatch(table_ref):
        raise ValueError("JDBC table reference must be a dotted identifier")
    return table_ref


__all__ = ["JdbcReader"]
