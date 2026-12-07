"""Read SQL Server's retained CDC change rows through bounded Spark JDBC queries."""

from hashlib import sha256
from typing import Any

from enterprise_fabric_framework.producer.capture.sql_server_cdc import (
    UNINITIALIZED_LSN,
    sql_server_lsn,
)
from enterprise_fabric_framework.producer.contracts import SourceBoundary

from .reader import DataFrame, SourceReader, SourceReaderError


class SqlServerCdcReader(SourceReader):
    """Read all CDC row images from one configured SQL Server capture instance per request."""

    supported_capture_modes = {"cdc": "read_cdc"}

    def __init__(self, spark: Any, *, url: str, username: str, password: str) -> None:
        self._spark = spark
        self._jdbc_options = {
            "url": url,
            "user": username,
            "password": password,
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        }

    def prepare_boundary(self, source_object: str, boundary: SourceBoundary) -> SourceBoundary:
        instance = _capture_instance(source_object)
        checkpoint = sql_server_lsn(boundary.lower_bound)
        retained_min, captured_max, next_lsn, version = self._positions(instance, checkpoint)
        if boundary.source_version is not None and boundary.source_version != version:
            raise SourceReaderError("CDC_CAPTURE_INSTANCE_CHANGED")
        lower = retained_min if checkpoint == UNINITIALIZED_LSN else next_lsn
        if lower < retained_min:
            raise SourceReaderError("CDC_RETENTION_GAP")
        if captured_max < checkpoint:
            raise SourceReaderError("CDC_SOURCE_POSITION_REGRESSED")
        identity = f"{boundary.source_boundary_ref}:{version}:{lower}:{captured_max}"
        return SourceBoundary(
            source_boundary_ref="capture://" + sha256(identity.encode()).hexdigest(),
            source_version=version,
            lower_bound=lower,
            upper_bound=captured_max,
        )

    def read_cdc(
        self, table_name: str, *, lower_bound: str, upper_bound: str, version: int,
    ) -> DataFrame:
        """Read a pinned interval from the capture instance named by ``table_name``."""
        instance, lower, upper = self._validate_read_cdc(
            table_name, lower_bound=lower_bound, upper_bound=upper_bound, version=version,
        )
        if lower is None or upper is None or version is None:
            raise ValueError("SQL Server CDC requires pinned LSN bounds and capture instance version")
        minimum, maximum, next_lsn, actual_version = self._positions(instance, upper)
        if version != actual_version:
            raise SourceReaderError("CDC_CAPTURE_INSTANCE_CHANGED")
        if lower < minimum or upper < minimum:
            raise SourceReaderError("CDC_RETENTION_GAP")
        if upper > maximum:
            raise SourceReaderError("CDC_SOURCE_POSITION_REGRESSED")
        # Use a valid TVF interval for schema discovery when the cursor is already at the head.
        if lower > upper and lower != next_lsn:
            raise ValueError("invalid empty SQL Server CDC interval")
        row_filter = " WHERE 1 = 0" if lower > upper else ""
        function = f"[fn_cdc_get_all_changes_{instance.replace(']', ']]')}]"
        return self._query(
            f"SELECT * FROM [cdc].{function}"
            f"({min(lower, upper)}, {upper}, N'all update old'){row_filter}"
        )

    def _validate_read_cdc(
        self, table_name: str, *, lower_bound: object, upper_bound: object, version: int | None,
    ) -> tuple[str, str | None, str | None]:
        instance = _capture_instance(table_name)
        if version is not None and (type(version) is not int or version < 0):
            raise ValueError("SQL Server CDC requires a nonnegative integer capture instance version")
        if (lower_bound is None) != (upper_bound is None):
            raise ValueError("SQL Server CDC requires both lower_bound and upper_bound")
        lower = sql_server_lsn(lower_bound) if lower_bound is not None else None
        upper = sql_server_lsn(upper_bound) if upper_bound is not None else None
        return instance, lower, upper

    def _positions(self, instance: str, position: str) -> tuple[str, str, str, int]:
        literal = instance.replace("'", "''")
        row = self._query(
            f"""SELECT CONVERT(char(22), sys.fn_cdc_get_min_lsn(N'{literal}'), 1) AS min_lsn,
                       CONVERT(char(22), sys.fn_cdc_get_max_lsn(), 1) AS max_lsn,
                       CONVERT(char(22), sys.fn_cdc_increment_lsn({position}), 1) AS next_lsn,
                       CONCAT(DB_NAME(), N':', object_id, N':',
                              CONVERT(varchar(23), create_date, 126)) AS instance_identity
                FROM cdc.change_tables WHERE capture_instance = N'{literal}'"""
        ).first()
        if row is None:
            raise SourceReaderError("CDC_CAPTURE_INSTANCE_UNAVAILABLE")
        if not row.min_lsn or not row.max_lsn or row.min_lsn == UNINITIALIZED_LSN:
            raise SourceReaderError("CDC_POSITION_UNAVAILABLE", retryable=True)
        minimum = sql_server_lsn(row.min_lsn)
        maximum = sql_server_lsn(row.max_lsn)
        if minimum > maximum:
            raise SourceReaderError("CDC_POSITION_UNAVAILABLE", retryable=True)
        version = int(sha256(row.instance_identity.encode()).hexdigest()[:15], 16)
        return minimum, maximum, sql_server_lsn(row.next_lsn), version

    def _query(self, query: str) -> DataFrame:
        return self._spark.read.format("jdbc").options(**self._jdbc_options, query=query).load()


def _capture_instance(value: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value.encode("utf-16-le")) > 200 or "\0" in value:
        raise ValueError("SQL Server CDC requires a capture instance name of up to 100 characters")
    return value
