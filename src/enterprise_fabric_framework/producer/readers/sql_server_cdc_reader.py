"""Read SQL Server's retained CDC change rows through bounded Spark JDBC queries."""

from hashlib import sha256
from typing import Any

from datetime import datetime
import re

from pydantic import BaseModel, ConfigDict, Field, field_validator

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.schema import FrozenSchemaPolicy

from .reader import CapturedBatch, DataFrame, ReadCapabilities, SourceReader, SourceReaderError

SQL_SERVER_CDC_CURSOR_REF = "cursor.sql_server_cdc@1"
UNINITIALIZED_LSN = "0x00000000000000000000"


def sql_server_lsn(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"0x[0-9a-fA-F]{20}", value):
        raise ValueError("SQL Server CDC requires a binary(10) LSN in hexadecimal notation")
    return value.lower()


class _CdcReadPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    lower_bound: str
    upper_bound: str
    source_version: int = Field(ge=0, strict=True)

    @field_validator("lower_bound", "upper_bound")
    @classmethod
    def normalize_lsn(cls, value: str) -> str:
        return sql_server_lsn(value)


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

    def validate_config(
        self, config: SourceReadConfig, *, schema_policy: FrozenSchemaPolicy | None,
    ) -> ReadCapabilities:
        _capture_instance(config.source_ref)
        if config.read_mode != "INCREMENTAL" or config.reader_options != {"cursor_policy": "LSN"}:
            raise ValueError("SQL Server CDC requires INCREMENTAL with cursor_policy=LSN")
        return ReadCapabilities(requires_checkpoint=True)

    def plan_read(
        self, config: SourceReadConfig, *, position: CursorPosition | None, started_at: datetime,
    ) -> ReadPlan:
        checkpoint = UNINITIALIZED_LSN
        source_version = None
        if position is not None:
            if position.schema_ref != SQL_SERVER_CDC_CURSOR_REF:
                raise ValueError("unexpected SQL Server CDC cursor schema")
            checkpoint = sql_server_lsn(position.payload.get("lsn"))
            source_version = position.payload.get("source_version")
            if type(source_version) is not int or source_version < 0 or checkpoint == UNINITIALIZED_LSN:
                raise ValueError("invalid SQL Server CDC cursor")

        instance = _capture_instance(config.source_ref)
        retained_min, captured_max, next_lsn, version = self._positions(instance, checkpoint)
        if source_version is not None and source_version != version:
            raise SourceReaderError("CDC_CAPTURE_INSTANCE_CHANGED")
        lower = retained_min if checkpoint == UNINITIALIZED_LSN else next_lsn
        if lower < retained_min:
            raise SourceReaderError("CDC_RETENTION_GAP")
        if captured_max < checkpoint or captured_max == UNINITIALIZED_LSN:
            raise SourceReaderError("CDC_SOURCE_POSITION_REGRESSED")
        return ReadPlan(payload=_CdcReadPlan(
            lower_bound=lower, upper_bound=captured_max, source_version=version,
        ).model_dump(mode="json"))

    def read_batch(self, config: SourceReadConfig, *, plan: ReadPlan) -> CapturedBatch:
        selection = _CdcReadPlan.model_validate(plan.payload)
        dataframe = self.read_cdc(
            config.source_ref, lower_bound=selection.lower_bound, upper_bound=selection.upper_bound,
            version=selection.source_version,
        )
        return CapturedBatch(
            dataframe,
            next_position=CursorPosition(
                schema_ref=SQL_SERVER_CDC_CURSOR_REF,
                payload={"lsn": selection.upper_bound, "source_version": selection.source_version},
            ),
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
