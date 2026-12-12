"""Timestamp-based batch reads for JDBC and Delta Sharing tables."""

from datetime import datetime, timedelta
from typing import Literal, Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.schema import FrozenSchemaPolicy
from enterprise_fabric_framework.utils.temporal import utc_timestamp

from .reader import CapturedBatch, DataFrame, ReadCapabilities, SourceReader, SourceReadResult

_TIMESTAMP_CURSOR = "cursor.timestamp_watermark@1"


class _TimestampOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cursor_policy: Literal["TIMESTAMP"]
    cursor_column: str = Field(pattern=r"\S")
    initial_value: AwareDatetime
    lookback_seconds: int = Field(default=0, ge=0, strict=True)

    @field_validator("initial_value", mode="before")
    @classmethod
    def parse_timestamp(cls, value: object) -> datetime:
        return utc_timestamp(value)


class _TimestampPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_version: int | None = Field(default=None, ge=0, strict=True)
    lower_bound: AwareDatetime | None = None
    upper_bound: AwareDatetime | None = None

    @model_validator(mode="after")
    def validate_bounds(self) -> Self:
        if (self.lower_bound is None) != (self.upper_bound is None):
            raise ValueError("both bounds must be supplied together")
        if self.lower_bound is not None and self.upper_bound is not None:
            if self.lower_bound > self.upper_bound:
                raise ValueError("lower bound exceeds upper bound")
        return self


def filter_interval(frame: DataFrame, column: str, lower: object, upper: object) -> DataFrame:
    if frame.schema[column].dataType.typeName() != "timestamp":
        raise ValueError("TIMESTAMP requires a Spark timestamp column")
    return frame.where((frame[column] >= lower) & (frame[column] < upper))


class TimestampTableReader(SourceReader):
    """A table reader with full and timestamp-watermark batch reads."""

    supported_capture_modes = {"full": "read_full", "watermark": "read_watermark"}

    def validate_config(
        self, config: SourceReadConfig, *, schema_policy: FrozenSchemaPolicy | None,
    ) -> ReadCapabilities:
        mode = config.read_mode
        if mode == "FULL":
            if config.reader_options:
                raise ValueError("FULL does not accept reader options")
            self.validate_read(mode, table_name=config.source_ref, version=None)
            return ReadCapabilities(requires_checkpoint=False)

        options = _TimestampOptions.model_validate(config.reader_options)
        if schema_policy is not None:
            schema_policy.validate_cursor_column(options.cursor_column)
        self.validate_read(
            "watermark", table_name=config.source_ref, watermark_column=options.cursor_column,
            lower_bound=None, upper_bound=None, version=None,
        )
        return ReadCapabilities(requires_checkpoint=True)

    def plan_read(
        self, config: SourceReadConfig, *, position: CursorPosition | None, started_at: datetime,
    ) -> ReadPlan:
        if config.read_mode == "FULL":
            if position is not None:
                raise ValueError("FULL does not use a checkpoint")
            plan = _TimestampPlan(source_version=self._source_version(config.source_ref))
        else:
            options = _TimestampOptions.model_validate(config.reader_options)
            initial = options.initial_value
            watermark = initial
            if position is not None:
                if position.schema_ref != _TIMESTAMP_CURSOR:
                    raise ValueError("unexpected timestamp cursor schema")
                watermark = utc_timestamp(position.payload.get("watermark"))
            upper = utc_timestamp(started_at)
            if not initial <= watermark <= upper:
                raise ValueError("watermark is outside the configured interval")
            # Clamp before subtraction to avoid underflow for an oversized lookback.
            elapsed = (watermark - initial).total_seconds()
            lower = (
                initial if options.lookback_seconds >= elapsed
                else watermark - timedelta(seconds=options.lookback_seconds)
            )
            plan = _TimestampPlan(
                source_version=self._source_version(config.source_ref),
                lower_bound=lower, upper_bound=upper,
            )
        return ReadPlan(payload=plan.model_dump(mode="json"))

    def read_batch(self, config: SourceReadConfig, *, plan: ReadPlan) -> CapturedBatch:
        selection = _TimestampPlan.model_validate(plan.payload)
        position = None
        if config.read_mode == "FULL":
            if selection.lower_bound is not None:
                raise ValueError("FULL does not accept timestamp bounds")
            result = self.read_full(config.source_ref, version=selection.source_version)
        else:
            lower, upper = selection.lower_bound, selection.upper_bound
            if lower is None or upper is None:
                raise ValueError("TIMESTAMP requires pinned bounds")
            options = _TimestampOptions.model_validate(config.reader_options)
            result = self.read_watermark(
                config.source_ref, version=selection.source_version, watermark_column=options.cursor_column,
                lower_bound=lower.isoformat(), upper_bound=upper.isoformat(),
            )
            position = CursorPosition(
                schema_ref=_TIMESTAMP_CURSOR,
                payload={"watermark": upper.isoformat(), "source_version": selection.source_version},
            )

        # Physical overrides can supply a source count. Plain Spark reads need no wrapper.
        if isinstance(result, SourceReadResult):
            return CapturedBatch(
                result.dataframe, next_position=position, source_row_count=result.evidence.source_row_count,
            )
        return CapturedBatch(result, next_position=position)

    def read_full(self, table_name: str, *, version: int | None):
        raise NotImplementedError

    def read_watermark(
        self, table_name: str, *, watermark_column: str, lower_bound: object,
        upper_bound: object, version: int | None,
    ):
        raise NotImplementedError

    def _source_version(self, table_name: str) -> int | None:
        return None
