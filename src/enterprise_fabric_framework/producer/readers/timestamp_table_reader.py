"""Timestamp-based batch reads for JDBC and Delta Sharing tables."""

from datetime import datetime, timedelta
from typing import Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.schema import FrozenSchemaPolicy
from enterprise_fabric_framework.utils.temporal import utc_timestamp

from .reader import CapturedBatch, ReadCapabilities, SourceReader

_TIMESTAMP_CURSOR = "cursor.timestamp_watermark@1"


class _WatermarkOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    watermark_column: str = Field(pattern=r"\S")
    initial_watermark_utc: AwareDatetime
    lookback_seconds: int = Field(default=0, ge=0, strict=True)

    @field_validator("initial_watermark_utc", mode="before")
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


class TimestampTableReader(SourceReader):
    """A table reader with full and timestamp-watermark batch reads."""

    supported_capture_modes = {"full": "read_full", "watermark": "read_watermark"}

    def validate_config(
        self, config: SourceReadConfig, *, schema_policy: FrozenSchemaPolicy | None,
    ) -> ReadCapabilities:
        mode = config.read_mode.upper()
        if mode == "FULL":
            if config.reader_options:
                raise ValueError("FULL does not accept reader options")
            self.validate_read(mode, table_name=config.source_ref, version=None)
            return ReadCapabilities(requires_checkpoint=False)

        self._read_method_name(mode)
        options = _WatermarkOptions.model_validate(config.reader_options)
        if schema_policy is not None:
            schema_policy.validate_watermark_column(options.watermark_column)
        self.validate_read(
            mode, table_name=config.source_ref, watermark_column=options.watermark_column,
            lower_bound=None, upper_bound=None, version=None,
        )
        return ReadCapabilities(requires_checkpoint=True)

    def plan_read(
        self, config: SourceReadConfig, *, position: CursorPosition | None, started_at: datetime,
    ) -> ReadPlan:
        if config.read_mode.upper() == "FULL":
            if position is not None:
                raise ValueError("FULL does not use a checkpoint")
            plan = _TimestampPlan(source_version=self._source_version(config.source_ref))
        else:
            options = _WatermarkOptions.model_validate(config.reader_options)
            initial = options.initial_watermark_utc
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
        mode = config.read_mode.upper()
        args = {"table_name": config.source_ref, "version": selection.source_version}
        if mode == "FULL":
            if selection.lower_bound is not None:
                raise ValueError("FULL does not accept timestamp bounds")
            result = self.read(mode, **args)
            return CapturedBatch(result.dataframe, source_row_count=result.evidence.source_row_count)

        lower, upper = selection.lower_bound, selection.upper_bound
        if lower is None or upper is None:
            raise ValueError("WATERMARK requires pinned bounds")
        options = _WatermarkOptions.model_validate(config.reader_options)
        result = self.read(
            mode, **args, watermark_column=options.watermark_column,
            lower_bound=lower.isoformat(), upper_bound=upper.isoformat(),
        )
        return CapturedBatch(
            result.dataframe,
            next_position=CursorPosition(
                schema_ref=_TIMESTAMP_CURSOR,
                payload={"watermark": upper.isoformat(), "source_version": selection.source_version},
            ),
            source_row_count=result.evidence.source_row_count,
        )

    def _source_version(self, table_name: str) -> int | None:
        return None
