"""Bounded feed templates. Deployment adapters supply Spark frames and source metadata."""

from collections.abc import Callable
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.schema import FrozenSchemaPolicy

from .reader import CapturedBatch, DataFrame, ReadCapabilities, SourceReader, SourceReaderError


class _TokenOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    cursor_policy: Literal["TOKEN"]
    page_size: int = Field(gt=0)
    max_pages: int = Field(gt=0)


class _VersionOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    cursor_policy: Literal["VERSION"]
    first_version: int = Field(ge=0)


def _checkpoint_value(config, position, schema_ref, field):
    if position.schema_ref != schema_ref or position.payload.get("source") != config.source_ref:
        raise ValueError("incompatible feed checkpoint")
    return position.payload.get(field)


class TokenReader(SourceReader):
    """Fetch one finite sync cycle. The adapter resolves protected references and handles expiry.

    fetch_page(source, start_ref, page_token, page_size) returns a Spark DataFrame,
    a transient next-page token or None, and a durable sync reference on the final page.
    """

    schema_ref = "cursor.token@1"

    def __init__(
        self,
        fetch_page: Callable[[str, str | None, str | None, int], tuple[DataFrame, str | None, str | None]] | None = None,
    ):
        self.fetch_page = fetch_page

    def validate_config(self, config: SourceReadConfig, *, schema_policy: FrozenSchemaPolicy | None) -> ReadCapabilities:
        if config.read_mode != "INCREMENTAL" or not callable(self.fetch_page):
            raise ValueError("TOKEN requires INCREMENTAL and a bound page adapter")
        _TokenOptions.model_validate(config.reader_options)
        return ReadCapabilities(requires_checkpoint=True)

    def plan_read(self, config: SourceReadConfig, *, position: CursorPosition | None, started_at: datetime) -> ReadPlan:
        start = None
        if position is not None:
            start = _checkpoint_value(config, position, self.schema_ref, "token_ref")
            if not isinstance(start, str) or not start.strip():
                raise ValueError("invalid token reference")
        return ReadPlan(payload={"source": config.source_ref, "start_ref": start, **config.reader_options})

    def read_batch(self, config: SourceReadConfig, *, plan: ReadPlan) -> CapturedBatch:
        if self.fetch_page is None or plan.payload.get("source") != config.source_ref:
            raise ValueError("invalid TOKEN binding or plan")
        options = _TokenOptions.model_validate(config.reader_options)
        start = plan.payload["start_ref"]
        if plan.payload != {"source": config.source_ref, "start_ref": start, **config.reader_options}:
            raise ValueError("TOKEN request changed after pinning")
        if start is not None and (not isinstance(start, str) or not start.strip()):
            raise ValueError("invalid pinned token reference")
        frame = None
        page_token = None
        for _ in range(options.max_pages):
            page, page_token, sync_ref = self.fetch_page(config.source_ref, start, page_token, options.page_size)
            frame = page if frame is None else frame.unionByName(page)
            if page_token is None:
                if not isinstance(sync_ref, str) or not sync_ref.strip():
                    raise SourceReaderError("TOKEN_MISSING_SYNC_REFERENCE")
                return CapturedBatch(frame, next_position=CursorPosition(
                    schema_ref=self.schema_ref, payload={"source": config.source_ref, "token_ref": sync_ref},
                ))
            if not isinstance(page_token, str) or not page_token.strip():
                raise SourceReaderError("TOKEN_INVALID_PAGE")
        raise SourceReaderError("TOKEN_INCOMPLETE_BATCH")


class VersionReader(SourceReader):
    """Read an inclusive version range. The adapter must fail on gaps or source reset.

    bounds(source) returns (earliest_retained, latest). read_changes(source, first, last)
    returns a typed empty Spark frame when first > last.
    """

    schema_ref = "cursor.version@1"

    def __init__(
        self, bounds: Callable[[str], tuple[int, int]] | None = None,
        read_changes: Callable[[str, int, int], DataFrame] | None = None,
    ):
        self.bounds = bounds
        self.read_changes = read_changes

    def validate_config(self, config: SourceReadConfig, *, schema_policy: FrozenSchemaPolicy | None) -> ReadCapabilities:
        if config.read_mode != "INCREMENTAL" or not callable(self.bounds) or not callable(self.read_changes):
            raise ValueError("VERSION requires INCREMENTAL and bound source adapters")
        _VersionOptions.model_validate(config.reader_options)
        return ReadCapabilities(requires_checkpoint=True)

    def plan_read(self, config: SourceReadConfig, *, position: CursorPosition | None, started_at: datetime) -> ReadPlan:
        first = _VersionOptions.model_validate(config.reader_options).first_version
        if position is not None:
            previous = _checkpoint_value(config, position, self.schema_ref, "version")
            if type(previous) is not int or previous < first:
                raise ValueError("invalid committed source version")
            first = previous + 1
        if self.bounds is None:
            raise ValueError("missing version source")
        minimum, last = self.bounds(config.source_ref)
        if type(minimum) is not int or type(last) is not int or not 0 <= minimum <= last:
            raise SourceReaderError("VERSION_INVALID_RANGE")
        if first < minimum:
            raise SourceReaderError("VERSION_RETENTION_GAP")
        if first > last + (1 if position else 0):
            raise SourceReaderError("VERSION_OUT_OF_RANGE")
        return ReadPlan(payload={"source": config.source_ref, "first": first, "last": last})

    def read_batch(self, config: SourceReadConfig, *, plan: ReadPlan) -> CapturedBatch:
        first, last = plan.payload["first"], plan.payload["last"]
        if (
            self.read_changes is None or plan.payload.get("source") != config.source_ref
            or type(first) is not int or type(last) is not int or last < 0 or not 0 <= first <= last + 1
        ):
            raise ValueError("invalid VERSION binding or plan")
        return CapturedBatch(
            self.read_changes(config.source_ref, first, last),
            next_position=CursorPosition(
                schema_ref=self.schema_ref, payload={"source": config.source_ref, "version": last},
            ),
        )
