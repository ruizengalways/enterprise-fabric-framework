"""Abstract source-reader contract for Source-to-Bronze implementations."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from inspect import signature
from typing import Any, ClassVar, Protocol

from enterprise_fabric_framework.producer.contracts import CursorPosition, ReadPlan, SourceReadConfig
from enterprise_fabric_framework.schema import FrozenSchemaPolicy

from .connection_health import ConnectionHealth, ConnectionHealthStatus

DataFrame = Any


class SourceReaderError(RuntimeError):
    """Source failure with a bounded diagnostic safe for persisted run evidence."""

    def __init__(self, code: str, *, retryable: bool = False) -> None:
        super().__init__(code)
        self.code = code
        self.retryable = retryable


class SourceReadable(Protocol):
    def read(self, table_name: str) -> DataFrame:
        """Read all rows from one configured physical source object."""


@dataclass(frozen=True, slots=True)
class SourceReadEvidence:
    """Record the selected method and arguments with optional source-native row counts."""

    capture_mode: str
    arguments: Mapping[str, object]
    source_row_count: int | None = None

    def __post_init__(self) -> None:
        if self.source_row_count is not None and self.source_row_count < 0:
            raise ValueError("source_row_count must be non-negative")


@dataclass(slots=True)
class SourceReadResult:
    """Spark rows and bounded evidence produced by one source read."""

    dataframe: DataFrame
    evidence: SourceReadEvidence


@dataclass(frozen=True, slots=True)
class ReadCapabilities:
    requires_checkpoint: bool


@dataclass(frozen=True, slots=True)
class CapturedBatch:
    dataframe: DataFrame
    next_position: CursorPosition | None = None
    source_row_count: int | None = None

    def __post_init__(self) -> None:
        if self.source_row_count is not None and (
            type(self.source_row_count) is not int or self.source_row_count < 0
        ):
            raise ValueError("source_row_count must be a nonnegative integer")


class SourceReader:
    """Dispatch calls to the read methods explicitly advertised by a source."""

    supported_capture_modes: ClassVar[Mapping[str, str]] = {}

    def _read_method_name(self, mode: str) -> str:
        if not isinstance(mode, str):
            raise TypeError("capture mode must be a string")
        method_name = self.supported_capture_modes.get(mode.lower())
        if method_name is None:
            supported = ", ".join(name.upper() for name in sorted(self.supported_capture_modes))
            raise NotImplementedError(
                f"{type(self).__name__} does not support {mode} reads "
                f"(supported capture modes: {supported or 'none'})"
            )
        return method_name

    def validate_read(self, mode: str, /, **args: object) -> None:
        """Check read arguments without I/O, allowing unpinned bounds during preflight."""
        method_name = self._read_method_name(mode)
        signature(getattr(self, method_name)).bind(**args)
        validator = getattr(self, f"_validate_{method_name}", None)
        if validator is not None:
            validator(**args)

    def read(self, mode: str, /, **args: object) -> SourceReadResult:
        """Call the selected source method with its own keyword arguments."""
        result = getattr(self, self._read_method_name(mode))(**args)
        if isinstance(result, SourceReadResult):
            return result
        return SourceReadResult(result, SourceReadEvidence(mode.upper(), args))

    def health(self) -> ConnectionHealth:
        """Return connection evidence when the reader implements a physical probe."""
        return ConnectionHealth(type(self).__name__, ConnectionHealthStatus.NOT_CONFIGURED)

    def close(self) -> None:
        """Release any resources owned by this reader."""

    def validate_config(
        self, config: SourceReadConfig, *, schema_policy: FrozenSchemaPolicy | None,
    ) -> ReadCapabilities:
        """Validate configuration without accessing the source."""
        raise NotImplementedError(f"{type(self).__name__} does not support managed batch reads")

    def plan_read(
        self, config: SourceReadConfig, *, position: CursorPosition | None, started_at: datetime,
    ) -> ReadPlan:
        """Use the committed position to plan a bounded read."""
        raise NotImplementedError

    def read_batch(self, config: SourceReadConfig, *, plan: ReadPlan) -> CapturedBatch:
        """Read the pinned plan and return the position reached by the batch."""
        raise NotImplementedError


def validate_watermark_parameters(
    watermark_column: str, lower_bound: object, upper_bound: object,
) -> None:
    if not isinstance(watermark_column, str) or not watermark_column.strip():
        raise ValueError("watermark_column is required for a WATERMARK read")
    if (lower_bound is None) != (upper_bound is None):
        raise ValueError("WATERMARK requires both lower_bound and upper_bound")


class SnapshotSourceReader(SourceReader):
    """Read complete snapshots through a source's table-name interface."""

    supported_capture_modes = {"full": "read_full"}

    def __init__(self, source: SourceReadable) -> None:
        self._source = source

    def health(self) -> ConnectionHealth:
        probe = getattr(self._source, "health", None)
        return probe() if callable(probe) else super().health()

    def read_full(self, table_name: str, *, version: str | int | None = None) -> DataFrame:
        self._validate_read_full(table_name, version=version)
        return self.snapshot(table_name)

    def snapshot(self, table_name: str) -> DataFrame:
        return self._source.read(table_name)

    def _validate_read_full(self, table_name: str, *, version: str | int | None = None) -> None:
        if not isinstance(table_name, str) or not table_name.strip():
            raise ValueError("table_name must not be empty")


__all__ = [
    "SnapshotSourceReader",
    "SourceReadEvidence",
    "SourceReadResult",
    "SourceReader",
    "SourceReaderError",
]
