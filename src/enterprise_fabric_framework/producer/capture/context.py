"""Inputs used by a capture algorithm to calculate a source selection."""

from dataclasses import dataclass
from datetime import datetime

from enterprise_fabric_framework.producer.contracts import (
    ProducerExecutionSpec,
    SourceBoundary,
    CaptureMode,
)


@dataclass(frozen=True, slots=True)
class CaptureRequest:
    source_ref: str
    source_reader_name: str
    capture_mode: CaptureMode
    watermark_column: str | None = None
    watermark_initial_value: datetime | None = None
    watermark_lookback_seconds: int = 0
    boundary: SourceBoundary | None = None

    @classmethod
    def from_spec(cls, spec: ProducerExecutionSpec) -> "CaptureRequest":
        """Project the capture settings from a prepared execution spec."""
        return cls(
            source_ref=spec.source_ref,
            source_reader_name=spec.source_reader,
            capture_mode=spec.read_mode,
            watermark_column=spec.watermark_column,
            watermark_initial_value=spec.watermark_initial_value,
            watermark_lookback_seconds=spec.watermark_lookback_seconds,
            boundary=spec.boundary,
        )
