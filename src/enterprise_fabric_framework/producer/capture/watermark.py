"""Timestamp watermark capture with configurable overlap."""

from datetime import datetime, timedelta, timezone

from enterprise_fabric_framework.producer_api import (
    ProducerExecutionSpec,
    SourceBoundary,
    SourceCaptureMode,
    SourceCursor,
)

from .base import CaptureMethod, boundary_reference


def utc_timestamp(value: object) -> datetime:
    """Require an explicit timezone; never guess the source's timezone."""
    if not isinstance(value, (str, datetime)):
        raise ValueError("watermark must be an ISO timestamp with an explicit timezone")
    timestamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("watermark must have an explicit timezone")
    return timestamp.astimezone(timezone.utc)


class WatermarkCapture(CaptureMethod):
    """Read [max(initial, cursor - lookback), run start); advance to the upper bound.

    Both source timestamps and the Spark session must use UTC semantics. Subclass
    ``build_boundary`` for a different upper-bound or lookback algorithm; connection
    handling remains with the reader.
    """

    capture_mode = SourceCaptureMode.WATERMARK

    def build_boundary(
        self,
        config: ProducerExecutionSpec,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        if config.capture_mode is not SourceCaptureMode.WATERMARK:
            raise ValueError("WatermarkCapture requires WATERMARK capture_mode")
        if config.boundary is not None:
            return config.boundary
        initial = utc_timestamp(config.watermark_initial_value)
        upper = utc_timestamp(run_started_at)
        checkpoint = (
            utc_timestamp(cursor.cursor_payload.get("watermark"))
            if cursor.row_version > 0
            else initial
        )
        if checkpoint < initial:
            raise ValueError("cursor watermark precedes watermark_initial_value")
        if checkpoint > upper:
            raise ValueError("cursor watermark exceeds run start time")
        lower = max(initial, checkpoint - timedelta(seconds=config.watermark_lookback_seconds))
        lower_value = lower.isoformat()
        upper_value = upper.isoformat()
        return SourceBoundary(
            source_boundary_ref=boundary_reference(config, lower_value, upper_value),
            lower_bound=lower_value,
            upper_bound=upper_value,
        )
