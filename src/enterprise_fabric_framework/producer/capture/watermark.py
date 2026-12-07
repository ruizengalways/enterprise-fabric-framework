"""Timestamp watermark capture with configurable overlap."""

from datetime import datetime, timedelta

from enterprise_fabric_framework.producer.contracts import (
    CaptureMode,
    SourceBoundary,
    SourceCursor,
)
from enterprise_fabric_framework.utils.temporal import utc_timestamp

from .base import CaptureMethod, boundary_reference
from .context import CaptureRequest


class WatermarkCapture(CaptureMethod):
    """Read [max(initial, cursor - lookback), run start); advance to the upper bound.

    Both source timestamps and the Spark session must use UTC semantics. Subclass
    ``build_boundary`` for a different upper-bound or lookback algorithm; connection
    handling remains with the reader.
    """

    capture_mode: CaptureMode = "WATERMARK"

    def build_boundary(
        self,
        request: CaptureRequest,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        if request.capture_mode != "WATERMARK":
            raise ValueError("WatermarkCapture requires WATERMARK capture_mode")
        upper = utc_timestamp(run_started_at)
        checkpoint = (
            utc_timestamp(cursor.cursor_payload.get("watermark")) if cursor.row_version else None
        )
        if request.boundary is not None:
            pinned_lower = utc_timestamp(request.boundary.lower_bound)
            pinned_upper = utc_timestamp(request.boundary.upper_bound)
            if pinned_lower > pinned_upper or pinned_upper > upper:
                raise ValueError("pinned watermark boundary is outside the invocation interval")
            if checkpoint is not None and pinned_upper < checkpoint:
                raise ValueError("pinned watermark boundary precedes the cursor")
            if request.watermark_initial_value is not None:
                initial = utc_timestamp(request.watermark_initial_value)
                if pinned_lower < initial or (checkpoint is not None and checkpoint < initial):
                    raise ValueError("pinned boundary or cursor precedes the initial watermark")
            return request.boundary
        initial = utc_timestamp(request.watermark_initial_value)
        if checkpoint is None:
            checkpoint = initial
        if checkpoint < initial:
            raise ValueError("cursor watermark precedes watermark_initial_value")
        if checkpoint > upper:
            raise ValueError("cursor watermark exceeds run start time")
        lower = max(initial, checkpoint - timedelta(seconds=request.watermark_lookback_seconds))
        lower_value = lower.isoformat()
        upper_value = upper.isoformat()
        return SourceBoundary(
            source_boundary_ref=boundary_reference(request, lower_value, upper_value),
            lower_bound=lower_value,
            upper_bound=upper_value,
        )
