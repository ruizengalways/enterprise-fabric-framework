"""Complete-source capture."""

from datetime import datetime

from enterprise_fabric_framework.producer_api import (
    ProducerExecutionSpec,
    SourceBoundary,
    SourceCaptureMode,
    SourceCursor,
)

from .base import CaptureMethod, boundary_reference


class FullCapture(CaptureMethod):
    """Select every source row without reading or advancing a cursor."""

    capture_mode = SourceCaptureMode.FULL

    def build_boundary(
        self,
        config: ProducerExecutionSpec,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        if config.capture_mode is not SourceCaptureMode.FULL:
            raise ValueError("FullCapture requires FULL capture_mode")
        return config.boundary or SourceBoundary(source_boundary_ref=boundary_reference(config))
