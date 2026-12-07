"""Complete-source capture."""

from datetime import datetime

from enterprise_fabric_framework.producer.contracts import (
    CaptureMode,
    SourceBoundary,
    SourceCursor,
)
from .context import CaptureRequest

from .base import CaptureMethod, boundary_reference


class FullCapture(CaptureMethod):
    """Select every source row without reading or advancing a cursor."""

    capture_mode: CaptureMode = "FULL"

    def build_boundary(
        self,
        request: CaptureRequest,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        if request.capture_mode != "FULL":
            raise ValueError("FullCapture requires FULL capture_mode")
        return request.boundary or SourceBoundary(source_boundary_ref=boundary_reference(request))
