"""Connection-independent capture policies."""

from abc import ABC, abstractmethod
from datetime import datetime
from hashlib import sha256

from enterprise_fabric_framework.contracts import canonical_json
from enterprise_fabric_framework.producer.contracts import (
    SourceBoundary,
    CaptureMode,
    SourceCursor,
)
from .context import CaptureRequest


class CaptureMethod(ABC):
    """Calculate a read boundary; never access connectors, SQL, or business rows."""

    @property
    @abstractmethod
    def capture_mode(self) -> CaptureMode:
        """Declare the lifecycle category required by this algorithm."""
        raise NotImplementedError

    @abstractmethod
    def build_boundary(
        self,
        request: CaptureRequest,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        """Use configuration, current leased cursor, and a fixed UTC start time."""
        raise NotImplementedError


def boundary_reference(request: CaptureRequest, lower=None, upper=None) -> str:
    """Identify the bounded selection without storing credentials or business data."""
    selection = canonical_json(
        {
            "source": request.source_ref,
            "source_reader_name": request.source_reader_name,
            "capture_mode": request.capture_mode,
            "watermark_column": request.watermark_column,
            "lower": lower,
            "upper": upper,
        }
    )
    return "capture://" + sha256(selection.encode("utf-8")).hexdigest()
