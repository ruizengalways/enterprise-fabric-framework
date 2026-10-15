"""Connection-independent capture policies."""

from abc import ABC, abstractmethod
from datetime import datetime
from hashlib import sha256

from enterprise_fabric_framework.contracts import canonical_json
from enterprise_fabric_framework.producer_api import (
    ProducerExecutionSpec,
    SourceBoundary,
    SourceCaptureMode,
    SourceCursor,
)


class CaptureMethod(ABC):
    """Calculate a read boundary; never access connectors, SQL, or business rows."""

    @property
    @abstractmethod
    def capture_mode(self) -> SourceCaptureMode:
        """Declare the lifecycle category required by this algorithm."""
        raise NotImplementedError

    @abstractmethod
    def build_boundary(
        self,
        config: ProducerExecutionSpec,
        cursor: SourceCursor,
        run_started_at: datetime,
    ) -> SourceBoundary:
        """Use configuration, current leased cursor, and a fixed UTC start time."""
        raise NotImplementedError


def boundary_reference(config: ProducerExecutionSpec, lower=None, upper=None) -> str:
    """Identify the bounded selection without storing credentials or business data."""
    selection = canonical_json(
        {
            "source": config.source_object_ref,
            "source_reader_name": config.source_reader_name,
            "capture_mode": config.capture_mode.value,
            "capture_method_ref": config.capture_method_ref,
            "watermark_column": config.watermark_column,
            "lower": lower,
            "upper": upper,
        }
    )
    return "capture://" + sha256(selection.encode("utf-8")).hexdigest()
