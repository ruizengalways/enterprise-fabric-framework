"""Append-only EVENT_LOG Bronze writer."""

from .base import DeltaAppendBronzeWriter


class DeltaEventLogWriter(DeltaAppendBronzeWriter):
    """Append event records to a Delta table."""


__all__ = ["DeltaEventLogWriter"]
