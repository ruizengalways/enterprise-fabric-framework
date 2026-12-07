"""Append-only SNAPSHOT Bronze writer."""

from .base import DeltaAppendBronzeWriter


class DeltaSnapshotWriter(DeltaAppendBronzeWriter):
    """Append snapshot rows to a Delta table."""


__all__ = ["DeltaSnapshotWriter"]
