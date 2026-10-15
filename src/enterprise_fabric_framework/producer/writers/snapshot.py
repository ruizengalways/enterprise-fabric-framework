"""Append-only SNAPSHOT Bronze writer."""

from enterprise_fabric_framework.producer_api import BronzeRepresentation

from .base import DeltaAppendBronzeWriter


class DeltaSnapshotWriter(DeltaAppendBronzeWriter):
    representation = BronzeRepresentation.SNAPSHOT


__all__ = ["DeltaSnapshotWriter"]
