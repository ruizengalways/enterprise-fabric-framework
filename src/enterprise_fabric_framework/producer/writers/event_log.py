"""Append-only EVENT_LOG Bronze writer."""

from enterprise_fabric_framework.producer_api import BronzeRepresentation

from .base import DeltaAppendBronzeWriter


class DeltaEventLogWriter(DeltaAppendBronzeWriter):
    representation = BronzeRepresentation.EVENT_LOG


__all__ = ["DeltaEventLogWriter"]
