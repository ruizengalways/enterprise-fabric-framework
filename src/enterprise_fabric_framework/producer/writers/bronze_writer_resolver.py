"""Bronze-writer resolvers owned by the writer package."""

from __future__ import annotations

from abc import ABC, abstractmethod

from .base import BronzeWriter
from .event_log import DeltaEventLogWriter
from .snapshot import DeltaSnapshotWriter

SUPPORTED_BRONZE_WRITER_REFS = frozenset(
    {
        "delta_event_log@1",
        "delta_snapshot@1",
    }
)


class BronzeWriterResolver(ABC):
    """Resolve a frozen Bronze-writer reference within the writer package."""

    @property
    @abstractmethod
    def supported_refs(self) -> frozenset[str]:
        """Return the stable references provided by this released resolver."""

        raise NotImplementedError

    @abstractmethod
    def resolve(self, writer_ref: str) -> BronzeWriter:
        """Build the writer selected by a frozen implementation reference."""

        raise NotImplementedError


class DefaultBronzeWriterResolver(BronzeWriterResolver):
    """Resolve the certified append-only Delta writers."""

    @property
    def supported_refs(self) -> frozenset[str]:
        return SUPPORTED_BRONZE_WRITER_REFS

    def resolve(self, writer_ref: str) -> BronzeWriter:
        if writer_ref == "delta_event_log@1":
            return DeltaEventLogWriter()
        if writer_ref == "delta_snapshot@1":
            return DeltaSnapshotWriter()
        raise LookupError(f"unsupported Bronze-writer reference: {writer_ref}")


__all__ = [
    "BronzeWriterResolver",
    "DefaultBronzeWriterResolver",
    "SUPPORTED_BRONZE_WRITER_REFS",
]
