"""Common contract primitives; concrete contracts live with their owning subsystem."""

from .common import (
    CapabilityRef,
    EvidenceRef,
    JsonContract,
    JsonScalar,
    RunResult,
    canonical_json,
)

__all__ = [
    "CapabilityRef",
    "EvidenceRef",
    "JsonContract",
    "JsonScalar",
    "RunResult",
    "canonical_json",
]
