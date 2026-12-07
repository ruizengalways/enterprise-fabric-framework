"""Bounded connection health results."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class ConnectionHealthStatus(StrEnum):
    """The bounded outcome of a connector health check."""

    HEALTHY = "HEALTHY"
    UNHEALTHY = "UNHEALTHY"
    NOT_CONFIGURED = "NOT_CONFIGURED"


@dataclass(frozen=True, slots=True)
class ConnectionHealth:
    """Bounded evidence returned by a connector health check."""

    connector_type: str
    status: ConnectionHealthStatus
    resource_ref: str | None = None
    detail: str | None = None


__all__ = ["ConnectionHealth", "ConnectionHealthStatus"]
