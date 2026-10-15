"""Control-plane lease ownership and fencing evidence."""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from enterprise_fabric_framework.contracts import JsonContract
from enterprise_fabric_framework.producer_api import LeaseConflictError


class Lease(JsonContract):
    schema_version: Literal[1] = 1
    resource_key: str = Field(min_length=1)
    lease_id: str = Field(min_length=1)
    owner_run_id: str = Field(min_length=1)
    owner_id: str = Field(min_length=1)
    fencing_token: int = Field(ge=1)
    expires_at: str = Field(min_length=1)


__all__ = ["Lease", "LeaseConflictError"]
