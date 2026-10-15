"""Common immutable primitives for bounded framework contracts."""

from __future__ import annotations

from hashlib import sha256
import json
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field

JsonScalar = str | int | float | bool | None
CapabilityRef = Annotated[
    str,
    Field(min_length=3, max_length=128, pattern=r"^[a-z][a-z0-9_.-]*@[1-9][0-9]*$"),
]
EvidenceRef = Annotated[str, Field(min_length=1, max_length=1024)]


class JsonContract(BaseModel):
    """Base for bounded contracts that cross a process or persistence boundary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_version: int = 1

    def to_json(self) -> str:
        """Return deterministic compact JSON suitable for Fabric and SQL payloads."""

        return canonical_json(self.model_dump(mode="json"))

    @classmethod
    def from_json(cls, payload: str) -> Self:
        """Validate a JSON payload against the exact receiving contract."""

        return cls.model_validate_json(payload)

    def canonical_hash(self, *, exclude: set[str] | None = None) -> str:
        """Return a SHA-256 identity for the canonical bounded value."""

        document = self.model_dump(mode="json", exclude=exclude or set())
        return f"sha256:{sha256(canonical_json(document).encode('utf-8')).hexdigest()}"


class RunResult(JsonContract):
    """Generic bounded result used by the consumer runtime."""

    schema_version: Literal[1] = 1
    run_id: str = Field(min_length=1)
    status: str = Field(min_length=1)
    evidence_refs: Annotated[tuple[EvidenceRef, ...], Field(max_length=100)] = ()


def canonical_json(value: Any) -> str:
    """Serialize JSON-compatible values with deterministic ordering and no extra space."""

    return json.dumps(
        value,
        allow_nan=False,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )


__all__ = [
    "CapabilityRef",
    "EvidenceRef",
    "JsonContract",
    "JsonScalar",
    "RunResult",
    "canonical_json",
]
