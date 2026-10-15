"""Bounded schema-validation outcomes."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal

from pydantic import Field

from enterprise_fabric_framework.contracts import JsonContract

from .policy import FrozenSchemaColumn


class SchemaValidationStatus(StrEnum):
    PASSED = "PASSED"
    FAILED = "FAILED"


class SchemaValidationResult(JsonContract):
    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str | None = None
    schema_ref: str = Field(min_length=1)
    status: SchemaValidationStatus
    actual_columns: tuple[FrozenSchemaColumn, ...]
    detail: str | None = Field(default=None, max_length=1024)

    @property
    def passed(self) -> bool:
        return self.status is SchemaValidationStatus.PASSED


__all__ = [
    "SchemaValidationStatus",
    "SchemaValidationResult",
]
