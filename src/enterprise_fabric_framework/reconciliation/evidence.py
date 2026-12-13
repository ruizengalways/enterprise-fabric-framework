"""Bounded reconciliation outcomes."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal, Self

from pydantic import ConfigDict, Field, model_validator

from enterprise_fabric_framework.contracts import EvidenceRef, JsonContract

from .rules import ReconciliationSeverity


class ReconciliationStatus(StrEnum):
    PASSED = "PASSED"
    WARNING = "WARNING"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class ReconciliationRuleResult(JsonContract):
    schema_version: Literal[1] = 1
    rule_id: str = Field(min_length=1)
    passed: bool
    expected_rows: int | None = Field(default=None, ge=0)
    actual_rows: int | None = Field(default=None, ge=0)
    detail: str | None = Field(default=None, max_length=1024)
    severity: ReconciliationSeverity = ReconciliationSeverity.CRITICAL


class ReconciliationResult(JsonContract):
    model_config = ConfigDict(revalidate_instances="always")

    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str | None = None
    status: ReconciliationStatus
    passed: bool = Field(default_factory=lambda data: data["status"] is not ReconciliationStatus.FAILED)
    rule_results: tuple[ReconciliationRuleResult, ...]
    evidence_ref: EvidenceRef | None = None

    @model_validator(mode="after")
    def validate_outcome(self) -> Self:
        if self.passed == self.has_critical_failure:
            raise ValueError("passed must agree with reconciliation status")
        if self.status is ReconciliationStatus.SKIPPED and self.rule_results:
            raise ValueError("skipped reconciliation cannot have rule results")
        return self

    @property
    def has_warnings(self) -> bool:
        return self.status is ReconciliationStatus.WARNING

    @property
    def has_critical_failure(self) -> bool:
        return self.status is ReconciliationStatus.FAILED


__all__ = [
    "ReconciliationStatus",
    "ReconciliationRuleResult",
    "ReconciliationResult",
]
