"""Bounded reconciliation inputs and evaluation outcomes."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal

from pydantic import ConfigDict, Field
from pydantic.dataclasses import dataclass

from enterprise_fabric_framework.contracts import EvidenceRef, JsonContract

from .rules import ReconciliationSeverity


class ReconciliationStatus(StrEnum):
    PASSED = "PASSED"
    WARNING = "WARNING"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


@dataclass(frozen=True, kw_only=True, config=ConfigDict(extra="forbid"))
class ReconciliationEvidence:
    """Inputs to one evaluator call."""

    input_rows: int | None = Field(default=None, ge=0)
    output_rows: int | None = Field(default=None, ge=0)
    rejected_rows: int | None = Field(default=0, ge=0)
    input_ref: EvidenceRef | None = None
    output_ref: EvidenceRef | None = None


class ReconciliationRuleResult(JsonContract):
    schema_version: Literal[1] = 1
    rule_id: str = Field(min_length=1)
    passed: bool
    expected_rows: int | None = Field(default=None, ge=0)
    actual_rows: int | None = Field(default=None, ge=0)
    detail: str | None = Field(default=None, max_length=1024)
    severity: ReconciliationSeverity = ReconciliationSeverity.CRITICAL


class ReconciliationResult(JsonContract):
    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str | None = None
    passed: bool
    status: ReconciliationStatus
    rule_results: tuple[ReconciliationRuleResult, ...]
    evidence_ref: EvidenceRef | None = None

    @property
    def has_warnings(self) -> bool:
        return self.status is ReconciliationStatus.WARNING

    @property
    def has_critical_failure(self) -> bool:
        return self.status is ReconciliationStatus.FAILED


__all__ = [
    "ReconciliationStatus",
    "ReconciliationEvidence",
    "ReconciliationRuleResult",
    "ReconciliationResult",
]
