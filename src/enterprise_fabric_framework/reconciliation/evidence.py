"""Bounded reconciliation outcomes."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal, Self

from pydantic import ConfigDict, Field, model_validator

from enterprise_fabric_framework.contracts import EvidenceRef, JsonContract

from .rules import FrozenReconciliationRule, ReconciliationFailureAction, ReconciliationSeverity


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

    def validate_rules(self, rules: tuple[FrozenReconciliationRule, ...]) -> None:
        """Use frozen actions, never a plugin's interpretation of blocking severity."""
        details = {item.rule_id: item for item in self.rule_results}
        if len(details) != len(self.rule_results) or details.keys() != {rule.rule_id for rule in rules}:
            raise ValueError("Reconciliation evidence must cover each frozen rule once")
        if not rules:
            return
        expected = ReconciliationStatus.PASSED
        for rule in rules:
            item = details[rule.rule_id]
            if item.severity != rule.severity:
                raise ValueError("Reconciliation severity differs from the frozen rule")
            if not item.passed:
                if rule.failure_action == ReconciliationFailureAction.FAIL:
                    expected = ReconciliationStatus.FAILED
                elif expected == ReconciliationStatus.PASSED:
                    expected = ReconciliationStatus.WARNING
        if self.status != expected:
            raise ValueError("Reconciliation outcome disagrees with frozen rules")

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
