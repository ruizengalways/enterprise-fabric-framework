"""Bounded data-quality outcomes and violation references."""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from enterprise_fabric_framework.contracts import EvidenceRef, JsonContract

from .rules import DataQualitySeverity, FrozenQualityRule, QualityFailureAction


class DataQualityStatus(StrEnum):
    PASSED = "PASSED"
    WARNING = "WARNING"
    FAILED = "FAILED"


class QualityRuleResult(JsonContract):
    schema_version: Literal[1] = 1
    rule_id: str = Field(min_length=1)
    status: DataQualityStatus
    passed_rows: int = Field(ge=0)
    failed_rows: int = Field(ge=0)
    severity: DataQualitySeverity = DataQualitySeverity.CRITICAL
    evidence_ref: EvidenceRef | None = None


class QualityViolationReference(JsonContract):
    schema_version: Literal[1] = 1
    rule_id: str = Field(min_length=1)
    violation_id: str = Field(min_length=1)
    violation_code: str = Field(min_length=1)
    record_identity_ref: EvidenceRef | None = None
    evidence_ref: EvidenceRef | None = None


class QualityRunResult(JsonContract):
    schema_version: Literal[1] = 1
    pipeline_run_id: str = Field(min_length=1)
    source_to_bronze_config_id: str | None = None
    overall_status: DataQualityStatus
    rule_results: tuple[QualityRuleResult, ...]
    violations: Annotated[tuple[QualityViolationReference, ...], Field(max_length=100)] = ()
    batch_id: int | None = Field(default=None, ge=0)
    evaluated_rows: int | None = Field(default=None, ge=0)
    accepted_rows: int | None = Field(default=None, ge=0)
    quarantined_rows: int | None = Field(default=0, ge=0)

    @model_validator(mode="after")
    def validate_counts(self) -> Self:
        if self.evaluated_rows is not None:
            for field_name in ("accepted_rows", "quarantined_rows"):
                value = getattr(self, field_name)
                if value is not None and value > self.evaluated_rows:
                    raise ValueError(f"{field_name} cannot exceed evaluated_rows")
            if (
                self.accepted_rows is not None
                and self.quarantined_rows is not None
                and self.accepted_rows + self.quarantined_rows > self.evaluated_rows
            ):
                raise ValueError("accepted_rows plus quarantined_rows cannot exceed evaluated_rows")
        return self

    def validate_rules(self, rules: tuple[FrozenQualityRule, ...]) -> None:
        """Check the evaluator or restored evidence against this execution's frozen policy."""
        details = {item.rule_id: item for item in self.rule_results}
        if len(details) != len(self.rule_results) or details.keys() != {rule.rule_id for rule in rules}:
            raise ValueError("Quality evidence must cover each frozen rule once")
        if not rules:
            return
        expected = DataQualityStatus.PASSED
        for rule in rules:
            item = details[rule.rule_id]
            if item.severity != rule.severity or (item.status == DataQualityStatus.PASSED) != (item.failed_rows == 0):
                raise ValueError("Inconsistent quality rule evidence")
            if self.evaluated_rows is not None and item.passed_rows + item.failed_rows != self.evaluated_rows:
                raise ValueError("Quality rule counts disagree with evaluated rows")
            if item.failed_rows:
                if rule.failure_action == QualityFailureAction.FAIL:
                    expected = DataQualityStatus.FAILED
                elif expected == DataQualityStatus.PASSED:
                    expected = DataQualityStatus.WARNING
        if self.overall_status != expected:
            raise ValueError("Quality outcome disagrees with frozen rules")

    @property
    def has_critical_failure(self) -> bool:
        return self.overall_status is DataQualityStatus.FAILED

    @property
    def has_warnings(self) -> bool:
        return self.overall_status is DataQualityStatus.WARNING


__all__ = [
    "DataQualityStatus",
    "QualityRuleResult",
    "QualityViolationReference",
    "QualityRunResult",
]
