"""Frozen data-quality rules, severity, and failure actions."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal, Self

from pydantic import Field, model_validator

from enterprise_fabric_framework.contracts import CapabilityRef, JsonContract


class DataQualitySeverity(StrEnum):
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class QualityFailureAction(StrEnum):
    REPORT = "REPORT"
    QUARANTINE = "QUARANTINE"
    FAIL = "FAIL"


class FrozenQualityRule(JsonContract):
    schema_version: Literal[1] = 1
    rule_id: str = Field(min_length=1)
    capability_ref: CapabilityRef
    rule_order: int = Field(ge=0)
    column_names: tuple[str, ...] = Field(min_length=1)
    severity: DataQualitySeverity = DataQualitySeverity.CRITICAL
    failure_action: QualityFailureAction = QualityFailureAction.FAIL

    @model_validator(mode="after")
    def validate_action(self) -> Self:
        if (
            self.failure_action is QualityFailureAction.FAIL
            and self.severity is not DataQualitySeverity.CRITICAL
        ):
            raise ValueError("a FAIL quality rule must have CRITICAL severity")
        if (
            self.failure_action in {QualityFailureAction.REPORT, QualityFailureAction.QUARANTINE}
            and self.severity is not DataQualitySeverity.WARNING
        ):
            raise ValueError("a non-blocking quality rule must have WARNING severity")
        if any(not column.strip() for column in self.column_names):
            raise ValueError("quality rule column_names must not contain empty values")
        return self


__all__ = [
    "DataQualitySeverity",
    "QualityFailureAction",
    "FrozenQualityRule",
]
