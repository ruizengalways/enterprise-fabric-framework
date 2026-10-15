"""Frozen reconciliation rules, severity, and failure actions."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal, Self

from pydantic import Field, model_validator

from enterprise_fabric_framework.contracts import CapabilityRef, JsonContract


class ReconciliationSeverity(StrEnum):
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


class ReconciliationFailureAction(StrEnum):
    REPORT = "REPORT"
    FAIL = "FAIL"


class FrozenReconciliationRule(JsonContract):
    schema_version: Literal[1] = 1
    rule_id: str = Field(min_length=1)
    capability_ref: CapabilityRef
    rule_order: int = Field(ge=0)
    severity: ReconciliationSeverity = ReconciliationSeverity.CRITICAL
    failure_action: ReconciliationFailureAction = ReconciliationFailureAction.FAIL

    @model_validator(mode="after")
    def validate_action(self) -> Self:
        if (
            self.failure_action is ReconciliationFailureAction.FAIL
            and self.severity is not ReconciliationSeverity.CRITICAL
        ):
            raise ValueError("a FAIL reconciliation rule must have CRITICAL severity")
        if (
            self.failure_action is ReconciliationFailureAction.REPORT
            and self.severity is not ReconciliationSeverity.WARNING
        ):
            raise ValueError("a REPORT reconciliation rule must have WARNING severity")
        return self


__all__ = [
    "ReconciliationSeverity",
    "ReconciliationFailureAction",
    "FrozenReconciliationRule",
]
