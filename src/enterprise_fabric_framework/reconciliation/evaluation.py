"""Reusable bounded-evidence reconciliation contracts for Spark/Delta deliveries."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence

from pydantic import NonNegativeInt, validate_call

from enterprise_fabric_framework.reconciliation.evidence import (
    ReconciliationResult,
    ReconciliationRuleResult,
    ReconciliationStatus,
)
from enterprise_fabric_framework.reconciliation.rules import (
    ReconciliationFailureAction,
    ReconciliationSeverity,
)


class ReconciliationRule(ABC):
    """Extension point for one bounded-evidence reconciliation check."""

    def __init__(
        self,
        rule_id: str,
        *,
        failure_action: ReconciliationFailureAction = ReconciliationFailureAction.FAIL,
        severity: ReconciliationSeverity = ReconciliationSeverity.CRITICAL,
    ) -> None:
        if not rule_id.strip():
            raise ValueError("rule_id must not be empty")
        if (
            failure_action is ReconciliationFailureAction.FAIL
            and severity is not ReconciliationSeverity.CRITICAL
        ):
            raise ValueError("a FAIL reconciliation rule must have CRITICAL severity")
        self._rule_id = rule_id
        self._failure_action = failure_action
        self._severity = severity

    @property
    def rule_id(self) -> str:
        """Return the rule's stable ID within its frozen layer plan."""

        return self._rule_id

    @property
    def failure_action(self) -> ReconciliationFailureAction:
        """Return how this rule affects the table-delivery outcome."""

        return self._failure_action

    @property
    def severity(self) -> ReconciliationSeverity:
        """Return the operational severity recorded when this rule fails."""

        return self._severity

    @abstractmethod
    def evaluate(
        self, *, input_rows: NonNegativeInt | None, output_rows: NonNegativeInt | None,
        rejected_rows: NonNegativeInt | None = 0,
    ) -> ReconciliationRuleResult:
        """Evaluate one bounded-evidence rule without reading business rows to Python."""

        raise NotImplementedError


class ReconciliationEvaluator(ABC):
    """Extension point for a delivery's reconciliation policy.

    A custom implementation can compare source and target aggregates, checksums, or domain
    invariants. It must calculate any business-data aggregates with Spark/Delta and return only
    the bounded result from this method.
    """

    @abstractmethod
    def evaluate(
        self,
        *,
        run_id: str,
        input_rows: NonNegativeInt | None,
        output_rows: NonNegativeInt | None,
        rejected_rows: NonNegativeInt | None = 0,
    ) -> ReconciliationResult:
        """Evaluate one delivery and return bounded reconciliation evidence."""

        raise NotImplementedError


class CompositeReconciliationEvaluator(ReconciliationEvaluator):
    """Evaluate every declared reconciliation rule for one table delivery."""

    def __init__(self, rules: Sequence[ReconciliationRule]) -> None:
        self._rules = tuple(rules)
        rule_ids = [rule.rule_id for rule in self._rules]
        if len(set(rule_ids)) != len(rule_ids):
            raise ValueError("reconciliation rule IDs must be unique")

    @validate_call
    def evaluate(
        self,
        *,
        run_id: str,
        input_rows: NonNegativeInt | None,
        output_rows: NonNegativeInt | None,
        rejected_rows: NonNegativeInt | None = 0,
    ) -> ReconciliationResult:
        """Evaluate every rule so audit evidence is complete even when one rule fails."""

        rule_results = tuple(
            rule.evaluate(input_rows=input_rows, output_rows=output_rows, rejected_rows=rejected_rows)
            for rule in self._rules
        )
        critical_failure = any(
            not result.passed and rule.failure_action is ReconciliationFailureAction.FAIL
            for rule, result in zip(self._rules, rule_results, strict=True)
        )
        non_blocking_failure = any(not result.passed for result in rule_results) and not critical_failure
        return ReconciliationResult(
            pipeline_run_id=run_id,
            rule_results=rule_results,
            status=(
                ReconciliationStatus.FAILED
                if critical_failure
                else ReconciliationStatus.WARNING
                if non_blocking_failure
                else ReconciliationStatus.PASSED
            ),
        )


class RowCountReconciliationRule(ReconciliationRule):
    """Verify the accounting invariant ``input = output + rejected`` for one delivery."""

    @validate_call
    def evaluate(
        self, *, input_rows: NonNegativeInt | None, output_rows: NonNegativeInt | None,
        rejected_rows: NonNegativeInt | None = 0,
    ) -> ReconciliationRuleResult:
        """Evaluate row-count evidence without reading business data into Python."""

        if input_rows is None or output_rows is None:
            return ReconciliationRuleResult(
                rule_id=self._rule_id,
                passed=False,
                expected_rows=input_rows,
                actual_rows=None,
                detail="input_rows and output_rows are required for row-count reconciliation",
                severity=self._severity,
            )
        actual_rows = output_rows + (rejected_rows or 0)
        return ReconciliationRuleResult(
            rule_id=self._rule_id,
            passed=input_rows == actual_rows,
            expected_rows=input_rows,
            actual_rows=actual_rows,
            detail=None if input_rows == actual_rows else "row-count balance mismatch",
            severity=self._severity,
        )


__all__ = [
    "CompositeReconciliationEvaluator",
    "ReconciliationEvaluator",
    "ReconciliationFailureAction",
    "ReconciliationResult",
    "ReconciliationRule",
    "ReconciliationRuleResult",
    "ReconciliationSeverity",
    "ReconciliationStatus",
    "RowCountReconciliationRule",
]
