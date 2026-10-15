"""Reconciliation-evaluator resolvers owned by the reconciliation package."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence

from .evaluation import (
    CompositeReconciliationEvaluator,
    ReconciliationEvaluator,
    RowCountReconciliationRule,
)
from .rules import (
    FrozenReconciliationRule,
    ReconciliationFailureAction,
    ReconciliationSeverity,
)

SUPPORTED_RECONCILIATION_RULE_REFS = frozenset({"row_count_balance@1"})


class ReconciliationEvaluatorResolver(ABC):
    """Resolve frozen reconciliation rules into one executable evaluator."""

    @property
    @abstractmethod
    def supported_refs(self) -> frozenset[str]:
        """Return the stable reconciliation-rule references provided by this resolver."""

        raise NotImplementedError

    @abstractmethod
    def resolve(
        self,
        rules: Sequence[FrozenReconciliationRule],
    ) -> ReconciliationEvaluator:
        """Build an evaluator for a frozen, ordered reconciliation policy."""

        raise NotImplementedError


class DefaultReconciliationEvaluatorResolver(ReconciliationEvaluatorResolver):
    """Resolve the certified row-count balance rules."""

    @property
    def supported_refs(self) -> frozenset[str]:
        return SUPPORTED_RECONCILIATION_RULE_REFS

    def resolve(
        self,
        rules: Sequence[FrozenReconciliationRule],
    ) -> ReconciliationEvaluator:
        resolved_rules = []
        for rule in rules:
            if rule.capability_ref not in self.supported_refs:
                raise LookupError(
                    "unsupported reconciliation-rule reference: "
                    f"{rule.capability_ref}"
                )
            resolved_rules.append(
                RowCountReconciliationRule(
                    rule.rule_id,
                    failure_action=ReconciliationFailureAction(rule.failure_action.value),
                    severity=ReconciliationSeverity(rule.severity.value),
                )
            )
        return CompositeReconciliationEvaluator(resolved_rules)


__all__ = [
    "DefaultReconciliationEvaluatorResolver",
    "ReconciliationEvaluatorResolver",
    "SUPPORTED_RECONCILIATION_RULE_REFS",
]
