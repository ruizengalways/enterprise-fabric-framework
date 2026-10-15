"""Tests for reconciliation-evaluator resolution."""

from __future__ import annotations

import pytest

from enterprise_fabric_framework.reconciliation import (
    CompositeReconciliationEvaluator,
    DefaultReconciliationEvaluatorResolver,
    FrozenReconciliationRule,
    SUPPORTED_RECONCILIATION_RULE_REFS,
)


def _rule(capability_ref: str) -> FrozenReconciliationRule:
    return FrozenReconciliationRule(
        rule_id="source-target-count",
        capability_ref=capability_ref,
        rule_order=1,
    )


def test_reconciliation_package_owns_row_count_discovery_and_resolution() -> None:
    resolver = DefaultReconciliationEvaluatorResolver()

    evaluator = resolver.resolve((_rule("row_count_balance@1"),))

    assert SUPPORTED_RECONCILIATION_RULE_REFS == frozenset({"row_count_balance@1"})
    assert resolver.supported_refs is SUPPORTED_RECONCILIATION_RULE_REFS
    assert isinstance(evaluator, CompositeReconciliationEvaluator)
    assert type(resolver).__module__ == (
        "enterprise_fabric_framework.reconciliation.reconciliation_evaluator_resolver"
    )


def test_reconciliation_resolver_rejects_an_unknown_reference() -> None:
    with pytest.raises(LookupError, match="unsupported reconciliation-rule reference"):
        DefaultReconciliationEvaluatorResolver().resolve((_rule("checksum@1"),))
