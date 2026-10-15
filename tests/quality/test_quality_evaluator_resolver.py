"""Tests for quality-evaluator resolution."""

from __future__ import annotations

import pytest

from enterprise_fabric_framework.quality import (
    DefaultQualityEvaluatorResolver,
    FrozenQualityRule,
    NotNullDataQualityEvaluator,
    SUPPORTED_QUALITY_RULE_REFS,
)


def _rule(capability_ref: str) -> FrozenQualityRule:
    return FrozenQualityRule(
        rule_id="customer-id-not-null",
        capability_ref=capability_ref,
        rule_order=1,
        column_names=("customer_id",),
    )


def test_quality_package_owns_not_null_discovery_and_resolution() -> None:
    resolver = DefaultQualityEvaluatorResolver()

    evaluator = resolver.resolve((_rule("not_null@1"),))

    assert SUPPORTED_QUALITY_RULE_REFS == frozenset({"not_null@1"})
    assert resolver.supported_refs is SUPPORTED_QUALITY_RULE_REFS
    assert isinstance(evaluator, NotNullDataQualityEvaluator)
    assert type(resolver).__module__ == (
        "enterprise_fabric_framework.quality.quality_evaluator_resolver"
    )


def test_quality_resolver_rejects_an_unknown_reference() -> None:
    with pytest.raises(LookupError, match="unsupported quality-rule reference"):
        DefaultQualityEvaluatorResolver().resolve((_rule("unique@1"),))
