"""Quality-evaluator resolvers owned by the quality package."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence

from .evaluation import DataQualityEvaluator, NotNullDataQualityEvaluator
from .rules import FrozenQualityRule

SUPPORTED_QUALITY_RULE_REFS = frozenset({"not_null@1"})


class QualityEvaluatorResolver(ABC):
    """Resolve frozen quality rules into one executable evaluator."""

    @property
    @abstractmethod
    def supported_refs(self) -> frozenset[str]:
        """Return the stable quality-rule references provided by this resolver."""

        raise NotImplementedError

    @abstractmethod
    def resolve(self, rules: Sequence[FrozenQualityRule]) -> DataQualityEvaluator:
        """Build an evaluator for a frozen, ordered quality policy."""

        raise NotImplementedError


class DefaultQualityEvaluatorResolver(QualityEvaluatorResolver):
    """Resolve the certified not-null quality rules."""

    @property
    def supported_refs(self) -> frozenset[str]:
        return SUPPORTED_QUALITY_RULE_REFS

    def resolve(self, rules: Sequence[FrozenQualityRule]) -> DataQualityEvaluator:
        unsupported = next(
            (rule.capability_ref for rule in rules if rule.capability_ref not in self.supported_refs),
            None,
        )
        if unsupported is not None:
            raise LookupError(f"unsupported quality-rule reference: {unsupported}")
        return NotNullDataQualityEvaluator(rules)


__all__ = [
    "DefaultQualityEvaluatorResolver",
    "QualityEvaluatorResolver",
    "SUPPORTED_QUALITY_RULE_REFS",
]
