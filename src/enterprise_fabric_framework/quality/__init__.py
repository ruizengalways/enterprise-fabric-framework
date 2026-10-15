"""Data-quality contracts, implementations, and supported rule references."""

from .evaluation import (
    DataQualityEvaluator,
    NotNullDataQualityEvaluator,
    QualityEvaluation,
    SparkSqlDataQualityEvaluator,
    SparkSqlQualityRule,
)
from .evidence import (
    DataQualityStatus,
    QualityRuleResult,
    QualityRunResult,
    QualityViolationReference,
)
from .quality_evaluator_resolver import (
    SUPPORTED_QUALITY_RULE_REFS,
    DefaultQualityEvaluatorResolver,
    QualityEvaluatorResolver,
)
from .rules import (
    DataQualitySeverity,
    FrozenQualityRule,
    QualityFailureAction,
)

__all__ = [
    "DataQualityEvaluator",
    "DataQualitySeverity",
    "DataQualityStatus",
    "DefaultQualityEvaluatorResolver",
    "FrozenQualityRule",
    "NotNullDataQualityEvaluator",
    "QualityEvaluation",
    "QualityEvaluatorResolver",
    "QualityFailureAction",
    "QualityRuleResult",
    "QualityRunResult",
    "QualityViolationReference",
    "SparkSqlDataQualityEvaluator",
    "SparkSqlQualityRule",
    "SUPPORTED_QUALITY_RULE_REFS",
]
