"""Abstract Spark-native data-quality evaluation boundary."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from enterprise_fabric_framework.quality.evidence import (
    DataQualityStatus,
    QualityRuleResult,
    QualityRunResult,
)
from enterprise_fabric_framework.quality.rules import (
    DataQualitySeverity,
    FrozenQualityRule,
    QualityFailureAction,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
else:
    DataFrame = Any


@dataclass(frozen=True, slots=True)
class QualityEvaluation:
    """Spark data eligible for the next step and bounded pipeline evidence."""

    valid_dataframe: DataFrame
    quarantine_dataframe: DataFrame | None
    result: QualityRunResult


@dataclass(frozen=True, slots=True)
class SparkSqlQualityRule:
    """One Spark SQL predicate that must evaluate to true for a row to pass."""

    rule_id: str
    condition: str
    failure_action: QualityFailureAction = QualityFailureAction.FAIL
    evidence_ref: str | None = None
    severity: DataQualitySeverity = DataQualitySeverity.CRITICAL

    def __post_init__(self) -> None:
        if not self.rule_id.strip():
            raise ValueError("rule_id must not be empty")
        if not self.condition.strip():
            raise ValueError("condition must not be empty")
        if (
            self.failure_action is QualityFailureAction.FAIL
            and self.severity is not DataQualitySeverity.CRITICAL
        ):
            raise ValueError("a FAIL data-quality rule must have CRITICAL severity")


class DataQualityEvaluator(ABC):
    """Reusable extension point that returns Spark data and bounded evidence only."""

    @abstractmethod
    def evaluate(self, dataframe: DataFrame, *, run_id: str) -> QualityEvaluation:
        raise NotImplementedError


class SparkSqlDataQualityEvaluator(DataQualityEvaluator):
    """Evaluate declarative rules without moving business rows to the driver."""

    def __init__(self, rules: Sequence[SparkSqlQualityRule]) -> None:
        self._rules = tuple(rules)
        rule_ids = [rule.rule_id for rule in self._rules]
        if len(set(rule_ids)) != len(rule_ids):
            raise ValueError("quality rule IDs must be unique")

    def evaluate(self, dataframe: DataFrame, *, run_id: str) -> QualityEvaluation:
        from pyspark.sql import functions as functions

        failed_conditions = [
            ~functions.coalesce(
                functions.expr(rule.condition).cast("boolean"),
                functions.lit(False),
            )
            for rule in self._rules
        ]
        failure_aliases = [f"rule_{index}_failed_rows" for index in range(len(self._rules))]
        valid_condition = functions.lit(True)
        quarantine_condition = functions.lit(False)
        for rule, failed_condition in zip(self._rules, failed_conditions, strict=True):
            if rule.failure_action is not QualityFailureAction.REPORT:
                valid_condition = valid_condition & ~failed_condition
            if rule.failure_action is QualityFailureAction.QUARANTINE:
                quarantine_condition = quarantine_condition | failed_condition

        aggregate_columns = [functions.count(functions.lit(1)).alias("evaluated_rows")]
        aggregate_columns.extend(
            functions.coalesce(
                functions.sum(functions.when(failed_condition, 1).otherwise(0)),
                functions.lit(0),
            ).cast("long").alias(failure_alias)
            for failed_condition, failure_alias in zip(
                failed_conditions,
                failure_aliases,
                strict=True,
            )
        )
        aggregate_columns.extend(
            (
                functions.coalesce(
                    functions.sum(functions.when(valid_condition, 1).otherwise(0)),
                    functions.lit(0),
                ).alias("accepted_rows"),
                functions.coalesce(
                    functions.sum(functions.when(quarantine_condition, 1).otherwise(0)),
                    functions.lit(0),
                ).alias("quarantined_rows"),
            )
        )
        aggregate = dataframe.agg(*aggregate_columns).first()
        if aggregate is None:
            raise RuntimeError("Spark quality aggregation returned no result row")
        counts = aggregate.asDict()
        rule_results = tuple(
            QualityRuleResult(
                rule_id=rule.rule_id,
                status=(
                    DataQualityStatus.PASSED
                    if counts[failure_alias] == 0
                    else DataQualityStatus.FAILED
                ),
                passed_rows=counts["evaluated_rows"] - counts[failure_alias],
                failed_rows=counts[failure_alias],
                evidence_ref=rule.evidence_ref,
                severity=rule.severity,
            )
            for rule, failure_alias in zip(self._rules, failure_aliases, strict=True)
        )
        failed_required_rule = any(
            counts[failure_alias] > 0 and rule.failure_action is QualityFailureAction.FAIL
            for rule, failure_alias in zip(self._rules, failure_aliases, strict=True)
        )
        has_non_blocking_failure = any(
            counts[failure_alias] > 0 and rule.failure_action is not QualityFailureAction.FAIL
            for rule, failure_alias in zip(self._rules, failure_aliases, strict=True)
        )
        return QualityEvaluation(
            valid_dataframe=dataframe.where(valid_condition),
            quarantine_dataframe=(
                dataframe.where(quarantine_condition)
                if any(
                    rule.failure_action is QualityFailureAction.QUARANTINE
                    for rule in self._rules
                )
                else None
            ),
            result=QualityRunResult(
                pipeline_run_id=run_id,
                overall_status=(
                    DataQualityStatus.FAILED
                    if failed_required_rule
                    else DataQualityStatus.WARNING
                    if has_non_blocking_failure
                    else DataQualityStatus.PASSED
                ),
                rule_results=rule_results,
                evaluated_rows=counts["evaluated_rows"],
                accepted_rows=counts["accepted_rows"],
                quarantined_rows=counts["quarantined_rows"],
            ),
        )


class NotNullDataQualityEvaluator(SparkSqlDataQualityEvaluator):
    """Build the supported ``not_null@1`` rule from frozen typed rule rows."""

    def __init__(self, rules: Sequence[FrozenQualityRule]) -> None:
        spark_rules: list[SparkSqlQualityRule] = []
        for rule in rules:
            if rule.capability_ref != "not_null@1":
                raise LookupError(f"unsupported quality-rule reference: {rule.capability_ref}")
            escaped_columns = [f"`{column.replace('`', '``')}`" for column in rule.column_names]
            condition = " AND ".join(f"{column} IS NOT NULL" for column in escaped_columns)
            spark_rules.append(
                SparkSqlQualityRule(
                    rule_id=rule.rule_id,
                    condition=condition,
                    failure_action=QualityFailureAction(rule.failure_action.value),
                    severity=DataQualitySeverity(rule.severity.value),
                )
            )
        super().__init__(spark_rules)


__all__ = [
    "DataQualityEvaluator",
    "NotNullDataQualityEvaluator",
    "QualityEvaluation",
    "QualityFailureAction",
    "SparkSqlDataQualityEvaluator",
    "SparkSqlQualityRule",
]
