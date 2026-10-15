"""Spark schema validation for layer-neutral frozen contracts."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from enterprise_fabric_framework.schema.evidence import (
    SchemaValidationResult,
    SchemaValidationStatus,
)
from enterprise_fabric_framework.schema.policy import (
    FrozenSchemaColumn,
    FrozenSchemaPolicy,
    SchemaMode,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
else:
    DataFrame = Any


class SchemaValidator(ABC):
    """Extension point for Spark-native schema validation."""

    @abstractmethod
    def validate(
        self,
        dataframe: DataFrame,
        policy: FrozenSchemaPolicy,
        *,
        run_id: str,
    ) -> SchemaValidationResult:
        """Return bounded schema evidence without collecting business rows."""

        raise NotImplementedError


class SparkSchemaValidator(SchemaValidator):
    """Validate strict or additive-nullable Spark schema policies."""

    def validate(
        self,
        dataframe: DataFrame,
        policy: FrozenSchemaPolicy,
        *,
        run_id: str,
    ) -> SchemaValidationResult:
        actual = tuple(_field_contract(field) for field in dataframe.schema.fields)
        if policy.mode is SchemaMode.STRICT:
            passed = actual == policy.columns
            detail = None if passed else "actual schema does not exactly match the frozen schema"
        elif policy.mode is SchemaMode.ADDITIVE_NULLABLE:
            passed, detail = _validate_additive_nullable(policy.columns, actual)
        else:  # pragma: no cover - Pydantic rejects unknown modes
            passed, detail = False, f"unsupported schema mode: {policy.mode}"
        return SchemaValidationResult(
            pipeline_run_id=run_id,
            schema_ref=policy.schema_ref,
            status=(
                SchemaValidationStatus.PASSED if passed else SchemaValidationStatus.FAILED
            ),
            actual_columns=actual,
            detail=detail,
        )


def _field_contract(field: object) -> FrozenSchemaColumn:
    data_type = getattr(field, "dataType")
    simple_string = getattr(data_type, "simpleString", None)
    rendered_type = simple_string() if callable(simple_string) else str(data_type)
    return FrozenSchemaColumn(
        name=str(getattr(field, "name")),
        data_type=rendered_type,
        nullable=bool(getattr(field, "nullable")),
    )


def _validate_additive_nullable(
    expected: tuple[FrozenSchemaColumn, ...],
    actual: tuple[FrozenSchemaColumn, ...],
) -> tuple[bool, str | None]:
    actual_by_name = {column.name: column for column in actual}
    for expected_column in expected:
        actual_column = actual_by_name.get(expected_column.name)
        if actual_column is None:
            return False, f"required column is missing: {expected_column.name}"
        if actual_column != expected_column:
            return False, f"declared column is incompatible: {expected_column.name}"
    expected_names = {column.name for column in expected}
    non_nullable_additions = [
        column.name for column in actual if column.name not in expected_names and not column.nullable
    ]
    if non_nullable_additions:
        return False, "additional columns must be nullable: " + ",".join(non_nullable_additions)
    return True, None


__all__ = ["SchemaValidator", "SparkSchemaValidator"]
