"""Schema-aware normalization of retained Bronze facts for a consumer plan."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from enterprise_fabric_framework.consumer.delivery import FrozenSilverPlan

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
else:
    DataFrame = Any


@dataclass(slots=True)
class TransformResult:
    dataframe: DataFrame
    evidence_ref: str | None = None


def normalize_bronze(dataframe: DataFrame, plan: FrozenSilverPlan) -> TransformResult:
    """Normalize retained Bronze facts using one frozen consumer plan."""

    raise NotImplementedError


__all__ = ["TransformResult", "normalize_bronze"]
